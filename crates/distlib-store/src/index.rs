//! The search half of §5.4's read model: `title, authors, description, genres,
//! series` and `lang` in tantivy, with per-field boosts.
//!
//! A ranking, not a second copy: a hit carries only the item id, and the caller
//! reads the item from [`crate::store::Store`].
//!
//! [`crate::projection`] calls [`SearchIndex::index_item`] wherever it calls
//! `Store::upsert_item`, on the same whole-item re-read, and a replay rebuilds
//! both (P2-19).

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use distlib_core::{Item, ItemId, lock};
use tantivy::{
    Index as TantivyIndex, IndexReader, IndexWriter, ReloadPolicy, Term,
    collector::{Count, TopDocs},
    directory::MmapDirectory,
    query::QueryParser,
    schema::{Field, STORED, STRING, Schema, TEXT, TantivyDocument, Value},
};

use crate::{
    Page,
    error::{Result, StoreError},
    schema::READ_MODEL_VERSION,
};

/// The least tantivy accepts per indexing thread
/// (`tantivy::indexer::index_writer::MEMORY_BUDGET_NUM_BYTES_MIN`, which it
/// does not re-export). There is one thread, as there is one writer, the
/// projection task.
const WRITER_MEMORY_BYTES: usize = 15_000_000;

/// §5.4's "per-field boosts", which are a guess and not measured: what an item
/// is called outranks what its blurb mentions. Authors and series come next as
/// exact names, then genres, then the description.
const TITLE_BOOST: f32 = 3.0;
const AUTHORS_BOOST: f32 = 2.0;
const SERIES_BOOST: f32 = 1.5;
const GENRES_BOOST: f32 = 1.25;
const DESCRIPTION_BOOST: f32 = 1.0;
/// Below everything else, so a language code never outranks a title: `cs` is
/// meant to find the Czech items, not to beat one called "CS Lewis".
const LANG_BOOST: f32 = 0.5;

/// The file in the index directory that says which [`READ_MODEL_VERSION`] the
/// index was written by. Missing means a phase-3 index, which had no version.
const VERSION_FILE: &str = "VERSION";

/// The tantivy fields §5.4 names, minus `reviews` — a search finds an item by
/// what it says about itself, not by what members said about it (P4-4, Ivan's
/// call) — plus `lang`, which §5.4 leaves out and the phase-3 by-hand check
/// asked for.
#[derive(Debug, Clone, Copy)]
struct Fields {
    /// `STRING` (untokenized) and `STORED`: this is the one field a hit is
    /// read back by, and it is matched whole — never a search term itself.
    id: Field,
    title: Field,
    authors: Field,
    genres: Field,
    series: Field,
    description: Field,
    lang: Field,
}

fn schema() -> (Schema, Fields) {
    let mut builder = Schema::builder();
    let fields = Fields {
        id: builder.add_text_field("id", STRING | STORED),
        title: builder.add_text_field("title", TEXT),
        authors: builder.add_text_field("authors", TEXT),
        genres: builder.add_text_field("genres", TEXT),
        series: builder.add_text_field("series", TEXT),
        description: builder.add_text_field("description", TEXT),
        lang: builder.add_text_field("lang", TEXT),
    };
    (builder.build(), fields)
}

/// The read model's search index.
///
/// Cheap to clone, and every clone is the same index — one writer behind a
/// lock, mirroring [`Store`](crate::store::Store) for the same reason: the
/// projection task is the only writer there will ever be, so a pool would buy
/// nothing.
#[derive(Clone)]
pub struct SearchIndex {
    index: TantivyIndex,
    reader: IndexReader,
    /// `None` after [`Self::close`] — see there for why a shared handle needs
    /// an explicit close rather than relying on the last clone's `Drop`.
    writer: Arc<Mutex<Option<IndexWriter>>>,
    fields: Fields,
    /// Opened with nothing in it: new, or started afresh.
    opened_empty: bool,
}

// Neither `IndexReader` nor `IndexWriter` implements `Debug`, so this names
// the type and stops there rather than reaching into tantivy's internals for
// a derive it does not offer.
impl std::fmt::Debug for SearchIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SearchIndex")
    }
}

impl SearchIndex {
    /// Opens the search index under `dir`, or in memory when there is no
    /// `dir` — the same contract as `Store::open`.
    pub async fn open(dir: Option<PathBuf>) -> Result<Self> {
        tokio::task::spawn_blocking(move || Self::open_blocking(dir.as_deref()))
            .await
            .map_err(StoreError::Stopped)?
    }

    fn open_blocking(dir: Option<&Path>) -> Result<Self> {
        let (schema, fields) = schema();
        let (index, opened_empty) = match dir {
            Some(dir) => {
                let failed = |source: Box<dyn std::error::Error + Send + Sync>| StoreError::Open {
                    path: dir.to_path_buf(),
                    source,
                };
                open_versioned(dir, schema).map_err(failed)?
            }
            None => (TantivyIndex::create_in_ram(schema), true),
        };
        // `Manual` rather than the default `OnCommitWithDelay`: `commit`
        // below reloads explicitly, on its own caller's schedule, so a second,
        // background reload racing it would only make "when is a write
        // visible" a question with two answers instead of one.
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .map_err(StoreError::index("opened for reading"))?;
        let writer = index
            .writer_with_num_threads(1, WRITER_MEMORY_BYTES)
            .map_err(StoreError::index("opened for writing"))?;
        Ok(Self {
            index,
            reader,
            writer: Arc::new(Mutex::new(Some(writer))),
            fields,
            opened_empty,
        })
    }

    /// Whether it was opened with nothing in it, new or started afresh: a
    /// read model with such an index is replayed whatever else it kept
    /// (6g-8b2).
    pub fn opened_empty(&self) -> bool {
        self.opened_empty
    }

    /// Writes `item` over whatever this id's document held before.
    ///
    /// Not committed, since a tantivy commit is a segment flush and an fsync:
    /// call
    /// [`Self::commit`] after a batch, before which no search sees it. A commit lost to
    /// a crash is what the next replay repairs (P2-19).
    pub async fn index_item(&self, item: Item) -> Result<()> {
        let fields = self.fields;
        let writer = Arc::clone(&self.writer);
        tokio::task::spawn_blocking(move || {
            let writer = lock(&writer);
            upsert(
                writer.as_ref().ok_or(StoreError::IndexClosed)?,
                fields,
                &item,
            )
        })
        .await
        .map_err(StoreError::Stopped)?
    }

    /// Makes every [`Self::index_item`] call since the last commit visible to
    /// [`Self::search`]. Reloads the reader itself, as `OnCommitWithDelay` would show
    /// it only some milliseconds later.
    pub async fn commit(&self) -> Result<()> {
        let writer = Arc::clone(&self.writer);
        let reader = self.reader.clone();
        tokio::task::spawn_blocking(move || {
            let mut writer = lock(&writer);
            let writer = writer.as_mut().ok_or(StoreError::IndexClosed)?;
            writer.commit().map_err(StoreError::index("committed"))?;
            reader.reload().map_err(StoreError::index("reloaded"))
        })
        .await
        .map_err(StoreError::Stopped)??;
        Ok(())
    }

    /// Closes the writer, and waits for tantivy's merge thread to exit. A
    /// second call does nothing.
    ///
    /// Dropping the last clone would not do: `IndexWriter`'s `Drop` signals
    /// that thread but does not wait for it, and it may hold the directory's
    /// lock a moment longer, so a restart in the same process could fail with
    /// `LockBusy`.
    pub async fn close(&self) -> Result<()> {
        let writer = Arc::clone(&self.writer);
        tokio::task::spawn_blocking(move || {
            let taken = lock(&writer).take();
            match taken {
                Some(writer) => writer
                    .wait_merging_threads()
                    .map_err(StoreError::index("closed")),
                None => Ok(()),
            }
        })
        .await
        .map_err(StoreError::Stopped)?
    }

    /// The `limit` best-matching item ids for `query`, ranked by §5.4's
    /// per-field boosts, best first — [`Self::search_page`]'s first page.
    pub async fn search(&self, query: &str, limit: usize) -> Result<Vec<ItemId>> {
        Ok(self.search_page(query, 0, limit).await?.items)
    }

    /// The best-matching item ids for `query` from the `offset`-th on, at most
    /// `limit` of them, and how many match in all. A plain word searches all
    /// six fields, `title:foo` just one, in tantivy's query syntax.
    ///
    /// Ties in score go by where tantivy holds the document, so consecutive
    /// pages with nothing indexed in between neither overlap nor leave a gap.
    pub async fn search_page(
        &self,
        query: &str,
        offset: usize,
        limit: usize,
    ) -> Result<Page<ItemId>> {
        let fields = self.fields;
        let mut parser = QueryParser::for_index(
            &self.index,
            vec![
                fields.title,
                fields.authors,
                fields.series,
                fields.genres,
                fields.description,
                fields.lang,
            ],
        );
        parser.set_field_boost(fields.title, TITLE_BOOST);
        parser.set_field_boost(fields.authors, AUTHORS_BOOST);
        parser.set_field_boost(fields.series, SERIES_BOOST);
        parser.set_field_boost(fields.genres, GENRES_BOOST);
        parser.set_field_boost(fields.description, DESCRIPTION_BOOST);
        parser.set_field_boost(fields.lang, LANG_BOOST);
        let parsed = parser
            .parse_query(query)
            .map_err(|source| StoreError::Query {
                query: query.to_string(),
                source,
            })?;

        let reader = self.reader.clone();
        tokio::task::spawn_blocking(move || {
            let searcher = reader.searcher();
            // Not a page tantivy can even be asked for: `TopDocs::with_limit`
            // panics on `0` rather than returning nothing. The count is still
            // an honest answer, so it is given on its own.
            if limit == 0 {
                let total = searcher
                    .search(&parsed, &Count)
                    .map_err(StoreError::index("searched"))?;
                return Ok(Page {
                    items: Vec::new(),
                    total,
                });
            }
            // `TopDocs` reserves twice `offset + limit` entries per segment, so
            // an offset past every document there is would be an allocation
            // — or an overflow — sized by whatever number the caller sent.
            // Nothing lies past the end.
            let offset = offset.min(usize::try_from(searcher.num_docs()).unwrap_or(usize::MAX));
            let (total, hits) = searcher
                .search(
                    &parsed,
                    &(
                        Count,
                        TopDocs::with_limit(limit)
                            .and_offset(offset)
                            .order_by_score(),
                    ),
                )
                .map_err(StoreError::index("searched"))?;
            let items = hits
                .into_iter()
                .map(|(_score, address)| {
                    let doc: TantivyDocument = searcher
                        .doc(address)
                        .map_err(StoreError::index("read back a search hit"))?;
                    read_id(&doc, fields.id)
                })
                .collect::<Result<_>>()?;
            Ok(Page { items, total })
        })
        .await
        .map_err(StoreError::Stopped)?
    }
}

/// Opens the index in `dir`, starting it afresh if another version wrote it,
/// and says whether it was opened with nothing in it.
///
/// Thrown away, not migrated, as [`READ_MODEL_VERSION`] says: the replay
/// refills it. So too when tantivy finds a schema it does not expect, a field
/// changed without the bump. The version is written last, so an open that fails
/// half way is judged again next time.
fn open_versioned(
    dir: &Path,
    schema: Schema,
) -> std::result::Result<(TantivyIndex, bool), Box<dyn std::error::Error + Send + Sync>> {
    let version = dir.join(VERSION_FILE);
    let current = READ_MODEL_VERSION.to_string();
    if std::fs::read_to_string(&version).ok().as_deref() != Some(current.as_str()) {
        start_afresh(dir)?;
    }
    let mut empty = !TantivyIndex::exists(&MmapDirectory::open(dir)?)?;
    let index = match open_or_create(dir, schema.clone()) {
        Err(tantivy::TantivyError::SchemaError(reason)) => {
            tracing::warn!(%reason, "the search index did not match its version; starting it afresh");
            start_afresh(dir)?;
            empty = true;
            open_or_create(dir, schema)?
        }
        opened => opened?,
    };
    std::fs::write(&version, current)?;
    Ok((index, empty))
}

fn open_or_create(dir: &Path, schema: Schema) -> tantivy::Result<TantivyIndex> {
    let directory = MmapDirectory::open(dir)?;
    TantivyIndex::open_or_create(directory, schema)
}

/// Empties `dir`, keeping the directory itself — or makes it, the first time.
fn start_afresh(dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    std::fs::create_dir_all(dir)
}

/// Deletes whatever this item's id held, then adds it back — an upsert,
/// because tantivy has no such operation of its own.
fn upsert(writer: &IndexWriter, fields: Fields, item: &Item) -> Result<()> {
    let id = item.id.to_string();
    writer.delete_term(Term::from_field_text(fields.id, &id));

    let mut doc = TantivyDocument::default();
    doc.add_text(fields.id, &id);
    if let Some(title) = &item.title {
        doc.add_text(fields.title, title);
    }
    if let Some(authors) = &item.authors {
        doc.add_text(fields.authors, authors.join(" "));
    }
    if let Some(genres) = &item.genres {
        doc.add_text(fields.genres, genres.join(" "));
    }
    if let Some(series) = &item.series {
        doc.add_text(fields.series, &series.name);
    }
    if let Some(description) = &item.description {
        doc.add_text(fields.description, description);
    }
    if let Some(lang) = &item.lang {
        doc.add_text(fields.lang, lang);
    }
    writer
        .add_document(doc)
        .map_err(StoreError::index("written to"))?;
    Ok(())
}

/// Reads the id field back out of a search hit's stored document.
fn read_id(doc: &TantivyDocument, id: Field) -> Result<ItemId> {
    let text = doc
        .get_first(id)
        .and_then(|value| value.as_str())
        .ok_or_else(|| StoreError::Corrupt("no id field on a search hit".to_string()))?;
    text.parse()
        .map_err(|source| StoreError::Corrupt(format!("{text:?}: {source}")))
}
