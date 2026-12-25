//! The group's catalogue: one iroh-docs document, replicated between members.
//!
//! One document per group, and its identity is *derived* rather than
//! distributed. The alternative — generating a random namespace secret and
//! carrying it in the membership log — was built and then thrown away: a
//! secret every member can read out of the log is not a secret from any
//! member, and a non-member never gets far enough to use it, because the
//! allowlist refuses the connection (§5.1 says as much: the namespace secret
//! is a bearer token of convenience, not access control). What it bought was
//! an event, a stored-format break and a repair path for groups founded
//! before it existed. So the key is `blake3(domain || group_id)`, which every
//! member can compute from what it already has, and the log goes back to
//! carrying membership alone.
//!
//! Everything lives in this one document, under key prefixes (`item/...`, and
//! later `rating/...`). Separate documents only buy separate *audiences* —
//! syncing one without the other, or writing one without the other — and
//! nothing asks for that yet. A later phase that wants it derives a second
//! key beside this one; nothing here has to move.

mod community;
mod fetching;
mod opening;
mod peers;

pub use community::{ItemBookmarks, ReadBookmark, ReadWish, RecordedFailure};
pub use opening::catalogue_key;

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use distlib_consensus::MembershipState;
use distlib_core::{
    Absorbed, CommunityKey, ContentHash, Item, ItemId, Key, MemberId, Rating, Review,
    community::CLEARED, lock,
};
use distlib_net::{Protocols, Transport};
use futures_lite::stream::StreamExt as _;
use iroh::{PublicKey, SecretKey};
use iroh_blobs::{
    BlobsProtocol,
    api::{Store as BlobStore, TempTag, proto::BlobStatus},
    provider::events::EventSender,
};
use iroh_docs::{
    Author, AuthorId, Entry,
    actor::SyncHandle,
    api::Doc,
    engine::{DefaultAuthorStorage, Engine},
    protocol::Docs,
    store::{FlatQuery, Query, QueryBuilder, SortBy, SortDirection, Store as DocumentStore},
};
use tokio::{sync::watch, task::JoinHandle};
use tracing::Instrument as _;

use self::{
    community::values_by_member,
    opening::{Opening, open_when_founded},
};
use crate::{
    availability::Holdings,
    changes::{self, Changes, Feed, SyncState},
    error::{Result, SyncError},
    protection::{CatalogueProtection, WritesSinceTheLastPass},
};

/// The replica database, inside the directory the caller names.
const REPLICAS: &str = "docs.redb";

/// What this subsystem needs advertised on the endpoint.
///
/// **Gossip is not in here, and the catalogue does not work without it.** A
/// document's live updates travel over the process's gossip swarm, so a node
/// that does not serve `iroh-gossip` gets whatever the first reconciliation
/// brought and then never hears another word — quietly, with no error on
/// either side. One ALPN has one owner (a router keeps the last handler
/// registered for one, silently), and gossip's owner is the membership node,
/// which needs it for the log. Anything assembling a process therefore serves
/// both lists, which is what `distlib::alpns` does.
///
/// Declared apart from the handlers for the same reason
/// [`distlib_consensus::alpns`] is: the endpoint is bound before any handler
/// exists, so the two lists are written separately and kept in step by being
/// compared — see the agreement test over the composed set.
pub fn alpns() -> Vec<Vec<u8>> {
    vec![iroh_docs::ALPN.to_vec(), iroh_blobs::ALPN.to_vec()]
}

/// One item as this node currently holds it, for a reader that projects it:
/// the item, its ratings and reviews, and two facts about them.
///
/// See [`Catalogue::read_item`] for why the two extra facts are here rather
/// than on [`Item`]: neither is written by anybody, and both are lost the
/// moment the entries are folded together.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadItem {
    pub item: Item,
    /// Every member's rating, each counted only if that member wrote it (D9)
    /// — whoever is still a member or not, which is the reader's to filter.
    pub ratings: BTreeMap<MemberId, Rating>,
    /// Every member's review, counted the same way.
    pub reviews: BTreeMap<MemberId, Review>,
    /// Who wrote the item's file list first (P5-66): of the lists that
    /// fingerprint to the id, the one with the earliest timestamp, then the
    /// lowest author. It added the item (phase 5's D1 and D8). `None` until a
    /// list is here, and until then this is not an item yet.
    pub creator: Option<MemberId>,
    /// The newest timestamp among the item's own entries, in microseconds
    /// since the epoch — iroh-docs' own clock for the record. A rating or a
    /// review is not a change to the item, so neither moves it.
    pub last_modified: u64,
    /// The content of the entries left out because it has not arrived — one
    /// of the item's own, or a rating or review.
    ///
    /// The item is still worth projecting: what is here is true, and §5.2's
    /// catalogue is grow-only, so the rest only adds. This says to come back
    /// once one of these lands (6g-8g2).
    pub content_missing: BTreeSet<ContentHash>,
}

/// What [`Catalogue::read_files`] found besides the files themselves.
#[derive(Debug, Default)]
struct ReadFiles {
    creator: Option<MemberId>,
    content_missing: BTreeSet<ContentHash>,
    /// When the list taken was written.
    last_modified: u64,
}

/// The content an entry's value is, as the rest of distlib names a blob.
fn content_hash(entry: &Entry) -> ContentHash {
    ContentHash::from_bytes(*entry.content_hash().as_bytes())
}

/// Folds `entry` into `item`, logging what this build cannot use.
fn absorb(item: &mut Item, entry: &Entry, value: &[u8]) -> Absorbed {
    let absorbed = item.absorb(entry.key(), value);
    let key = String::from_utf8_lossy(entry.key());
    match absorbed {
        Absorbed::Took | Absorbed::Unknown => {}
        // Both worth saying out loud and neither worth failing for: the first
        // means somebody wrote something this build cannot read, the second
        // means the prefix query answered with a key about another item, which
        // would be a bug in either the query or the key encoding.
        Absorbed::Unreadable => {
            tracing::warn!(%key, "a catalogue entry holds a value this build cannot read")
        }
        Absorbed::NotThisItem => {
            tracing::warn!(%key, id = %item.id, "a prefix search for one item answered with another")
        }
        Absorbed::WrongFingerprint => {
            tracing::warn!(%key, author = %entry.author(), "a file list that is not the item's own; leaving it out")
        }
    }
    absorbed
}

/// A local file imported into the blob store, kept from garbage collection
/// only while this is held: whoever imported it tags it before letting go.
#[derive(Debug)]
pub struct ImportedFile {
    pub hash: ContentHash,
    pub size: u64,
    _protected: TempTag,
}

/// Where the catalogue keeps what it holds.
#[derive(Debug)]
pub struct CatalogueStorage {
    /// The blob store entry values live in, shared with media.
    pub blobs: BlobStore,
    /// The directory for the documents; `None` keeps them in memory.
    pub documents: Option<PathBuf>,
    /// The other half of `blobs`' garbage collection callback, through which
    /// the documents protect every blob they reference, and this node's writes
    /// theirs until the next pass. `None` for a store that never collects.
    pub protect: Option<CatalogueProtection>,
    /// The provider events every blob this node serves goes through: see
    /// `distlib_net::blobs::serving_events`. `None` serves without any.
    pub serving_events: Option<EventSender>,
}

/// The catalogue subsystem: the document, the stores under it, and the task
/// that opens it once this node knows which group it is in.
#[derive(Debug, Clone)]
pub struct Catalogue {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    docs: Docs,
    /// The document store's actor, to put its writes on disk before a write
    /// returns: it commits them up to half a second later otherwise.
    document_store: SyncHandle,
    /// The document store's counts, of which [`Catalogue::store_requests_taken`].
    store_metrics: Arc<iroh_docs::metrics::Metrics>,
    blobs: BlobsProtocol,
    /// This node's key, as an iroh-docs author.
    ///
    /// The node's own key, so `AuthorId == MemberId` by construction and "who
    /// wrote this entry" needs nothing stored beside the entry. The cost,
    /// stated rather than buried: the same ed25519 key signs iroh's TLS
    /// handshakes and docs entries. The two are domain-separated by protocol
    /// and neither is an oracle for the other.
    author: AuthorId,
    /// The same key as a member: who this node's community entries name.
    me: MemberId,
    /// Where a write keeps its value until the next collection pass begins;
    /// `None` when nothing collects.
    writes_since_the_last_pass: Option<WritesSinceTheLastPass>,
    /// The document, once there is a group to derive it from.
    open: watch::Receiver<Option<Doc>>,
    /// What the document's one subscription reports, from when it opened.
    feed: Feed,
    /// Which items this node holds — see [`Catalogue::holdings`].
    holdings: Holdings,
    /// Waiting for the group, then opening and syncing. Aborted on shutdown.
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Catalogue {
    /// Starts the catalogue on `transport`, keeping what it holds in `storage`.
    ///
    /// Returns as soon as the engines are up, which is before there is a
    /// document: the catalogue's identity comes from the group id, and a node
    /// that has just joined has not fetched the log yet. The task this spawns
    /// waits for the group the way the gossip task does, then opens the
    /// document and starts syncing with the core group.
    pub async fn start(
        transport: Transport,
        storage: CatalogueStorage,
        key: &SecretKey,
        membership: watch::Receiver<MembershipState>,
    ) -> Result<Self> {
        // A directory rather than a file, because iroh-docs keeps its author
        // storage beside the replicas and later phases may keep more; the
        // caller names the directory and this owns what is in it.
        let CatalogueStorage {
            blobs,
            documents,
            protect,
            serving_events,
        } = storage;
        let replicas = match &documents {
            Some(dir) => {
                let failed = |source: std::io::Error| SyncError::DocumentStore {
                    path: dir.clone(),
                    source: source.into(),
                };
                std::fs::create_dir_all(dir).map_err(failed)?;
                DocumentStore::persistent(dir.join(REPLICAS)).map_err(|source| {
                    SyncError::DocumentStore {
                        path: dir.clone(),
                        source: source.into(),
                    }
                })?
            }
            None => DocumentStore::memory(),
        };

        // `Docs::persistent` would be the obvious call and is deliberately not
        // used: it pairs the replica store with
        // `DefaultAuthorStorage::Persistent`, a `default-author` file that is
        // a second copy of this node's identity and hard-errors when the two
        // disagree. The author is the node key, derived every start, so there
        // is nothing to persist and nothing to fall out of step.
        // Cloned rather than built twice: `downloader` spawns an actor, and a
        // second one would be a second pool of connections to the same peers.
        // The engine drives it for the content it knows to ask for; the task
        // below drives the same one for the content it never asked for.
        let downloader = blobs.downloader(&transport.endpoint);
        let (documents_protection, writes_since_the_last_pass) = protect
            .map(|protect| (protect.documents, protect.writes))
            .unzip();
        let engine = Engine::spawn(
            transport.endpoint.clone(),
            transport.gossip.clone(),
            replicas,
            blobs.clone(),
            downloader.clone(),
            DefaultAuthorStorage::Mem,
            documents_protection,
        )
        .await
        .map_err(SyncError::docs("started"))?;
        let store_metrics = Arc::clone(engine.metrics());
        let document_store = engine.sync.clone();
        let docs = Docs::new(engine);

        let author = Author::from(key.clone());
        let author_id = author.id();
        docs.author_import(author)
            .await
            .map_err(SyncError::docs("given this node's author key"))?;

        let (opened, open) = watch::channel(None);
        let (pump, feed) = changes::feed();
        let me = MemberId::from(key.public());
        // Names the node on every line the catalogue logs, which several nodes
        // in one test process otherwise share (C25's diagnosis). Debug, so the
        // default filter never builds it; a root, so it does not inherit
        // whichever node's span happened to be current when this was called.
        let span = tracing::debug_span!(parent: None, "catalogue", me = %me.fmt_short());
        let task = tokio::spawn(
            open_when_founded(Opening {
                docs: docs.clone(),
                blobs: blobs.clone(),
                downloader,
                membership,
                me,
                opened,
                pump,
                directory: transport.directory.clone(),
            })
            .instrument(span),
        );

        Ok(Self {
            inner: Arc::new(Inner {
                blobs: BlobsProtocol::new(&blobs, serving_events),
                holdings: Holdings::new(blobs),
                docs,
                document_store,
                store_metrics,
                author: author_id,
                me,
                writes_since_the_last_pass,
                open,
                feed,
                task: Mutex::new(Some(task)),
            }),
        })
    }

    /// What this subsystem needs the process's router to serve.
    ///
    /// Both handlers, because docs cannot work without blobs: an entry's value
    /// *is* a blob, so a node that served documents and not content would
    /// replicate the keys and none of the values.
    pub fn protocols(&self) -> Protocols {
        vec![
            (iroh_docs::ALPN.to_vec(), Box::new(self.inner.docs.clone())),
            (
                iroh_blobs::ALPN.to_vec(),
                Box::new(self.inner.blobs.clone()),
            ),
        ]
    }

    /// Whether the documents' store still answers: the first of its
    /// documents, iroh-docs' namespaces, of which a node has one, its
    /// group's catalogue. That stops for good once a write to its database
    /// fails, a full disk's for one (6e-0).
    ///
    /// **It may never return**: a request that reaches iroh-docs' store as it
    /// stops is never answered, nor dropped. The store replies to its
    /// shutdown before it lets go of its queue, and the queue keeps what is in
    /// it for as long as anyone can still send to it. How long to wait is the
    /// caller's to say (6g-8d).
    pub async fn check(&self) -> Result<()> {
        let mut documents = self
            .inner
            .docs
            .list()
            .await
            .map_err(SyncError::docs("listed"))?;
        documents
            .next()
            .await
            .transpose()
            .map_err(SyncError::docs("listed"))?;
        Ok(())
    }

    /// How many requests the document store has taken up since it started.
    /// It climbs while the store works, through a long sync whose entries it
    /// already holds too, and stops when the store does: what tells a store
    /// too busy to answer [`Self::check`] soon from one that stopped (6g-8g3).
    pub fn store_requests_taken(&self) -> u64 {
        self.inner.store_metrics.actor_tick_main.get()
    }

    /// Waits until this node has a catalogue to read and write.
    ///
    /// Which is to say: until it knows what group it is in. A founder reaches
    /// this immediately; a node that has just joined waits for its first
    /// fetch of the membership log.
    pub async fn ready(&self) {
        let mut open = self.inner.open.clone();
        // The borrow is dropped before the await, and a value that arrived
        // before this call is seen by the first check rather than waited for.
        while open.borrow_and_update().is_none() {
            if open.changed().await.is_err() {
                tracing::error!("the catalogue task ended before the catalogue opened");
                return;
            }
        }
    }

    /// Writes one entry, replacing whatever this node wrote there before, and
    /// returns once it is on disk.
    pub async fn put(&self, key: impl AsRef<[u8]>, value: impl Into<bytes::Bytes>) -> Result<()> {
        self.put_unflushed(key, value).await?;
        self.flush().await
    }

    /// Puts what this node has written and kept so far on disk. Both stores
    /// commit their writes up to half a second later by themselves, and a
    /// node killed in between loses them (#310). The blob store first, so the
    /// document never names a value the disk does not have.
    pub async fn flush(&self) -> Result<()> {
        self.inner
            .blobs
            .store()
            .sync_db()
            .await
            .map_err(SyncError::content("put on disk"))?;
        self.inner
            .document_store
            .flush_store()
            .await
            .map_err(SyncError::docs("put on disk"))
    }

    /// [`Self::put`], left for the stores to put on disk.
    ///
    /// Its value is kept until the next collection pass begins: see
    /// [`CatalogueProtection`].
    async fn put_unflushed(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<bytes::Bytes>,
    ) -> Result<()> {
        let doc = self.document()?;
        let value = value.into();
        let size = value.len() as u64;
        let imported = self
            .inner
            .blobs
            .store()
            .add_bytes(value)
            .temp_tag()
            .await
            .map_err(SyncError::content("stored a value to write"))?;
        doc.set_hash(
            self.inner.author,
            key.as_ref().to_vec(),
            imported.hash(),
            size,
        )
        .await
        .map_err(SyncError::docs("written to"))?;
        if let Some(writes) = &self.inner.writes_since_the_last_pass {
            writes.hold(imported);
        }
        Ok(())
    }

    /// Clears what this node wrote at `key`: writes [`CLEARED`] over it,
    /// which reads leave out.
    ///
    /// Never an iroh-docs delete: an older copy of the entry, synced back by a
    /// peer that had not seen the delete yet, replaces it (C58,
    /// `tests/iroh_docs.rs`); a newer value it cannot.
    async fn clear(&self, key: String) -> Result<()> {
        self.put(key, CLEARED).await
    }

    /// Reads one entry: the latest value any member wrote at `key`.
    ///
    /// `Ok(None)` means nobody has written that key.
    /// [`SyncError::MissingContent`] means somebody has and the bytes have not
    /// landed here yet — see `content` below for why those are two answers
    /// and not one. A caller polling for an entry to appear treats the second
    /// as "not yet" rather than as a failure.
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<bytes::Bytes>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_exact(key.as_ref());
        let Some(entry) = doc
            .get_one(query)
            .await
            .map_err(SyncError::docs("read from"))?
        else {
            return Ok(None);
        };
        self.content(&entry)
            .await?
            .ok_or_else(|| SyncError::MissingContent {
                hash: entry.content_hash().to_string(),
            })
            .map(Some)
    }

    /// The content of one entry, or `None` if it has not arrived here yet.
    ///
    /// **An entry and its content arrive separately.** Set reconciliation
    /// brings the key and the hash of its value, and the engine's downloader
    /// fetches the value afterwards — which is why `LiveEvent` has both
    /// `InsertRemote { content_status }` and a later `ContentReady`.
    ///
    /// So the store is *asked*, rather than the answer inferred from a failed
    /// read: `get_bytes` reports seven kinds of trouble and only one of them is
    /// "we do not have this yet", so a caller polling for content to arrive
    /// would wait for ever on the other six. `None` is that one state. Anything
    /// that goes wrong on the way stays an error, here as much as in
    /// [`Self::get`] — the two differ only in how they say "not yet", because
    /// reading a whole item treats a field still on its way as a field the item
    /// does not have, while reading one key by name has a caller waiting on it.
    async fn content(&self, entry: &Entry) -> Result<Option<bytes::Bytes>> {
        let blobs = self.inner.blobs.store().blobs();
        let hash = entry.content_hash();
        let status = blobs.status(hash).await.map_err(SyncError::content(
            "asked whether an entry's content is here",
        ))?;
        if !matches!(status, BlobStatus::Complete { .. }) {
            return Ok(None);
        }
        blobs
            .get_bytes(hash)
            .await
            .map(Some)
            .map_err(SyncError::content("reading an entry's content"))
    }

    /// Hashes and stores `path`'s bytes as one blob backing this catalogue,
    /// without writing any entry that points at it.
    ///
    /// **Copies the bytes in** (iroh-blobs' `ImportMode::Copy`, what
    /// [`iroh_blobs::api::blobs::Blobs::add_path`] defaults to) rather than
    /// referencing the file where it sits, so the caller's own copy can move
    /// or be deleted the moment this returns — a file `library.add` was
    /// pointed at is not this node's responsibility to keep in place.
    ///
    /// Into the *same* store [`Self::protocols`] serves
    /// [`iroh_blobs::ALPN`] from, which is what makes the result fetchable by
    /// anyone the moment an entry names it — there is only one blob store
    /// backing one catalogue, the one 2a-2 wired in at construction.
    ///
    /// Kept only while the returned [`ImportedFile`] is held, since the item
    /// it belongs to, and so the tag that keeps it, is not known until every
    /// file of the item is hashed.
    pub async fn add_file(&self, path: &Path) -> Result<ImportedFile> {
        let size = tokio::fs::metadata(path)
            .await
            .map_err(|source| SyncError::LocalFile {
                path: path.to_owned(),
                source,
            })?
            .len();
        let protected = self
            .inner
            .blobs
            .store()
            .blobs()
            .add_path(path)
            .temp_tag()
            .await
            .map_err(SyncError::content("importing a local file"))?;
        Ok(ImportedFile {
            hash: ContentHash::from_bytes(*protected.hash().as_bytes()),
            size,
            _protected: protected,
        })
    }

    /// Writes what `item` says, and only that.
    ///
    /// One entry per field the item has, so two members improving the same
    /// item at once do not clobber each other: iroh-docs resolves
    /// last-writer-wins per key, and a field nobody touched is a key nobody
    /// wrote. An `Item` with one field set is a one-key update — see
    /// [`Item::entries`].
    pub async fn write(&self, item: &Item) -> Result<()> {
        for (key, value) in item.entries() {
            self.put_unflushed(key, value).await?;
        }
        self.flush().await
    }

    /// Reads one item back out of the entries that make it up.
    ///
    /// `None` until this node holds the item's file list: an item is its
    /// files (P5-66). Otherwise the item as far as this node knows it: a field
    /// still arriving, or whose content has not landed yet, is left out. A
    /// caller that needs to know the difference watches for it to fill in.
    pub async fn item(&self, id: ItemId) -> Result<Option<Item>> {
        Ok(self
            .read_item(id)
            .await?
            .filter(|read| read.creator.is_some())
            .map(|read| read.item))
    }

    /// [`Self::item`], with what a read model needs beside it.
    ///
    /// Two extra facts, both of which the fold into an [`Item`] destroys and
    /// neither of which can be recovered from the result:
    ///
    /// * **when it last changed** — the newest timestamp among the entries it
    ///   was built from, which is §5.2's `last_modified`. It is not a field,
    ///   because nobody writes it: the document already records when each entry
    ///   was written, and a field would be a second answer able to disagree.
    /// * **whether anything was left out** — an item whose content is still
    ///   arriving reads as a smaller item, and the two are indistinguishable
    ///   afterwards. A reader that projected one needs to know to come back.
    ///
    /// And its ratings and reviews, read as [`Self::ratings`] and
    /// [`Self::reviews`] read them, since a re-read of the item is when they
    /// are projected. **They do not make an item**: an item nobody has
    /// written an entry of is still `None`, however many members rated it.
    pub async fn read_item(&self, id: ItemId) -> Result<Option<ReadItem>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_prefix(Key::prefix_of(id));
        let entries = doc
            .get_many(query)
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut item = Item::new(id);
        let mut last_modified = 0;
        let mut content_missing = BTreeSet::new();
        let mut found = false;
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            found = true;
            // Read per author below: the latest list may be somebody's stray.
            if matches!(Key::parse(entry.key()), Some(Key::Files { .. })) {
                continue;
            }
            last_modified = last_modified.max(entry.timestamp());
            let Some(value) = self.content(&entry).await? else {
                content_missing.insert(content_hash(&entry));
                tracing::debug!(
                    key = %String::from_utf8_lossy(entry.key()),
                    "the content of this entry has not arrived yet; leaving the field out"
                );
                continue;
            };
            absorb(&mut item, &entry, &value);
        }
        if !found {
            return Ok(None);
        }
        let files = self.read_files(&mut item).await?;

        let ratings = self
            .read_community_entries(CommunityKey::ratings_of(id), Rating::decode)
            .await?;
        let reviews = self
            .read_community_entries(CommunityKey::reviews_of(id), Review::decode)
            .await?;
        content_missing.extend(files.content_missing);
        content_missing.extend(ratings.content_missing);
        content_missing.extend(reviews.content_missing);
        Ok(Some(ReadItem {
            item,
            creator: files.creator,
            content_missing,
            ratings: values_by_member(ratings.entries),
            reviews: values_by_member(reviews.entries),
            last_modified: last_modified.max(files.last_modified),
        }))
    }

    /// Reads every author's file list of `item` and takes the first written
    /// of those that are the item's own: any two of them list the same files,
    /// and (timestamp, author) picks the same one on every node.
    async fn read_files(&self, item: &mut Item) -> Result<ReadFiles> {
        let doc = self.document()?;
        let key = Key::Files { item: item.id }.encode();
        let entries = doc
            .get_many(every_author_by_key().key_exact(&key))
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut read = ReadFiles::default();
        let mut first: Option<(u64, MemberId, Item)> = None;
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            let Some(value) = self.content(&entry).await? else {
                read.content_missing.insert(content_hash(&entry));
                tracing::debug!(%key, "the content of a file list has not arrived yet; leaving it out");
                continue;
            };
            let Ok(author) = PublicKey::from_bytes(entry.author().as_bytes()) else {
                tracing::warn!(author = %entry.author(), "a file list's author is not a member id");
                continue;
            };
            let author = MemberId::from(author);
            let mut listed = Item::new(item.id);
            if absorb(&mut listed, &entry, &value) != Absorbed::Took {
                continue;
            }
            let written = (entry.timestamp(), author);
            if first
                .as_ref()
                .is_none_or(|(at, by, _)| written < (*at, *by))
            {
                first = Some((written.0, written.1, listed));
            }
        }
        if let Some((at, by, listed)) = first {
            item.files = listed.files;
            read.creator = Some(by);
            read.last_modified = at;
        }
        Ok(read)
    }

    /// Whether `member` has written anything to the document: one lookup in
    /// its own author's range, not a pass over the document.
    pub async fn has_written(&self, member: MemberId) -> Result<bool> {
        let written = self
            .document()?
            .get_one(Query::author(AuthorId::from(member.as_bytes())))
            .await
            .map_err(SyncError::docs("read from"))?;
        Ok(written.is_some())
    }

    /// Every item this node holds an entry for.
    ///
    /// `single_latest_per_key` like every other read here, and it matters more
    /// than usual: the unfiltered query answers with every historical version
    /// of every key, so a replay would walk the document's whole history to
    /// arrive at the same set of ids.
    pub async fn item_ids(&self) -> Result<BTreeSet<ItemId>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_prefix(Key::all_items());
        let entries = doc
            .get_many(query)
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut keys = Vec::new();
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            keys.push(entry.key().to_vec());
        }
        Ok(crate::changes::items_in(keys.iter().map(Vec::as_slice)))
    }

    /// Watches the catalogue for what a read model has to re-read.
    ///
    /// Take this **before** replaying the document: see [`Changes`]. One
    /// reader only — see [`Feed::changes`].
    pub fn changes(&self) -> Result<Changes> {
        self.document()?;
        Ok(self.inner.feed.changes())
    }

    /// Who this node is connected to for the catalogue, and how its last sync
    /// round with each peer went — the empty state until the document opens.
    pub fn sync_status(&self) -> watch::Receiver<SyncState> {
        self.inner.feed.sync_status()
    }

    /// Which items this node holds in full, kept by whoever changes it: the
    /// projection for every item it reads, and a download when it finishes.
    pub fn holdings(&self) -> &Holdings {
        &self.inner.holdings
    }

    /// This node's author id, which is its member id.
    pub fn author(&self) -> AuthorId {
        self.inner.author
    }

    /// This node's member id.
    pub fn me(&self) -> MemberId {
        self.inner.me
    }

    /// Stops the subsystem's own task. The engines stop with the router.
    pub fn shutdown(&self) {
        if let Some(task) = lock(&self.inner.task).take() {
            task.abort();
        }
    }

    fn document(&self) -> Result<Doc> {
        self.inner
            .open
            .borrow()
            .clone()
            .ok_or(SyncError::NoGroupYet)
    }
}

/// Every author's entries under a key or a key prefix, in key order.
///
/// A flat query sorts by author unless told otherwise, and iroh-docs answers
/// one that names no author by scanning the whole document (iroh-docs 0.101
/// `store/fs/query.rs:53`): reading one item cost as much as reading the
/// catalogue, and a replay grew with its square. In key order the same query
/// is a range of the key index. No reader depends on the order.
fn every_author_by_key() -> QueryBuilder<FlatQuery> {
    Query::all().sort_by(SortBy::KeyAuthor, SortDirection::Asc)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The queries that read every author's entries under a key ask for key
    /// order: in author order iroh-docs scans the whole document for each.
    #[test]
    fn every_author_by_key_asks_for_key_order() {
        let query: Query = every_author_by_key().key_exact(b"some key").build();
        assert!(
            format!("{query:?}").contains("KeyAuthor"),
            "a whole-document scan per read: {query:?}"
        );
    }
}
