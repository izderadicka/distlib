//! `library.*` but adding and downloading: finding items, and editing what
//! they say.

use distlib_core::{Item, ItemFields, ItemId};
use serde::{Deserialize, Serialize};

use super::Api;
use crate::{
    answers::{
        BookmarkRecord, ItemPage, ItemRecord, ItemSummary, ItemWritten, MemberReview, Ratings,
        Reindexed,
    },
    availability::Seen,
    rpc::Error,
};

impl Api {
    /// `admin.reindex` — rebuilds the read model from the document, the same
    /// replay a cold start runs (§5.4, P2-19). Answers once it has finished,
    /// with the items that did not project (6g-3).
    pub(super) async fn reindex(&self) -> Result<Reindexed, Error> {
        Ok(Reindexed {
            not_projected: self.projection.reindex().await?,
        })
    }

    /// `library.search` — ranks items in the search index for `query`, then
    /// reads each hit's fields from the read model, as the index holds only
    /// enough to rank by. One at a time, in the order of the ranking.
    ///
    /// Paged by `offset` and `limit`, and answers with `total`, the number of
    /// matches in all (3a-6). There are no `filters`: see [`Search`].
    pub(super) async fn search(&self, params: Search) -> Result<ItemPage, Error> {
        let page = self
            .search
            .search_page(&params.query, params.offset, params.limit.min(MAX_PAGE))
            .await?;

        let seen = self.seen();
        let mut results = Vec::with_capacity(page.items.len());
        for id in page.items {
            // `item_fields`, not `item`: a hit is shown a summary, and reading
            // every file row along with it would be a query this response
            // never uses the answer to — `library.item` is where a caller
            // reads those.
            if let Some(stored) = self.store.item_fields(id).await? {
                results.push(seen.hit(&stored.item));
            }
        }
        Ok(ItemPage {
            results,
            total: page.total,
        })
    }

    /// `library.list` — every item, a page at a time (3a-6), with the same
    /// summaries as `library.search`, and `total`, the number of items in all.
    /// In [`Store::page`]'s order. An offset past the end is an empty page, not
    /// an error.
    ///
    /// [`Store::page`]: distlib_store::Store::page
    pub(super) async fn list(&self, params: List) -> Result<ItemPage, Error> {
        let page = self
            .store
            .page(params.offset, params.limit.min(MAX_PAGE))
            .await?;
        let seen = self.seen();
        Ok(ItemPage {
            results: page
                .items
                .iter()
                .map(|stored| seen.hit(&stored.item))
                .collect(),
            total: page.total,
        })
    }

    /// `library.item` — the full record the read model holds for one item;
    /// its `availability`: `held`, `providers`, the online `holders` and
    /// `unknown` members behind them, and who is `online`; and current
    /// members' `ratings`,
    /// `reviews` and `bookmarks`.
    pub(super) async fn item(&self, params: ItemParams) -> Result<ItemRecord, Error> {
        let stored = self
            .store
            .item(params.item_id)
            .await?
            .ok_or_else(|| Error::failed(format!("no such item: {}", params.item_id)))?;

        let custodians = self.custody.custodians(&stored.custody_item());
        let bookmarks = self.store.bookmarks_of(params.item_id).await?;
        Ok(ItemRecord {
            summary: ItemSummary::from(&stored.item),
            lang: stored.item.lang,
            description: stored.item.description,
            files: stored.item.files,
            added_by: stored.creator,
            custodians,
            last_modified: stored.last_modified,
            availability: self.seen().of(&params.item_id),
            ratings: Ratings::of(&stored.ratings, self.node.id()),
            reviews: stored
                .reviews
                .into_iter()
                .map(|(member, review)| MemberReview { member, review })
                .collect(),
            bookmarks: bookmarks.iter().map(BookmarkRecord::from).collect(),
        })
    }

    /// Who is online and what they hold, as of now.
    pub(super) fn seen(&self) -> Seen<'_> {
        Seen::now(&self.availability, self.catalogue.holdings())
    }

    /// `library.edit_metadata` — writes the fields given, and only those: each
    /// is an entry of its own, so two members editing two fields both keep
    /// their edit. **A field cannot be cleared**, as there is no entry that
    /// says "no value".
    ///
    /// **The item must already be in this node's document**: editing one nobody
    /// added would create an item with no files.
    pub(super) async fn edit_metadata(&self, params: EditMetadata) -> Result<ItemWritten, Error> {
        let EditMetadata { item_id, fields } = params;
        let mut edit = Item::new(item_id);
        edit.set(fields);
        if edit == Item::new(item_id) {
            return Err(Error::invalid_params(
                "library.edit_metadata needs at least one field to write",
            ));
        }
        self.refuse_unknown_item(item_id).await?;
        self.catalogue.write(&edit).await?;
        Ok(ItemWritten { item_id })
    }

    /// Refuses an item this node's document has no entry of: writing about it
    /// would describe an item nobody added.
    pub(super) async fn refuse_unknown_item(&self, item_id: ItemId) -> Result<(), Error> {
        match self.catalogue.item(item_id).await? {
            Some(_) => Ok(()),
            None => Err(Error::failed(format!("no such item: {item_id}"))),
        }
    }
}

/// A ceiling on a page's `limit` — `library.search`'s and `library.list`'s —
/// whatever a caller asks for.
///
/// This listener is loopback and token-gated (§7.1, P1-25), so this is a
/// guard against a mistake rather than an attacker — but tantivy's
/// `TopDocs::with_limit` allocates a heap sized to it, and no legitimate
/// caller of a personal library needs a single page bigger than this.
const MAX_PAGE: usize = 500;

/// `library.search`'s params.
///
/// There are no `filters` (P2-21). A query can name `authors`, `genres` and
/// `series` itself, as in `authors:herbert`; `kind` and `lang` cannot be
/// filtered by.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Search {
    query: String,
    #[serde(default)]
    offset: usize,
    #[serde(default = "default_page_limit")]
    limit: usize,
}

/// `library.list`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct List {
    #[serde(default)]
    offset: usize,
    #[serde(default = "default_page_limit")]
    limit: usize,
}

/// A page without an explicit `limit`. Small enough to read in one screen,
/// generous enough that "did my one test item show up" never needs one.
fn default_page_limit() -> usize {
    20
}

/// `library.item`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ItemParams {
    item_id: ItemId,
}

/// `library.edit_metadata`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EditMetadata {
    item_id: ItemId,
    fields: ItemFields,
}
