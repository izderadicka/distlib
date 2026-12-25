//! What the `library.*` methods answer with, and `admin.reindex`.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

use distlib_core::{
    ContentHash, FileRecord, Item, ItemId, ItemKind, MemberId, Rating, Review, Series, TaskId,
};
use serde::{Deserialize, Serialize};

use super::{BookmarkRecord, UnderPledged};

/// The fields every listing of an item shows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ItemSummary {
    pub item_id: ItemId,
    pub kind: Option<ItemKind>,
    pub title: Option<String>,
    pub authors: Option<Vec<String>>,
    pub genres: Option<Vec<String>>,
    pub series: Option<Series>,
    pub year: Option<i32>,
}

impl From<&Item> for ItemSummary {
    fn from(item: &Item) -> Self {
        Self {
            item_id: item.id,
            kind: item.kind,
            title: item.title.clone(),
            authors: item.authors.clone(),
            genres: item.genres.clone(),
            series: item.series.clone(),
            year: item.year,
        }
    }
}

/// `library.search` and `library.list`: one page of items.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ItemPage {
    pub results: Vec<ItemHit>,
    /// How many there are in all.
    pub total: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ItemHit {
    #[serde(flatten)]
    pub summary: ItemSummary,
    /// Whether this node holds every file of it.
    pub held: bool,
    /// How many online members hold it; `None` while anyone's holdings are
    /// unknown.
    pub providers: Option<usize>,
}

/// `library.item`: everything the read model holds for one item.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ItemRecord {
    #[serde(flatten)]
    pub summary: ItemSummary,
    pub lang: Option<String>,
    pub description: Option<String>,
    pub files: BTreeMap<String, FileRecord>,
    /// Whoever wrote its file list first, member or not any more.
    pub added_by: MemberId,
    /// `None` until custody has been computed.
    pub custodians: Option<Vec<MemberId>>,
    /// In microseconds since the epoch.
    pub last_modified: u64,
    pub availability: ItemAvailability,
    pub ratings: Ratings,
    pub reviews: Vec<MemberReview>,
    pub bookmarks: Vec<BookmarkRecord>,
}

/// Who has an item, this node left out of all but `held`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemAvailability {
    pub held: bool,
    /// As [`ItemHit::providers`].
    pub providers: Option<usize>,
    /// The online members known to hold it.
    pub holders: Vec<MemberId>,
    /// The online members whose holdings are not known yet.
    pub unknown: Vec<MemberId>,
    pub online: BTreeSet<MemberId>,
}

/// Current members' ratings of an item.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Ratings {
    pub average: Option<f64>,
    pub count: u32,
    /// This node's member's own.
    pub mine: Option<Rating>,
}

impl Ratings {
    pub(crate) fn of(ratings: &BTreeMap<MemberId, Rating>, me: MemberId) -> Self {
        let (total, count) = ratings
            .values()
            .fold((0_u32, 0_u32), |(total, count), rating| {
                (total + u32::from(rating.get()), count + 1)
            });
        Self {
            average: (count > 0).then(|| f64::from(total) / f64::from(count)),
            count,
            mine: ratings.get(&me).copied(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemberReview {
    pub member: MemberId,
    pub review: Review,
}

/// `library.add`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Added {
    pub item_id: ItemId,
    /// False when the catalogue had the item already.
    pub created: bool,
    pub title: Option<String>,
    pub under_pledged: Option<UnderPledged>,
}

/// `library.download`: the task fetching the files, and where they go.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DownloadStarted {
    pub task_id: TaskId,
    pub item_id: ItemId,
    pub title: Option<String>,
    pub files: Vec<DownloadTarget>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DownloadTarget {
    pub file: ContentHash,
    pub filename: String,
    pub path: PathBuf,
}

/// The item a call wrote about: `library.edit_metadata`, `community.rate` and
/// `community.review`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemWritten {
    pub item_id: ItemId,
}

/// `admin.reindex`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reindexed {
    /// The items that did not project (6g-3).
    pub not_projected: BTreeSet<ItemId>,
}
