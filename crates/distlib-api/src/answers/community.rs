//! What the `community.*` methods answer with. Times are in microseconds
//! since the epoch.

use std::collections::BTreeMap;

use distlib_core::{BookmarkId, Comment, ItemId, ItemKind, MemberId, ResolvedWish, WishId};
use distlib_store::{ListedBookmark, StoredBookmark};
use serde::{Deserialize, Serialize};

/// One member's bookmark on an item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookmarkRecord {
    pub member: MemberId,
    pub bookmark_id: BookmarkId,
    pub position: String,
    pub note: String,
    pub created_at: u64,
    pub last_modified: u64,
}

impl From<&StoredBookmark> for BookmarkRecord {
    fn from(stored: &StoredBookmark) -> Self {
        Self {
            member: stored.member,
            bookmark_id: stored.id,
            position: stored.bookmark.position().to_owned(),
            note: stored.bookmark.note().to_owned(),
            created_at: stored.bookmark.created_at(),
            last_modified: stored.last_modified,
        }
    }
}

/// `community.bookmarks`: those of current members, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoundBookmarks {
    pub bookmarks: Vec<ItemBookmark>,
}

/// A bookmark with the item it is on and the name of who made it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBookmark {
    #[serde(flatten)]
    pub bookmark: BookmarkRecord,
    pub item_id: ItemId,
    pub title: Option<String>,
    pub member_name: Option<String>,
}

impl From<ListedBookmark> for ItemBookmark {
    fn from(listed: ListedBookmark) -> Self {
        Self {
            bookmark: BookmarkRecord::from(&listed.stored),
            item_id: listed.item,
            title: listed.item_title,
            member_name: listed.member_name,
        }
    }
}

/// `community.bookmark` and `community.bookmark_delete`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookmarkWritten {
    pub item_id: ItemId,
    pub bookmark_id: BookmarkId,
}

/// `community.wish_list`: newest first.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Wishes {
    pub wishes: Vec<WishRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WishRecord {
    pub wish_id: WishId,
    pub creator: MemberId,
    pub kind: Option<ItemKind>,
    pub title: Option<String>,
    pub authors: Option<Vec<String>>,
    pub description: Option<String>,
    pub created_at: Option<u64>,
    pub status: WishState,
    pub fulfilled_by: Vec<Fulfilment>,
    pub comments: Vec<MemberComment>,
}

/// Whether anybody has answered a wish; also what `community.wish_list` can
/// be asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WishState {
    Open,
    Fulfilled,
}

impl WishState {
    pub(crate) fn of(wish: &ResolvedWish) -> Self {
        if wish.is_fulfilled() {
            Self::Fulfilled
        } else {
            Self::Open
        }
    }
}

/// An item a member says answers a wish.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fulfilment {
    pub member: MemberId,
    pub item_id: ItemId,
    /// `None` also while the read model does not have the item yet.
    pub title: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemberComment {
    pub member: MemberId,
    pub comment: Comment,
}

impl WishRecord {
    /// `wish`, each fulfilling item with its title from `titles`.
    pub(crate) fn of(
        wish_id: WishId,
        wish: ResolvedWish,
        comments: BTreeMap<MemberId, Comment>,
        titles: &BTreeMap<ItemId, Option<String>>,
    ) -> Self {
        let status = WishState::of(&wish);
        let wished = wish.wished;
        Self {
            wish_id,
            creator: wish.creator,
            kind: wished.kind,
            title: wished.title,
            authors: wished.authors,
            description: wished.description,
            created_at: wished.created_at,
            status,
            fulfilled_by: wish
                .fulfilled_by
                .into_iter()
                .map(|(member, item_id)| Fulfilment {
                    member,
                    item_id,
                    title: titles.get(&item_id).cloned().flatten(),
                })
                .collect(),
            comments: comments
                .into_iter()
                .map(|(member, comment)| MemberComment { member, comment })
                .collect(),
        }
    }
}

/// `community.wish_create` and `community.wish_comment`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WishWritten {
    pub wish_id: WishId,
}

/// `community.wish_fulfill`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WishFulfilled {
    pub wish_id: WishId,
    pub item_id: ItemId,
}
