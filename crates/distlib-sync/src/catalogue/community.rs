//! What members say beside the items: ratings, reviews, bookmarks, wishes and
//! probe failures.

use std::collections::{BTreeMap, BTreeSet};

use distlib_core::{
    Bookmark, BookmarkId, Comment, CommunityKey, ContentHash, ItemId, MemberId, ProbeFailure,
    Rating, Review, Wish, WishId, community::CLEARED,
};
use futures_lite::stream::StreamExt as _;
use iroh_docs::store::Query;
use tokio::sync::watch;

use super::{Catalogue, content_hash, every_author_by_key};
use crate::error::{Result, SyncError};

impl Catalogue {
    /// Rates `item` as this node's member, replacing its earlier rating.
    pub async fn rate(&self, item: ItemId, rating: Rating) -> Result<()> {
        let key = CommunityKey::Rating {
            item,
            member: self.inner.me,
        };
        self.put(key.encode(), rating.encode()).await
    }

    /// Reviews `item` as this node's member, replacing its earlier review.
    pub async fn review(&self, item: ItemId, review: &Review) -> Result<()> {
        let key = CommunityKey::Review {
            item,
            member: self.inner.me,
        };
        self.put(key.encode(), review.encode()).await
    }

    /// Clears this node's member's rating of `item`, if it has one.
    pub async fn clear_rating(&self, item: ItemId) -> Result<()> {
        let key = CommunityKey::Rating {
            item,
            member: self.inner.me,
        };
        self.clear(key.encode()).await
    }

    /// Clears this node's member's review of `item`, if it has one.
    pub async fn clear_review(&self, item: ItemId) -> Result<()> {
        let key = CommunityKey::Review {
            item,
            member: self.inner.me,
        };
        self.clear(key.encode()).await
    }

    /// Leaves bookmark `id` on `item` as this node's member, or replaces it.
    pub async fn bookmark(&self, item: ItemId, id: BookmarkId, bookmark: &Bookmark) -> Result<()> {
        let key = CommunityKey::Bookmark {
            item,
            member: self.inner.me,
            bookmark: id,
        };
        self.put(key.encode(), bookmark.encode()).await
    }

    /// Deletes this node's member's bookmark `id` on `item`, if there is one.
    pub async fn delete_bookmark(&self, item: ItemId, id: BookmarkId) -> Result<()> {
        let key = CommunityKey::Bookmark {
            item,
            member: self.inner.me,
            bookmark: id,
        };
        self.clear(key.encode()).await
    }

    /// Writes this node's member's entry for `wish`: creating it, or
    /// fulfilling it, or both (D10). Replaces this member's earlier entry.
    pub async fn wish(&self, wish: WishId, entry: &Wish) -> Result<()> {
        let key = CommunityKey::Wish {
            wish,
            member: self.inner.me,
        };
        self.put(key.encode(), entry.encode()).await
    }

    /// Comments on `wish` as this node's member, replacing its earlier comment.
    pub async fn wish_comment(&self, wish: WishId, comment: &Comment) -> Result<()> {
        let key = CommunityKey::WishComment {
            wish,
            member: self.inner.me,
        };
        self.put(key.encode(), comment.encode()).await
    }

    /// Clears this node's member's comment on `wish`, if it has one.
    pub async fn clear_wish_comment(&self, wish: WishId) -> Result<()> {
        let key = CommunityKey::WishComment {
            wish,
            member: self.inner.me,
        };
        self.clear(key.encode()).await
    }

    /// Records this node's member's latest failed probe of `custodian`'s copy
    /// of `item` (phase 5's D12), replacing the one before.
    pub async fn record_probe_failure(
        &self,
        custodian: MemberId,
        item: ItemId,
        failure: &ProbeFailure,
    ) -> Result<()> {
        let key = CommunityKey::ProbeFailure {
            custodian,
            item,
            prober: self.inner.me,
        };
        self.put(key.encode(), failure.encode()).await
    }

    /// Clears this node's member's failures of `custodian`'s copy of `item`,
    /// if it has any.
    pub async fn clear_probe_failure(&self, custodian: MemberId, item: ItemId) -> Result<()> {
        let key = CommunityKey::ProbeFailure {
            custodian,
            item,
            prober: self.inner.me,
        };
        self.clear(key.encode()).await
    }

    /// Every prober's failures of every custodian this node holds, each
    /// counted only if that prober wrote it, with when it was written.
    pub async fn probe_failures(&self) -> Result<Vec<RecordedFailure>> {
        let read = self
            .read_community_entries(CommunityKey::all_probe_failures(), ProbeFailure::decode)
            .await?;
        Ok(read
            .entries
            .into_iter()
            .filter_map(|entry| {
                // The prefix holds no other kind of key.
                let CommunityKey::ProbeFailure {
                    custodian,
                    item,
                    prober,
                } = entry.key
                else {
                    return None;
                };
                Some(RecordedFailure {
                    custodian,
                    item,
                    prober,
                    failure: entry.value,
                    written: entry.written,
                })
            })
            .collect())
    }

    /// Every member's rating of `item` this node holds, each counted only if
    /// that member wrote it (D9).
    pub async fn ratings(&self, item: ItemId) -> Result<BTreeMap<MemberId, Rating>> {
        Ok(values_by_member(
            self.read_community_entries(CommunityKey::ratings_of(item), Rating::decode)
                .await?
                .entries,
        ))
    }

    /// Every member's review of `item` this node holds, each counted only if
    /// that member wrote it (D9).
    pub async fn reviews(&self, item: ItemId) -> Result<BTreeMap<MemberId, Review>> {
        Ok(values_by_member(
            self.read_community_entries(CommunityKey::reviews_of(item), Review::decode)
                .await?
                .entries,
        ))
    }

    /// Every member's entry for `wish` this node holds, each counted only if
    /// that member wrote it (D9). Who created it, and whether it is
    /// fulfilled, is the reader's to resolve from these (D10).
    pub async fn wishes(&self, wish: WishId) -> Result<BTreeMap<MemberId, Wish>> {
        Ok(values_by_member(
            self.read_community_entries(CommunityKey::wish_entries_of(wish), Wish::decode)
                .await?
                .entries,
        ))
    }

    /// Every member's comment on `wish` this node holds, each counted only if
    /// that member wrote it (D9).
    pub async fn wish_comments(&self, wish: WishId) -> Result<BTreeMap<MemberId, Comment>> {
        Ok(values_by_member(
            self.read_community_entries(CommunityKey::comments_on(wish), Comment::decode)
                .await?
                .entries,
        ))
    }

    /// Every member's bookmarks on `item` this node holds, each counted only
    /// if that member wrote it (D9) — by member, then id.
    pub async fn bookmarks(&self, item: ItemId) -> Result<Vec<ReadBookmark>> {
        Ok(self.read_bookmarks(item).await?.bookmarks)
    }

    /// [`Self::bookmarks`], and the content of those left out because it has
    /// not arrived.
    pub async fn read_bookmarks(&self, item: ItemId) -> Result<ItemBookmarks> {
        let CommunityEntries {
            entries,
            content_missing,
        } = self
            .read_community_entries(CommunityKey::bookmarks_of(item), Bookmark::decode)
            .await?;
        let mut bookmarks: Vec<ReadBookmark> = entries
            .into_iter()
            .filter_map(|entry| {
                // The prefix holds bookmarks and nothing else.
                let CommunityKey::Bookmark {
                    member, bookmark, ..
                } = entry.key
                else {
                    return None;
                };
                Some(ReadBookmark {
                    member,
                    id: bookmark,
                    bookmark: entry.value,
                    last_modified: entry.written,
                })
            })
            .collect();
        bookmarks.sort_unstable_by_key(|read| (read.member, read.id));
        Ok(ItemBookmarks {
            bookmarks,
            content_missing,
        })
    }

    /// [`Self::wishes`] and [`Self::wish_comments`] together, and the content
    /// of those left out because it has not arrived.
    pub async fn read_wish(&self, wish: WishId) -> Result<ReadWish> {
        let entries = self
            .read_community_entries(CommunityKey::wish_entries_of(wish), Wish::decode)
            .await?;
        let comments = self
            .read_community_entries(CommunityKey::comments_on(wish), Comment::decode)
            .await?;
        Ok(ReadWish {
            content_missing: &entries.content_missing | &comments.content_missing,
            entries: values_by_member(entries.entries),
            comments: values_by_member(comments.entries),
        })
    }

    /// Every wish somebody has an entry for, for a reader replaying the
    /// document. A wish with comments and no entry is not one yet.
    pub async fn wish_ids(&self) -> Result<BTreeSet<WishId>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_prefix(CommunityKey::all_wish_entries());
        let entries = doc
            .get_many(query)
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut wishes = BTreeSet::new();
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            if let Some(CommunityKey::Wish { wish, .. }) = CommunityKey::parse(entry.key()) {
                wishes.insert(wish);
            }
        }
        Ok(wishes)
    }

    /// Every item somebody has bookmarked, for a reader replaying the
    /// document.
    pub async fn bookmarked_item_ids(&self) -> Result<BTreeSet<ItemId>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_prefix(CommunityKey::all_bookmarks());
        let entries = doc
            .get_many(query)
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut items = BTreeSet::new();
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            if let Some(CommunityKey::Bookmark { item, .. }) = CommunityKey::parse(entry.key()) {
                items.insert(item);
            }
        }
        Ok(items)
    }

    /// Reads the community entries under `prefix` that count, decoding each
    /// value with `decode`.
    ///
    /// **An entry counts only if its author is the member its key names**
    /// (D9). iroh-docs checks that an entry is signed by its author and
    /// nothing more, so carol can write `rating/X/bob`; read the way the
    /// item's own fields are, with `single_latest_per_key`, her newer entry
    /// would hide bob's real one (ground truth 9). So this reads every
    /// author's entry — a flat query, one per author and key — and keeps
    /// the one the key's own member wrote.
    ///
    /// Not filtered by who is still a member: that is the read model's
    /// business, and it re-projects when the membership changes. An entry
    /// whose content has not arrived, or which does not `decode`, is left out.
    pub(super) async fn read_community_entries<T>(
        &self,
        prefix: String,
        decode: impl Fn(&[u8]) -> Option<T>,
    ) -> Result<CommunityEntries<T>> {
        let doc = self.document()?;
        let entries = doc
            .get_many(every_author_by_key().key_prefix(prefix))
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut entries_that_count = Vec::new();
        let mut content_missing = BTreeSet::new();
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            let key = String::from_utf8_lossy(entry.key());
            let Some(parsed) = CommunityKey::parse(entry.key()) else {
                tracing::debug!(%key, "not a community key this build reads; left alone");
                continue;
            };
            if entry.author().as_bytes() != parsed.member().as_bytes() {
                tracing::debug!(%key, author = %entry.author(), "written by someone other than the member it names; ignored");
                continue;
            }
            let Some(value) = self.content(&entry).await? else {
                tracing::debug!(%key, "the content of this entry has not arrived yet; leaving it out");
                content_missing.insert(content_hash(&entry));
                continue;
            };
            if value == CLEARED {
                continue;
            }
            let Some(value) = decode(&value) else {
                tracing::warn!(%key, "a community entry holds a value this build cannot read");
                continue;
            };
            entries_that_count.push(CommunityEntry {
                key: parsed,
                value,
                written: entry.timestamp(),
            });
        }
        Ok(CommunityEntries {
            entries: entries_that_count,
            content_missing,
        })
    }

    /// Changed whenever [`Self::probe_failures`] may have: a failure written,
    /// cleared or arrived, or content landed. Take it before reading them.
    pub fn probe_failures_changed(&self) -> watch::Receiver<()> {
        self.inner.feed.probe_failures_changed()
    }
}

/// An item's bookmarks as this node holds them, for a reader that projects
/// them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemBookmarks {
    /// Each counted only if its member wrote it (D9), by member, then id.
    pub bookmarks: Vec<ReadBookmark>,
    /// The content of the bookmarks left out because it has not arrived.
    pub content_missing: BTreeSet<ContentHash>,
}

/// A wish as this node holds it, for a reader that projects it: every
/// member's entry and comment, each counted only if its member wrote it (D9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadWish {
    pub entries: BTreeMap<MemberId, Wish>,
    pub comments: BTreeMap<MemberId, Comment>,
    /// The content of the entries and comments left out because it has not
    /// arrived.
    pub content_missing: BTreeSet<ContentHash>,
}

/// One member's bookmark on an item, as this node holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadBookmark {
    pub member: MemberId,
    pub id: BookmarkId,
    pub bookmark: Bookmark,
    /// When its entry was last written, in microseconds since the epoch — the
    /// bookmark's "updated", which it does not store itself.
    pub last_modified: u64,
}

/// One community entry that counts — a rating, a review, a bookmark, a wish
/// entry or a comment: its parsed key, its decoded value, and when it was
/// written.
pub(super) struct CommunityEntry<T> {
    key: CommunityKey,
    value: T,
    written: u64,
}

/// One prober's recorded failure of one custodian's copy of an item (phase
/// 5's D12).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordedFailure {
    pub custodian: MemberId,
    pub item: ItemId,
    pub prober: MemberId,
    pub failure: ProbeFailure,
    /// When the prober wrote it, in microseconds since the epoch.
    pub written: u64,
}

/// The community entries that count under one key prefix, and the content of
/// those that would have counted but have not arrived.
pub(super) struct CommunityEntries<T> {
    pub(super) entries: Vec<CommunityEntry<T>>,
    pub(super) content_missing: BTreeSet<ContentHash>,
}

/// Each entry's value keyed by the member its key names — for the kinds of
/// entry a member writes once per key, as a rating of an item is.
pub(super) fn values_by_member<T>(entries: Vec<CommunityEntry<T>>) -> BTreeMap<MemberId, T> {
    entries
        .into_iter()
        .map(|entry| (entry.key.member(), entry.value))
        .collect()
}
