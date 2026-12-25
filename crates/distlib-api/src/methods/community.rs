//! `community.*`: ratings, reviews, bookmarks and wishes.

use std::{cmp::Reverse, collections::BTreeMap, time::SystemTime};

use distlib_core::{
    Bookmark, BookmarkId, Comment, ItemId, ItemKind, MemberId, Rating, ResolvedWish, Review, Wish,
    WishFields, WishId, WishStatus, micros_since_epoch,
};
use distlib_store::BookmarkFilter;
use serde::{Deserialize, Serialize};

use super::Api;
use crate::{
    answers::{
        BookmarkWritten, FoundBookmarks, ItemBookmark, ItemWritten, WishFulfilled, WishRecord,
        WishState, WishWritten, Wishes,
    },
    rpc::Error,
};

impl Api {
    /// `community.rate` — rates an item as this node's member, or clears that
    /// rating with `rating: null`. `library.item` shows it once projected.
    pub(super) async fn rate(&self, params: Rate) -> Result<ItemWritten, Error> {
        let Rate { item_id, rating } = params;
        self.refuse_unknown_item(item_id).await?;
        match rating {
            Some(rating) => self.catalogue.rate(item_id, rating).await,
            None => self.catalogue.clear_rating(item_id).await,
        }?;
        Ok(ItemWritten { item_id })
    }

    /// `community.review` — reviews an item as this node's member, or clears
    /// that review with `review: null`.
    pub(super) async fn review(&self, params: ReviewParams) -> Result<ItemWritten, Error> {
        let ReviewParams { item_id, review } = params;
        self.refuse_unknown_item(item_id).await?;
        match review {
            Some(review) => self.catalogue.review(item_id, &review).await,
            None => self.catalogue.clear_review(item_id).await,
        }?;
        Ok(ItemWritten { item_id })
    }

    /// `community.bookmark` — leaves a bookmark on an item as this node's
    /// member, or edits one of its own when `bookmark_id` names it. An edit
    /// keeps when the bookmark was made.
    pub(super) async fn bookmark(&self, params: BookmarkParams) -> Result<BookmarkWritten, Error> {
        let BookmarkParams {
            item_id,
            bookmark_id,
            position,
            note,
        } = params;
        self.refuse_unknown_item(item_id).await?;
        let (bookmark_id, created_at) = match bookmark_id {
            Some(id) => (id, self.own_bookmark(item_id, id).await?.created_at()),
            None => (BookmarkId::random()?, micros_since_epoch(SystemTime::now())),
        };
        let bookmark = Bookmark::new(position, note, created_at)?;
        self.catalogue
            .bookmark(item_id, bookmark_id, &bookmark)
            .await?;
        Ok(BookmarkWritten {
            item_id,
            bookmark_id,
        })
    }

    /// `community.bookmark_delete` — deletes one of this node's member's
    /// bookmarks.
    pub(super) async fn bookmark_delete(
        &self,
        params: BookmarkDelete,
    ) -> Result<BookmarkWritten, Error> {
        let BookmarkDelete {
            item_id,
            bookmark_id,
        } = params;
        self.own_bookmark(item_id, bookmark_id).await?;
        self.catalogue.delete_bookmark(item_id, bookmark_id).await?;
        Ok(BookmarkWritten {
            item_id,
            bookmark_id,
        })
    }

    /// `community.bookmarks` — current members' bookmarks, newest first,
    /// narrowed by `q` (text in the note, the item's title or the member's
    /// name), `member` and `item_id`. "Mine" is `member` set to this node's
    /// own (D13).
    pub(super) async fn bookmarks(&self, params: Bookmarks) -> Result<FoundBookmarks, Error> {
        let Bookmarks { q, member, item_id } = params;
        let found = self
            .store
            .find_bookmarks(BookmarkFilter {
                text: q,
                member,
                item: item_id,
            })
            .await?;
        Ok(FoundBookmarks {
            bookmarks: found.into_iter().map(ItemBookmark::from).collect(),
        })
    }

    /// `community.wish_create` — wishes for something as this node's member: a
    /// new wish, with this member as its creator (D10).
    pub(super) async fn wish_create(&self, params: WishCreate) -> Result<WishWritten, Error> {
        let WishCreate {
            kind,
            title,
            authors,
            description,
        } = params;
        if title.trim().is_empty() {
            return Err(Error::invalid_params("a wish needs a title"));
        }
        let wish_id = WishId::random()?;
        let entry = Wish::new(WishFields {
            kind,
            title: Some(title),
            authors: (!authors.is_empty()).then_some(authors),
            description,
            created_at: Some(micros_since_epoch(SystemTime::now())),
            status: WishStatus::Open,
        })?;
        self.catalogue.wish(wish_id, &entry).await?;
        Ok(WishWritten { wish_id })
    }

    /// `community.wish_list` — every wish the read model holds, resolved
    /// (D10), newest first, with its comments; `status` keeps only the open
    /// or the fulfilled ones.
    pub(super) async fn wish_list(&self, params: WishList) -> Result<Wishes, Error> {
        let mut wishes: Vec<(WishId, ResolvedWish, BTreeMap<MemberId, Comment>)> = self
            .store
            .all_wishes()
            .await?
            .into_iter()
            .filter_map(|(id, stored)| {
                Some((id, ResolvedWish::resolve(&stored.entries)?, stored.comments))
            })
            .filter(|(_, wish, _)| {
                params
                    .status
                    .is_none_or(|status| status == WishState::of(wish))
            })
            .collect();
        wishes.sort_by_key(|(_, wish, _)| Reverse(wish.wished.created_at));

        // Each fulfilling item's title, read once however many wishes it
        // answers; `None` for one the read model has not projected yet.
        let mut titles: BTreeMap<ItemId, Option<String>> = BTreeMap::new();
        for (_, wish, _) in &wishes {
            for item_id in wish.fulfilled_by.values() {
                if !titles.contains_key(item_id) {
                    let stored = self.store.item_fields(*item_id).await?;
                    titles.insert(*item_id, stored.and_then(|stored| stored.item.title));
                }
            }
        }
        Ok(Wishes {
            wishes: wishes
                .into_iter()
                .map(|(id, wish, comments)| WishRecord::of(id, wish, comments, &titles))
                .collect(),
        })
    }

    /// `community.wish_comment` — comments on a wish as this node's member,
    /// replacing its earlier comment, or clears it with `comment: null`.
    pub(super) async fn wish_comment(
        &self,
        params: WishCommentParams,
    ) -> Result<WishWritten, Error> {
        let WishCommentParams { wish_id, comment } = params;
        self.known_wish_entries(wish_id).await?;
        match comment {
            Some(comment) => self.catalogue.wish_comment(wish_id, &comment).await,
            None => self.catalogue.clear_wish_comment(wish_id).await,
        }?;
        Ok(WishWritten { wish_id })
    }

    /// `community.wish_fulfill` — says, as this node's member, that `item_id`
    /// answers the wish. Written into this member's own entry, so a creator
    /// fulfilling their own wish keeps what they wished for.
    pub(super) async fn wish_fulfill(&self, params: WishFulfill) -> Result<WishFulfilled, Error> {
        let WishFulfill { wish_id, item_id } = params;
        let entries = self.known_wish_entries(wish_id).await?;
        self.refuse_unknown_item(item_id).await?;
        let mine = entries.get(&self.node.id()).map_or_else(
            || WishFields {
                kind: None,
                title: None,
                authors: None,
                description: None,
                created_at: Some(micros_since_epoch(SystemTime::now())),
                status: WishStatus::Open,
            },
            |entry| entry.fields().clone(),
        );
        let entry = Wish::new(WishFields {
            status: WishStatus::Fulfilled { item_id },
            ..mine
        })?;
        self.catalogue.wish(wish_id, &entry).await?;
        Ok(WishFulfilled { wish_id, item_id })
    }

    /// Every member's entry for `wish_id` in this node's document, or a
    /// refusal if none of them says what is wished for.
    async fn known_wish_entries(&self, wish_id: WishId) -> Result<BTreeMap<MemberId, Wish>, Error> {
        let entries = self.catalogue.wishes(wish_id).await?;
        match ResolvedWish::resolve(&entries) {
            Some(_) => Ok(entries),
            None => Err(Error::failed(format!("no such wish: {wish_id}"))),
        }
    }

    /// This node's member's bookmark `id` on `item_id`, as the document holds
    /// it, or a refusal saying there is none.
    async fn own_bookmark(&self, item_id: ItemId, id: BookmarkId) -> Result<Bookmark, Error> {
        let me = self.node.id();
        self.catalogue
            .bookmarks(item_id)
            .await?
            .into_iter()
            .find(|read| read.member == me && read.id == id)
            .map(|read| read.bookmark)
            .ok_or_else(|| Error::failed(format!("you have no bookmark {id} on {item_id}")))
    }
}

/// `community.rate`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Rate {
    item_id: ItemId,
    /// Required: `null` clears. Serde would otherwise read a missing field
    /// as `null`, and a call that left it out would clear the rating.
    #[serde(deserialize_with = "Option::deserialize")]
    rating: Option<Rating>,
}

/// `community.review`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReviewParams {
    item_id: ItemId,
    /// Required: `null` clears, as [`Rate::rating`].
    #[serde(deserialize_with = "Option::deserialize")]
    review: Option<Review>,
}

/// `community.bookmark`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BookmarkParams {
    item_id: ItemId,
    /// One of this member's bookmarks to edit; a new one when left out.
    #[serde(default)]
    bookmark_id: Option<BookmarkId>,
    position: String,
    #[serde(default)]
    note: String,
}

/// `community.bookmark_delete`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BookmarkDelete {
    item_id: ItemId,
    bookmark_id: BookmarkId,
}

/// `community.bookmarks`' params: each one given narrows the list.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Bookmarks {
    #[serde(default)]
    q: Option<String>,
    #[serde(default)]
    member: Option<MemberId>,
    #[serde(default)]
    item_id: Option<ItemId>,
}

/// `community.wish_create`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WishCreate {
    #[serde(default)]
    kind: Option<ItemKind>,
    title: String,
    #[serde(default)]
    authors: Vec<String>,
    #[serde(default)]
    description: Option<String>,
}

/// `community.wish_list`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WishList {
    #[serde(default)]
    status: Option<WishState>,
}

/// `community.wish_comment`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WishCommentParams {
    wish_id: WishId,
    /// Required: `null` clears, as [`Rate::rating`].
    #[serde(deserialize_with = "Option::deserialize")]
    comment: Option<Comment>,
}

/// `community.wish_fulfill`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WishFulfill {
    wish_id: WishId,
    item_id: ItemId,
}
