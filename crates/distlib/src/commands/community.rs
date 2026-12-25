//! What members say to each other: ratings, reviews, bookmarks and wishes.

use anyhow::Result;
use distlib_api::answers::{
    BookmarkWritten, FoundBookmarks, Fulfilment, ItemBookmark, ItemWritten, MemberComment,
    WishFulfilled, WishRecord, WishState, WishWritten, Wishes,
};
use distlib_core::{
    BookmarkId, ItemId, ItemKind, MemberId, WishId,
    identity::{load_secret_key, member_id},
};
use serde_json::json;

use super::{Paths, ask, names::named, or_untitled, print_list};
use crate::cli::Kind;

/// `distlib rate`. `None` clears this member's rating.
pub async fn rate(paths: &Paths, item_id: ItemId, rating: Option<u8>) -> Result<()> {
    ask::<ItemWritten>(
        paths,
        "community.rate",
        json!({ "item_id": item_id, "rating": rating }),
    )
    .await?;
    match rating {
        Some(rating) => println!("rated {item_id} {rating}"),
        None => println!("cleared your rating of {item_id}"),
    }
    Ok(())
}

/// `distlib review`. `None` clears this member's review.
pub async fn review(paths: &Paths, item_id: ItemId, text: Option<String>) -> Result<()> {
    ask::<ItemWritten>(
        paths,
        "community.review",
        json!({ "item_id": item_id, "review": &text }),
    )
    .await?;
    match text {
        Some(_) => println!("reviewed {item_id}"),
        None => println!("cleared your review of {item_id}"),
    }
    Ok(())
}

/// `distlib bookmark`: leaves a bookmark on `item_id`, or edits `edit`, one of
/// this member's.
pub async fn bookmark(
    paths: &Paths,
    item_id: ItemId,
    edit: Option<BookmarkId>,
    position: String,
    note: String,
) -> Result<()> {
    let answer: BookmarkWritten = ask(
        paths,
        "community.bookmark",
        json!({ "item_id": item_id, "bookmark_id": edit, "position": position, "note": note }),
    )
    .await?;
    let bookmark_id = answer.bookmark_id;
    match edit {
        Some(_) => println!("edited bookmark {bookmark_id} on {item_id}"),
        None => println!("bookmarked {item_id} as {bookmark_id}"),
    }
    Ok(())
}

/// `distlib bookmark --delete`
pub async fn delete_bookmark(
    paths: &Paths,
    item_id: ItemId,
    bookmark_id: BookmarkId,
) -> Result<()> {
    ask::<BookmarkWritten>(
        paths,
        "community.bookmark_delete",
        json!({ "item_id": item_id, "bookmark_id": bookmark_id }),
    )
    .await?;
    println!("deleted bookmark {bookmark_id} on {item_id}");
    Ok(())
}

/// `distlib bookmarks`. `mine` is `member` set to this node's own.
pub async fn bookmarks(
    paths: &Paths,
    query: Option<String>,
    mine: bool,
    member: Option<MemberId>,
    item: Option<ItemId>,
) -> Result<()> {
    let member = if mine {
        Some(member_id(&load_secret_key(&paths.secret_key_file())?))
    } else {
        member
    };
    let answer: FoundBookmarks = ask(
        paths,
        "community.bookmarks",
        json!({ "q": query, "member": member, "item_id": item }),
    )
    .await?;
    if answer.bookmarks.is_empty() {
        println!("no bookmarks");
    }
    for ItemBookmark {
        bookmark,
        item_id,
        title,
        member_name,
    } in &answer.bookmarks
    {
        println!("{item_id}  {}", or_untitled(title.as_deref()));
        println!(
            "  at {}  by {}  ({})",
            bookmark.position,
            named(
                &bookmark.member.to_string(),
                member_name.as_deref().unwrap_or_default()
            ),
            bookmark.bookmark_id
        );
        if !bookmark.note.is_empty() {
            println!("  {}", bookmark.note);
        }
    }
    Ok(())
}

/// `distlib wish create`
pub async fn wish_create(
    paths: &Paths,
    title: String,
    kind: Option<Kind>,
    authors: Vec<String>,
    description: Option<String>,
) -> Result<()> {
    let answer: WishWritten = ask(
        paths,
        "community.wish_create",
        json!({
            "title": title,
            "kind": kind.map(ItemKind::from),
            "authors": authors,
            "description": description,
        }),
    )
    .await?;
    println!("wished      {}  {title}", answer.wish_id);
    Ok(())
}

/// `distlib wish list`
pub async fn wish_list(paths: &Paths, open: bool, fulfilled: bool) -> Result<()> {
    let status = match (open, fulfilled) {
        (true, _) => Some(WishState::Open),
        (_, true) => Some(WishState::Fulfilled),
        _ => None,
    };
    let answer: Wishes = ask(paths, "community.wish_list", json!({ "status": status })).await?;
    if answer.wishes.is_empty() {
        println!("no wishes");
    }
    for wish in &answer.wishes {
        print_wish(wish);
    }
    Ok(())
}

fn print_wish(wish: &WishRecord) {
    println!(
        "{}  {}  [{}]",
        wish.wish_id,
        wish.title.as_deref().unwrap_or("?"),
        match wish.status {
            WishState::Open => "open",
            WishState::Fulfilled => "fulfilled",
        }
    );
    println!("  by {}", wish.creator);
    print_list("  ", wish.authors.as_deref());
    if let Some(description) = &wish.description {
        println!("  {description}");
    }
    for Fulfilment {
        member, item_id, ..
    } in &wish.fulfilled_by
    {
        println!("  fulfilled by {member} with {item_id}");
    }
    for MemberComment { member, comment } in &wish.comments {
        println!("  {member}: {}", comment.as_str());
    }
}

/// `distlib wish comment`. `None` clears this member's comment.
pub async fn wish_comment(paths: &Paths, wish_id: WishId, text: Option<String>) -> Result<()> {
    ask::<WishWritten>(
        paths,
        "community.wish_comment",
        json!({ "wish_id": wish_id, "comment": &text }),
    )
    .await?;
    match text {
        Some(_) => println!("commented on {wish_id}"),
        None => println!("cleared your comment on {wish_id}"),
    }
    Ok(())
}

/// `distlib wish fulfill`
pub async fn wish_fulfill(paths: &Paths, wish_id: WishId, item_id: ItemId) -> Result<()> {
    ask::<WishFulfilled>(
        paths,
        "community.wish_fulfill",
        json!({ "wish_id": wish_id, "item_id": item_id }),
    )
    .await?;
    println!("fulfilled   {wish_id} with {item_id}");
    Ok(())
}
