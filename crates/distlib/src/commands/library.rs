//! The library's commands: finding items, adding and downloading them.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use anyhow::{Context as _, Result, bail};
use distlib_api::{
    answers::{
        Added, DownloadStarted, ItemAvailability, ItemHit, ItemPage, ItemRecord, MemberReview,
        Ratings, Reindexed,
    },
    tasks::{Downloaded, Outcome, Source},
};
use distlib_core::{FileRecord, ItemId, ItemKind, MemberId, Series};
use serde_json::{Value, json};

use super::{
    Paths, advice, api, ask, group::print_under_pledged, load_config, names::MemberNames,
    or_untitled, print_list,
};
use crate::cli::Kind;

/// `distlib admin reindex`: fails, after naming them, when any item did not
/// project (6g-3).
pub async fn reindex(paths: &Paths) -> Result<()> {
    let answer: Reindexed = ask(paths, "admin.reindex", Value::Null).await?;
    let not_projected = answer.not_projected;
    if not_projected.is_empty() {
        println!("reindexed   the read model and search index match the document");
        return Ok(());
    }
    for item in &not_projected {
        println!("not projected  {item}");
    }
    bail!(
        "{} item(s) did not project into the read model; the node's log says why",
        not_projected.len()
    )
}

/// `distlib search`
pub async fn search(paths: &Paths, query: &str, limit: usize) -> Result<()> {
    let answer: ItemPage = ask(
        paths,
        "library.search",
        json!({ "query": query, "limit": limit }),
    )
    .await?;
    if answer.results.is_empty() {
        println!("no matches for {query:?}");
        return Ok(());
    }

    for ItemHit {
        summary,
        held,
        providers,
    } in &answer.results
    {
        println!(
            "{}  {}",
            summary.item_id,
            or_untitled(summary.title.as_deref())
        );
        println!("  {}", availability(*held, *providers));
        print_list("  ", summary.authors.as_deref());
    }
    Ok(())
}

/// `distlib item`
pub async fn item(paths: &Paths, item_id: ItemId) -> Result<()> {
    let answer: ItemRecord = ask(paths, "library.item", json!({ "item_id": item_id })).await?;
    let names = MemberNames::of(ask(paths, "group.members", Value::Null).await?);
    print_item_description(&answer, &names);
    print_ratings_reviews_and_bookmarks(&answer, &names);
    print_item_availability(&answer.availability, &names);
    print_item_files(&answer.files);
    Ok(())
}

/// The item's own fields: what it is, who made it, and what it is about.
fn print_item_description(item: &ItemRecord, names: &MemberNames) {
    let summary = &item.summary;
    println!("id          {}", summary.item_id);
    match summary.kind {
        Some(kind) => println!("kind        {kind}"),
        None => println!("kind        ?"),
    }
    println!("title       {}", or_untitled(summary.title.as_deref()));
    print_list("authors     ", summary.authors.as_deref());
    if let Some(Series { name, index }) = &summary.series {
        println!(
            "series      {name} #{}",
            index.map_or_else(|| "?".to_owned(), |index| index.to_string())
        );
    }
    print_list("genres      ", summary.genres.as_deref());
    if let Some(year) = summary.year {
        println!("year        {year}");
    }
    if let Some(lang) = &item.lang {
        println!("language    {lang}");
    }
    if let Some(description) = &item.description {
        println!("description {description}");
    }
    println!("added by    {}", names.named(&item.added_by));
    if let Some(line) = custodians_line(item.custodians.as_deref(), names) {
        println!("{line}");
    }
}

/// Who keeps the item for the group, once anybody does.
fn custodians_line(custodians: Option<&[MemberId]>, names: &MemberNames) -> Option<String> {
    custodians
        .filter(|custodians| !custodians.is_empty())
        .map(|custodians| format!("custodians  {}", names.join(custodians)))
}

/// What members have said about the item.
fn print_ratings_reviews_and_bookmarks(item: &ItemRecord, names: &MemberNames) {
    let Ratings {
        average,
        count,
        mine,
    } = item.ratings;
    match average {
        Some(average) => println!(
            "rating      {average:.1} from {count}{}",
            mine.map_or_else(String::new, |mine| format!(" (yours {})", mine.get()))
        ),
        None => println!("rating      none yet"),
    }
    println!("reviews     {}", item.reviews.len());
    for MemberReview { member, review } in &item.reviews {
        println!("  {}  {}", names.named(member), review.as_str());
    }
    println!("bookmarks   {}", item.bookmarks.len());
    for bookmark in &item.bookmarks {
        println!(
            "  {}  at {}  {}  ({})",
            names.named(&bookmark.member),
            bookmark.position,
            bookmark.note,
            bookmark.bookmark_id
        );
    }
}

/// Who holds the item's content, online or not known to be.
fn print_item_availability(found: &ItemAvailability, names: &MemberNames) {
    println!("available   {}", availability(found.held, found.providers));
    for (label, members) in [("online", &found.holders), ("unknown", &found.unknown)] {
        for member in members {
            println!("  {label:<9} {}", names.named(member));
        }
    }
}

fn print_item_files(files: &BTreeMap<String, FileRecord>) {
    println!("files       {}", files.len());
    for (filename, file) in files {
        println!("  {}  {filename} ({} bytes)", file.blob, file.size);
    }
}

/// `distlib add`'s arguments, gathered rather than passed one by one — nine
/// fields is well past the point where positional parameters stop reading as
/// one thing.
pub struct AddArgs {
    pub files: Vec<PathBuf>,
    pub kind: Kind,
    pub title: Option<String>,
    pub authors: Vec<String>,
    pub genres: Vec<String>,
    pub series: Option<String>,
    pub series_index: Option<f32>,
    pub year: Option<i32>,
    pub lang: Option<String>,
    pub description: Option<String>,
}

/// `distlib add`
pub async fn add(paths: &Paths, args: AddArgs) -> Result<()> {
    if args.files.is_empty() {
        bail!("give at least one file to add");
    }
    if args.series_index.is_some() && args.series.is_none() {
        bail!("--series-index needs --series to say which series it is an index into");
    }

    // Canonicalised here, not on the node: the API is loopback (§7.1,
    // P1-25), so "this machine" is the same machine either way, but the
    // caller's own working directory is not the node's, and a relative path
    // sent as given would be read relative to whichever one the node
    // happened to start in.
    let files: Vec<PathBuf> = args
        .files
        .iter()
        .map(|path| {
            std::fs::canonicalize(path)
                .with_context(|| format!("could not find {}", path.display()))
        })
        .collect::<Result<_>>()?;

    let series = args
        .series
        .map(|name| json!({ "name": name, "index": args.series_index }));

    let answer: Added = ask(
        paths,
        "library.add",
        json!({
            "kind": ItemKind::from(args.kind),
            "files": files,
            "title": args.title,
            "authors": args.authors,
            "genres": args.genres,
            "series": series,
            "year": args.year,
            "lang": args.lang,
            "description": args.description,
        }),
    )
    .await?;

    println!(
        "{}{}  {}",
        if answer.created {
            "added       "
        } else {
            "exists      "
        },
        answer.item_id,
        or_untitled(answer.title.as_deref())
    );
    print_under_pledged(answer.under_pledged);
    Ok(())
}

/// `distlib download`
pub async fn download(
    paths: &Paths,
    item_id: ItemId,
    dest: &Path,
    file: Option<String>,
) -> Result<()> {
    // Canonicalised for the same reason `add` canonicalises its files: the
    // API is loopback, so this is the node's machine too, but it is not the
    // node's working directory — and `--dest .` sent as given would land
    // wherever the node happens to have been started from.
    let dest = std::fs::canonicalize(dest)
        .with_context(|| format!("could not find {}", dest.display()))?;

    let config = load_config(&paths.config_file)?;
    let client = api(paths, &config)?;
    // Watching before asking: the node subscribes this watcher before it
    // answers, so the download's ending cannot happen in a window before
    // anybody was listening for it.
    let events = client.watch().await.map_err(advice)?;
    let started: DownloadStarted = client
        .ask(
            "library.download",
            json!({ "item_id": item_id, "dest": dest, "file": file }),
        )
        .await
        .map_err(advice)?;
    let state = client
        .until_ended(events, started.task_id)
        .await
        .map_err(advice)?;

    let files = written(state.outcome)?;
    println!(
        "downloaded  {item_id}  {}",
        or_untitled(state.title.as_deref())
    );
    for file in files {
        println!(
            "  {}  {}",
            // A file that was already here is said so rather than passed off
            // as a transfer: an operator who expected the group to be asked
            // should be able to tell that it was not.
            match file.from {
                Source::Network => "fetched ",
                Source::Store => "had it  ",
                Source::Destination => "in place",
            },
            file.path.display()
        );
    }
    Ok(())
}

/// The files an ended download wrote — or its error, which is what makes
/// `distlib download` exit non-zero.
fn written(outcome: Outcome) -> Result<Vec<Downloaded>> {
    match outcome {
        Outcome::Finished { files } => Ok(files),
        Outcome::Failed { error } => bail!("the download failed: {error}"),
        Outcome::Running => bail!("the download has not ended"),
    }
}

/// Who has an item, in a phrase: "held here, 2 online", "none online",
/// "online holders unknown".
fn availability(held: bool, providers: Option<usize>) -> String {
    let online = match providers {
        Some(0) => "none online".to_owned(),
        Some(count) => format!("{count} online"),
        None => "online holders unknown".to_owned(),
    };
    if held {
        format!("held here, {online}")
    } else {
        online
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::names::tests::{an_id, names_of};

    #[test]
    fn custodians_are_a_line_only_once_there_are_any() {
        let dave = an_id(4);
        let names = names_of(&[(dave, "dave")]);
        assert_eq!(
            custodians_line(Some(&[dave]), &names),
            Some(format!("custodians  dave ({dave})"))
        );
        assert_eq!(custodians_line(Some(&[]), &names), None);
        assert_eq!(custodians_line(None, &names), None);
    }

    #[test]
    fn availability_is_one_phrase() {
        for (held, providers, phrase) in [
            (true, Some(2), "held here, 2 online"),
            (false, Some(1), "1 online"),
            (false, Some(0), "none online"),
            (true, None, "held here, online holders unknown"),
        ] {
            assert_eq!(availability(held, providers), phrase);
        }
    }

    #[test]
    fn a_download_that_failed_in_the_background_is_a_failed_command() {
        // The refusals `acceptance.rs` checks are all answered before the
        // task exists; this is the one path they never reach.
        let error = written(Outcome::Failed {
            error: "nobody had it".to_owned(),
        })
        .expect_err("a failed download is a failed command");
        assert!(error.to_string().contains("nobody had it"), "{error}");
        assert!(matches!(
            written(Outcome::Finished { files: Vec::new() }),
            Ok(files) if files.is_empty()
        ));
    }
}
