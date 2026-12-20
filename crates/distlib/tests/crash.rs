//! What a node answered for survives it being killed right after (#310's
//! findings 2 and 7). Through the binary, because only a killed process
//! shows what was written to disk before the answer. One write per kill: a
//! second write's commit would carry the first's to disk with it.

// Builds the binary and runs it, so it costs seconds. Skipped by
// `--no-default-features`; see the `slow-tests` feature in Cargo.toml.
#![cfg(feature = "slow-tests")]
#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

use std::path::{Path, PathBuf};

mod common;

use common::process::{Friend, Running, run_command, until_output};

/// A group of one, founded, running and pledged.
fn a_founder() -> (Friend, Running) {
    let founder = Friend::introduce();
    founder.agree_on(&[(founder.id.clone(), founder.port)]);
    let mut node = founder.run(true);
    node.wait_for("members=1");
    founder.pledge();
    (founder, node)
}

/// A book written to `dir`, big enough to be a file in the blob store rather
/// than a row in its database, as a real book is.
fn a_book(dir: &Path) -> (PathBuf, String) {
    let book = dir.join("book.epub");
    let contents = "a book killed right after it was added\n".repeat(20_000);
    std::fs::write(&book, &contents).unwrap();
    (book, contents)
}

/// Adds `book` on the node in `dir`, and answers with what the CLI printed.
fn add(dir: &Path, book: &Path) -> String {
    run_command(
        dir,
        &[
            "add",
            book.to_str().unwrap(),
            "--kind",
            "ebook",
            "--title",
            "Killed After",
        ],
    )
}

#[test]
fn an_add_answered_survives_a_kill_right_after() {
    let (founder, node) = a_founder();
    let (book, contents) = a_book(founder.dir.path());
    let added = add(founder.dir.path(), &book);
    let item_id = added
        .split_whitespace()
        .nth(1)
        .unwrap_or_else(|| panic!("no item id in {added:?}"))
        .to_owned();
    node.crash();

    let mut node = founder.run(false);
    node.wait_for("members=1");
    until_output(
        founder.dir.path(),
        &["item", &item_id],
        "the added item to be there after the kill",
        |out| out.contains("Killed After"),
    );
    let downloads = founder.dir.path().join("downloads");
    std::fs::create_dir_all(&downloads).unwrap();
    run_command(
        founder.dir.path(),
        &["download", &item_id, "--dest", downloads.to_str().unwrap()],
    );
    assert_eq!(
        std::fs::read_to_string(downloads.join("book.epub")).unwrap(),
        contents
    );
}

#[test]
fn a_wish_answered_survives_a_kill_right_after() {
    let (founder, node) = a_founder();
    run_command(founder.dir.path(), &["wish", "create", "Wished Before"]);
    node.crash();

    let mut node = founder.run(false);
    node.wait_for("members=1");
    until_output(
        founder.dir.path(),
        &["wish", "list"],
        "the wish to be there after the kill",
        |out| out.contains("Wished Before"),
    );
}

/// An add of an item the catalogue has already writes nothing to it, and
/// keeps the files as this node's own all the same.
#[test]
fn an_add_of_an_item_already_there_keeps_its_files_across_a_kill_right_after() {
    let (founder, _founder_node) = a_founder();
    let (book, contents) = a_book(founder.dir.path());
    add(founder.dir.path(), &book);
    let member = Friend::introduce();
    founder.admit(&member.id);
    member.join(&founder.ticket());
    let mut node = member.run(false);
    node.wait_for("members=2");
    member.pledge();
    until_output(
        member.dir.path(),
        &["search", "Killed"],
        "the founder's book to reach the member",
        |out| out.contains("Killed After"),
    );

    let added = add(member.dir.path(), &book);
    assert!(added.starts_with("exists"), "{added}");
    node.crash();

    let mut node = member.run(false);
    node.wait_for("members=2");
    let own = format!("storage     {} own", contents.len());
    until_output(
        member.dir.path(),
        &["status"],
        "the member to keep the book as its own after the kill",
        |out| out.contains(&own),
    );
}
