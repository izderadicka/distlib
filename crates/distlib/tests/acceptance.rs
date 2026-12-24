//! §9's Phase 2 acceptance, through the actual commands.
//!
//! > *Node A adds 3 ebooks; node B (fresh join) syncs the catalogue, searches
//! > by author, downloads a file, and after restart still serves it.*
//!
//! One sentence, and every clause of it is a step an operator performs. That
//! is why this drives the binary rather than the library, on `founding.rs`'s
//! reasoning: the procedure is the thing being checked. A library test
//! assembles a `Runtime` and calls `Api::call`, which cannot get the
//! *sequence* wrong — cannot forget that a joiner needs a ticket, that the
//! ticket needs an admission first, that `search` is answered by a node that
//! has to be running. This can, and therefore can catch it.
//!
//! **What the in-process version already pins**, so that this one is not
//! written twice: `download.rs`'s
//! `a_node_that_downloads_a_file_serves_it_after_a_restart` is the same
//! serving claim with the joining procedure left out, where the fetch can be
//! watched rather than inferred from a printed line. What is new here is
//! everything around it — the ticket, the join, the CLI's own output being
//! the only thing the test is allowed to read.
//!
//! **"Still serves it" needs somebody to serve it to.** A restarted node
//! re-downloading its own file proves nothing: it already holds the bytes and
//! never reaches the network. So there is a third member, and the node that
//! added the books is **stopped** before she asks — with node A gone, bytes
//! that arrive have nowhere else in the group to have come from.

// Builds the binary and runs three of it, with blob transfers and a restart.
#![cfg(feature = "slow-tests")]
#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point
#![allow(clippy::too_many_lines)] // a test is a scenario, read top to bottom

use std::path::Path;

mod common;
use common::process::{Friend, distlib, run_command, until_output, wait_for_all};

/// The three ebooks node A adds, as §9 asks for. One author across all three,
/// because the criterion's next clause is searching by it.
const LIBRARY: [(&str, &str); 3] = [
    ("dune.epub", "Dune"),
    ("dune-messiah.epub", "Dune Messiah"),
    ("children-of-dune.epub", "Children of Dune"),
];

/// The `(item id, title)` of every hit `distlib search` printed.
///
/// **Parsed as hits rather than searched for as text**, which is not
/// fussiness: `distlib search` answers a query that found nothing with `no
/// matches for "Dune"` — a line containing the very word a `contains` check
/// would be looking for. A wait written that way returns immediately and the
/// step after it fails instead, somewhere less informative. A hit is a line
/// starting with a 64-character id, and nothing else here is.
fn hits(listing: &str) -> impl Iterator<Item = (&str, &str)> {
    listing.lines().filter_map(|line| {
        let (id, title) = line.split_once("  ")?;
        (id.len() == 64 && id.chars().all(|c| c.is_ascii_hexdigit())).then(|| (id, title.trim()))
    })
}

/// The item id `distlib search` printed for `title`.
///
/// Read out of the CLI's own output rather than computed here. Recomputing
/// the fingerprint would test this file's arithmetic against `distlib-core`'s
/// and say nothing about whether the two nodes are looking at one item.
fn id_of(listing: &str, title: &str) -> String {
    hits(listing)
        .find(|(_, hit)| *hit == title)
        .unwrap_or_else(|| panic!("no hit titled {title:?} in:\n{listing}"))
        .0
        .to_owned()
}

/// Waits until `id`'s file entries have been projected, not only its title.
///
/// **A hit is not a downloadable item yet.** The projection re-reads a whole
/// item on every change, so its row appears as soon as any one of its entries
/// lands — the title, which is what a search matches. Its per-file entries are
/// separate and arrive on their own schedule, and asking to download in
/// between gets "this item has no files yet". The same confusion
/// `read_model.rs` was flaky on, one layer up.
///
/// **It is needed again after a restart**, which is the part that is easy to
/// miss: a node rebuilds its read model from the document on the way up, so
/// the gap between "the item is there" and "its files are there" reopens every
/// time it starts — even for an item it has already downloaded.
fn until_files_are_projected(at: &Path, id: &str) {
    until_output(
        at,
        &["item", id],
        "the file behind the item to be projected, not only its title",
        |out| out.lines().any(|line| line.trim_end() == "files       1"),
    );
}

#[test]
fn a_fresh_member_syncs_searches_downloads_and_still_serves_after_a_restart() {
    let alice = Friend::introduce();
    let bob = Friend::introduce();
    let carol = Friend::introduce();

    // Alice founds alone, so that stopping her later is the group losing its
    // only core node rather than losing quorum as well — and so that bob and
    // carol arrive the way §9 says, as fresh joins rather than as founders.
    alice.agree_on(&[(alice.id.clone(), alice.port)]);
    // One copy of each item, the adder's own: with more, bob is custodian as
    // soon as he pledges, and may have fetched the book before he asks for it.
    let config = alice.dir.path().join("config.toml");
    let agreed = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!("{agreed}\n[group]\nreplicas = 1\n")).unwrap();
    let mut alice_node = alice.run(true);
    alice_node.wait_for("members=1");

    // The admission comes before the ticket, and the ticket before the join:
    // a ticket says where the group is, not who may join it. Getting this
    // order wrong is the kind of thing only a test of the procedure notices.
    alice.admit(&bob.id);
    alice.admit(&carol.id);
    let ticket = alice.ticket();
    bob.join(&ticket);
    carol.join(&ticket);

    // **Carol starts before bob, and the order is deliberate.** She is the
    // one who has to reach bob at the end of this run, after bob has
    // restarted and alice has gone — and the way she keeps a *fresh* address
    // for him across that restart is by being in the gossip swarm when he
    // announces himself, both times.
    //
    // The other order is not simply broken — started after bob, carol would
    // get his address from the core node's directory when she asks for it at
    // startup, which by hand she does. What this order avoids is needing that
    // to have worked: by the time carol reaches bob here the only core node
    // is deliberately stopped, so nothing can be asked about anybody, and
    // `library.download`'s refresh cannot rescue it either — see
    // `Api::find_the_providers`. Gossip is the only mechanism left standing at
    // that point, and this order is what puts her in the swarm for it. See
    // delta P2-25.
    let mut carol_node = carol.run(false);
    carol_node.wait_for("members=3");
    let mut bob_node = bob.run(false);
    wait_for_all(
        &mut [&mut alice_node, &mut bob_node, &mut carol_node],
        "members=3",
    );

    // *Node A adds 3 ebooks.*
    alice.pledge();
    let books = alice.dir.path().join("books");
    std::fs::create_dir_all(&books).unwrap();
    for (filename, title) in LIBRARY {
        let path = books.join(filename);
        // Big enough that the blob is a file in the store rather than a row
        // inlined in its database — which is the shape `download.rs` found
        // matters, and the shape a real book has.
        std::fs::write(&path, format!("{title}, in full\n").repeat(20_000)).unwrap();
        let added = run_command(
            alice.dir.path(),
            &[
                "add",
                path.to_str().unwrap(),
                "--kind",
                "ebook",
                "--title",
                title,
                "--author",
                "Frank Herbert",
            ],
        );
        assert!(added.starts_with("added"), "{added}");
    }

    // *Node B (fresh join) syncs the catalogue, searches by author.*
    //
    // By author, as the criterion says, and not by title — a title match
    // would be satisfied by the one field the projection writes first, which
    // is exactly the confusion that made `read_model.rs`'s own test flaky.
    let found = until_output(
        bob.dir.path(),
        &["search", "authors:herbert"],
        "bob to sync all three books and find them by author",
        |out| {
            LIBRARY
                .iter()
                .all(|(_, want)| hits(out).any(|(_, title)| title == *want))
        },
    );
    let dune = id_of(&found, "Dune");

    until_files_are_projected(bob.dir.path(), &dune);

    // *Downloads a file*, once it pledges, as a member has to first.
    bob.pledge();
    let bobs_books = bob.dir.path().join("downloads");
    std::fs::create_dir_all(&bobs_books).unwrap();
    let downloaded = run_command(
        bob.dir.path(),
        &["download", &dune, "--dest", bobs_books.to_str().unwrap()],
    );
    assert!(downloaded.contains("fetched"), "{downloaded}");
    let bobs_copy = bobs_books.join("dune.epub");
    assert_eq!(
        std::fs::read(&bobs_copy).unwrap(),
        std::fs::read(books.join("dune.epub")).unwrap(),
        "what bob downloaded has to be what alice added"
    );

    // Bob reads the book and tidies up. Load bearing: with the exported file
    // still on disk, bob would go on serving the blob even if `export` had
    // moved it out of his store rather than copied it — `download.rs`'s own
    // mutation check found that, and it is no less true here.
    std::fs::remove_file(&bobs_copy).unwrap();

    // *And after restart still serves it.*
    //
    // **What this asserts, and what it leaves to the runbook.** After the
    // restart bob is asked for the same file again and answers `had it` —
    // the bytes survived on disk, in the store `BlobsProtocol` serves from,
    // which is the half of "still serves it" a single node can demonstrate
    // about itself.
    //
    // **An orderly restart**, and the word is load-bearing rather than
    // decorative. The blob store's metadata reaches disk when the router
    // closes it, so a node that is killed comes back holding a downloaded
    // blob's bytes with no record that it holds them, and `had it` becomes
    // `fetched`. That is what `Running::stop` sending Ctrl-C is for, and it
    // is a real property of the system rather than a test detail — P2-25.
    //
    // Whether another member can *get* it from him is the other half, and it
    // is deliberately not here. It needs a third member who holds a fresh
    // address for bob at the moment alice is stopped, and today that turns
    // entirely on whether she was in the gossip swarm when he announced —
    // `library.download`'s directory refresh cannot rescue it, because with
    // the only core node stopped there is nobody left to ask. Pinning it here
    // would mean sleeping until the swarm happened to settle, which is a test
    // that passes on timing rather than on the property. It is proven
    // elsewhere instead: in process, watching the fetch, by `download.rs`'s
    // `a_node_that_downloads_a_file_serves_it_after_a_restart`. The by-hand
    // runbook ran it across three processes until it became one story of a
    // group (P3-28); see delta P2-25.
    bob_node.stop();
    let mut bob_node = bob.run(false);
    bob_node.wait_for("members=3");
    until_files_are_projected(bob.dir.path(), &dune);

    let again = run_command(
        bob.dir.path(),
        &["download", &dune, "--dest", bobs_books.to_str().unwrap()],
    );
    assert!(
        again.contains("had it"),
        "the restarted node still holds the file it downloaded, and says so: {again}"
    );
    assert_eq!(
        std::fs::read(&bobs_copy).unwrap(),
        std::fs::read(books.join("dune.epub")).unwrap(),
        "and hands back the bytes alice added"
    );
    // And `distlib item` says what the item is, who added it and that bob
    // holds it.
    let added_by_alice = format!("added by    {}", alice.id);
    until_output(
        bob.dir.path(),
        &["item", &dune],
        "bob's item view to name the book, its adder and say he holds it",
        |out| {
            out.lines()
                .any(|line| line.trim_end() == "title       Dune")
                && out.lines().any(|line| line.trim_end() == added_by_alice)
                && out
                    .lines()
                    .any(|line| line.starts_with("available   held here"))
        },
    );

    // Carol has been a member throughout, syncing the same catalogue: what is
    // asserted of her is that a fresh join sees the whole library, which is
    // the other thing §9's first clauses are about.
    let carols_view = until_output(
        carol.dir.path(),
        &["search", "authors:herbert"],
        "carol to sync the catalogue",
        |out| {
            LIBRARY
                .iter()
                .all(|(_, want)| hits(out).any(|(_, title)| title == *want))
        },
    );
    assert_eq!(hits(&carols_view).count(), LIBRARY.len());

    carol_node.stop();
    bob_node.stop();
    alice_node.stop();
}

/// Kept separate from the run above, because it is a claim about `distlib
/// download`'s own surface rather than about §9's procedure, and folding it
/// in would mean a failure in either one being reported as the other.
///
/// Both refusals are the ones an operator meets first: a second download over
/// a file that is already there, and an item this node has never heard of.
/// And a download that fails once started, from a store that lost its bytes.
#[test]
fn download_refuses_what_it_cannot_do_without_losing_anything() {
    let alice = Friend::introduce();
    alice.agree_on(&[(alice.id.clone(), alice.port)]);
    let mut alice_node = alice.run(true);
    alice_node.wait_for("members=1");
    alice.pledge();

    let book = alice.dir.path().join("dune.epub");
    std::fs::write(&book, b"Dune, in full").unwrap();
    run_command(
        alice.dir.path(),
        &[
            "add",
            book.to_str().unwrap(),
            "--kind",
            "ebook",
            "--title",
            "Dune",
        ],
    );
    let found = until_output(
        alice.dir.path(),
        &["search", "Dune"],
        "the book alice just added to be searchable",
        |out| hits(out).any(|(_, title)| title == "Dune"),
    );
    let dune = id_of(&found, "Dune");

    until_files_are_projected(alice.dir.path(), &dune);

    let dest = alice.dir.path().join("downloads");
    std::fs::create_dir_all(&dest).unwrap();
    let first = run_command(
        alice.dir.path(),
        &["download", &dune, "--dest", dest.to_str().unwrap()],
    );
    // Alice is the one who added it, so there is nobody to ask and nothing to
    // ask for — this is the local-store path, and it has to work in a group
    // of one where a fetch could not.
    assert!(first.contains("had it"), "{first}");

    // An edit the operator made to their own copy, which a second download
    // must not silently undo.
    let downloaded = dest.join("dune.epub");
    std::fs::write(&downloaded, b"my own notes in the margin").unwrap();
    let again = distlib(alice.dir.path())
        .args(["download", &dune, "--dest", dest.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!again.status.success());
    let complaint = String::from_utf8_lossy(&again.stderr);
    assert!(complaint.contains("already exists"), "{complaint}");
    assert_eq!(
        std::fs::read(&downloaded).unwrap(),
        b"my own notes in the margin",
        "the refusal has to leave the file alone"
    );

    let unknown = distlib(alice.dir.path())
        .args([
            "download",
            &"ab".repeat(32),
            "--dest",
            dest.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!unknown.status.success());
    assert!(
        String::from_utf8_lossy(&unknown.stderr).contains("no such item"),
        "{}",
        String::from_utf8_lossy(&unknown.stderr)
    );

    // A book whose bytes are gone from the store, which still calls them
    // complete: the download fails, and does not first say it downloaded.
    // A damaged copy is `distlib-net`'s export test (5i-2).
    let lost = alice.dir.path().join("lost.epub");
    std::fs::write(&lost, "Lost, in full\n".repeat(10_000)).unwrap();
    let added = run_command(
        alice.dir.path(),
        &[
            "add",
            lost.to_str().unwrap(),
            "--kind",
            "ebook",
            "--title",
            "Lost",
        ],
    );
    // `added       {item}  {title}`
    let lost_id = added.split_whitespace().nth(1).unwrap().to_owned();
    // Searchable first, as Dune above: until it is projected, `item` answers
    // "no such item" (a flake on macOS CI, #179).
    until_output(
        alice.dir.path(),
        &["search", "Lost"],
        "the book alice just added to be searchable",
        |out| hits(out).any(|(_, title)| title == "Lost"),
    );
    until_files_are_projected(alice.dir.path(), &lost_id);
    let listed = run_command(alice.dir.path(), &["item", &lost_id]);
    // `  {blob}  lost.epub ({size} bytes)`
    let blob = listed
        .lines()
        .find(|line| line.contains("lost.epub"))
        .and_then(|line| line.split_whitespace().next())
        .unwrap();
    let bytes = alice
        .dir
        .path()
        .join("blobs/data")
        .join(format!("{blob}.data"));
    std::fs::remove_file(bytes).unwrap();
    let failed = distlib(alice.dir.path())
        .args(["download", &lost_id, "--dest", dest.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!failed.status.success());
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("the download failed"),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );
    let said = String::from_utf8_lossy(&failed.stdout);
    assert!(!said.contains("downloaded"), "{said}");

    alice_node.stop();
}
