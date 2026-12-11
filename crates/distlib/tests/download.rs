//! `library.download` (2b-3): getting an item's files from whoever has them,
//! and becoming somebody who has them.
//!
//! `distlib-net/tests/blobs.rs` already pins the transfer itself on two bare
//! endpoints, and `tests/library.rs` pins the write that put the bytes in a
//! store in the first place. What is new here is the method between them —
//! reading an item out of the read model, deciding who to ask and whether to
//! ask anybody at all, and writing the result somewhere an operator can open
//! it.
//!
//! **What this file is not.** §9's acceptance for the whole phase ends "node
//! B (fresh join) ... downloads a file, and after restart still serves it",
//! driven through the actual commands the way
//! [`founding.rs`](founding.rs) drives founding. That run is 2b-3b. The
//! second half of it — a node that downloaded a file still serving that file
//! after a restart, to a member with nowhere else to get it — is the claim
//! `library.download` itself has to carry, so it is here, in process, where
//! the fetch can be watched rather than inferred from a printed line.

// Three whole runtimes with docs engines, on-disk blob stores, a founding
// election and a restart: seconds, not milliseconds.
#![cfg(feature = "slow-tests")]
#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point
#![allow(clippy::too_many_lines)] // a test is a scenario, read top to bottom

use std::{collections::BTreeMap, path::Path, time::Duration};

use distlib::Runtime;
use distlib_api::Api;
use distlib_consensus::MembershipEvent;
use distlib_core::{
    ContentHash, DataDir, Event, FileRecord, Item, ItemId, ItemKind, MemberId, Progress, TaskId,
};
use iroh::SecretKey;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::broadcast;

mod common;
use common::{
    PLEDGE, api, bound, config, following, found, group_settings, init_logging, pledge, profile,
    until, until_projected, until_released,
};

/// Long enough for in-process nodes to elect, replicate, reconcile and
/// project.
const SOON: Duration = Duration::from_secs(60);

/// What alice's store and the others' holdings say when her use of `item`
/// never shows. Each read is given a few seconds, so a store that has stopped
/// answering says so rather than hanging the test.
async fn why_alice_has_no_use(
    alice: &Runtime,
    others: [(&str, &Runtime); 2],
    item: ItemId,
) -> String {
    let within = Duration::from_secs(5);
    let last_used = tokio::time::timeout(within, alice.store().last_used()).await;
    let files = tokio::time::timeout(within, alice.store().item(item))
        .await
        .map(|stored| stored.map(|stored| stored.map(|stored| stored.item.files.len())));
    let holders: Vec<String> = others
        .iter()
        .map(|(name, runtime)| {
            format!(
                "{name} holds it: {}",
                runtime.catalogue().holdings().holds(item)
            )
        })
        .collect();
    format!(
        "alice's last_used: {last_used:?}; files of the item in alice's read model: {files:?}; {}",
        holders.join("; ")
    )
}

/// Downloads as a caller of the API does since 3a-5: starts the task, then
/// asks after it until it ends. Answers with the finished task — whose
/// `files` say what was fetched — or with why it was refused or failed.
async fn download(api: &Api, params: Value) -> Result<Value, String> {
    let started = api
        .call("library.download", Some(params))
        .await
        .map_err(|error| error.to_string())?;
    let task = json!({ "task_id": started["task_id"] });
    let state = until(
        "a download ends, one way or the other",
        || async {
            let state = api.call("library.task", Some(task.clone())).await;
            state.map_err(|error| error.to_string())
        },
        |state| {
            state
                .as_ref()
                .map_or(true, |state| state["state"] != "running")
        },
    )
    .await?;
    if state["state"] == "finished" {
        Ok(state)
    } else {
        Err(state["error"].to_string())
    }
}

/// Everything `watching` hears about the download `task` describes: up to
/// and including its ending, and then a little longer, so that a second
/// ending would be caught too.
///
/// Fails the test if an ending is not the last thing heard, or is heard
/// twice — whatever else it goes on to assert.
async fn told_about(watching: &mut broadcast::Receiver<Event>, task: &Value) -> Vec<Event> {
    let task_id: TaskId = serde_json::from_value(task["task_id"].clone()).unwrap();
    let about_it = |event: &Event| match event {
        Event::DownloadProgress { task_id: id, .. }
        | Event::DownloadFinished { task_id: id, .. }
        | Event::DownloadFailed { task_id: id, .. } => *id == task_id,
        _ => false,
    };
    let ending = |event: &Event| {
        matches!(
            event,
            Event::DownloadFinished { .. } | Event::DownloadFailed { .. }
        )
    };
    let mut heard = Vec::new();
    tokio::time::timeout(SOON, async {
        while !heard.last().is_some_and(ending) {
            let event = watching.recv().await.unwrap();
            if about_it(&event) {
                heard.push(event);
            }
        }
    })
    .await
    .expect("the download's ending is published");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let after: Vec<Event> = std::iter::from_fn(|| watching.try_recv().ok())
        .filter(about_it)
        .collect();
    assert!(
        after.is_empty(),
        "nothing more is said of a download that has ended: {after:?}"
    );
    heard
}

/// Writes a file and adds it as an ebook, answering with the item's id.
async fn add_an_ebook(api: &Api, path: &Path, bytes: &[u8], title: &str) -> ItemId {
    std::fs::write(path, bytes).unwrap();
    let answer = api
        .call(
            "library.add",
            Some(json!({
                "kind": "ebook",
                "files": [path],
                "title": title,
                "authors": ["Frank Herbert"],
            })),
        )
        .await
        .unwrap();
    serde_json::from_value(answer["item_id"].clone()).unwrap()
}

/// Waits until `runtime` holds `item` in full (4b-2): the projection works it
/// out on its own schedule, after the write or the replay that prompts it.
async fn until_held(runtime: &Runtime, item: ItemId, who: &str) {
    until(
        &format!("{who} comes to hold the item"),
        || async { runtime.catalogue().holdings().holds(item) },
        |held| *held,
    )
    .await;
}

/// A directory to download into, made fresh so an assertion about what is in
/// it afterwards is about this download.
fn dest(dir: &Path, who: &str) -> std::path::PathBuf {
    let dest = dir.join(format!("{who}-downloads"));
    std::fs::create_dir_all(&dest).unwrap();
    dest
}

/// The one thing 2b-3 adds that nothing before it could have: a node that
/// downloaded a file is a node the *group* can download that file from, and
/// stays one across a restart.
///
/// The shape is §9's acceptance with the joining procedure left to 2b-3b:
/// alice adds a book, bob downloads it, bob is restarted, **alice is shut
/// down**, and only then does carol ask for it. With the only other holder
/// gone, a download that succeeds is bytes that came out of bob's own store —
/// which is the claim, and it is structural rather than observed, since there
/// is nowhere else in the group for them to have come from.
///
/// **Bob is restarted before alice leaves, not after.** A node binds an
/// ephemeral port, so the restarted bob is at an address nobody has heard of;
/// carol learns it the way `catalogue.rs` pins followers learning about each
/// other, which is a swarm that still has to be reachable. Waiting for carol
/// to hold the new address before shutting alice down is what makes the
/// download the thing under test rather than the address lookup.
///
/// **Bob deletes his copy of the file before the restart**, which is load
/// bearing rather than tidiness — see the comment where he does it.
///
/// **Mutation check:** exporting rather than copying — `ExportMode::TryReference`
/// in `distlib_net::Blobs::export` — turns this red at carol's download,
/// because the bytes bob exported were moved out of his store rather than
/// copied from it, and the file they moved to is gone. The same mutation
/// `distlib-net`'s own export test uses, here at the range it matters at —
/// and it passes without the deletion above, which is how that line was found
/// to be necessary.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_downloads_a_file_serves_it_after_a_restart() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let alice_key = SecretKey::generate();
    let alice_id = MemberId::from(alice_key.public());
    let bob_key = SecretKey::generate();
    let bob_id = MemberId::from(bob_key.public());
    let carol_key = SecretKey::generate();
    let carol_id = MemberId::from(carol_key.public());

    let alice = Runtime::start(
        &alice_key,
        &config(&[alice_id]),
        &DataDir::new(dir.path().join("alice")),
    )
    .await
    .unwrap();
    found(&[&alice], &[(&alice_key, PLEDGE)], &group_settings()).await;
    for (member, name, key) in [(bob_id, "bob", &bob_key), (carol_id, "carol", &carol_key)] {
        alice
            .node()
            .propose(
                MembershipEvent::MemberAdded {
                    member: profile(member, name),
                },
                &alice_key,
            )
            .await
            .unwrap();
        pledge(&alice, key, PLEDGE).await;
    }

    // Followers, so that shutting alice down later is the core node leaving
    // rather than the group losing quorum on top of it.
    let joining = following(alice_id, &bound(&alice));
    let bobs_dir = DataDir::new(dir.path().join("bob"));
    let bob = Runtime::start(&bob_key, &joining, &bobs_dir).await.unwrap();
    let carol = Runtime::start(
        &carol_key,
        &joining,
        &DataDir::new(dir.path().join("carol")),
    )
    .await
    .unwrap();
    for runtime in [&alice, &bob, &carol] {
        tokio::time::timeout(SOON, runtime.catalogue().ready())
            .await
            .unwrap();
    }

    // **A megabyte, not a sentence.** A blob small enough to sit inline in
    // the store's own database is exported by writing those bytes out, with
    // nothing to move and nothing to reference — so a small file here would
    // pass whatever `Blobs::export` did, and the mutation check above would
    // be a claim rather than a check. Found by running it at both sizes.
    let bytes = b"forty chapters of desert politics, abridged\n".repeat(24_000);
    let item = add_an_ebook(
        &api(&alice, &alice_key),
        &dir.path().join("dune.epub"),
        &bytes,
        "Dune",
    )
    .await;

    // Both followers sync the catalogue while the node that added it is still
    // up — carol's copy is what she downloads against later, and she must not
    // be asking about an item she first hears of from nobody.
    until_projected(&bob, item, 1, "bob").await;
    until_projected(&carol, item, 1, "carol").await;

    // 4b-2: the adder holds it; a node that has only the record does not.
    until_held(&alice, item, "alice, who added it").await;
    assert!(
        !bob.catalogue().holdings().holds(item),
        "bob has the record, not the file"
    );

    let bobs_dest = dest(dir.path(), "bob");
    let mut watching_bob = bob.events().subscribe();
    let downloaded = download(
        &api(&bob, &bob_key),
        json!({ "item_id": item, "dest": &bobs_dest }),
    )
    .await
    .unwrap();

    // 3a-5's acceptance: a page watching bob sees the bar reach the whole
    // size, then hears the download end, once.
    let heard = told_about(&mut watching_bob, &downloaded).await;
    let total = u64::try_from(bytes.len()).unwrap();
    let [.., last_progress, ending] = &heard[..] else {
        panic!("a progress report and an ending, at least: {heard:?}")
    };
    let full = Progress {
        bytes_done: total,
        bytes_total: total,
        files_done: 1,
        files_total: 1,
    };
    assert!(
        matches!(last_progress, Event::DownloadProgress { progress, .. } if *progress == full),
        "the bar ends full, in bytes and in files: {heard:?}"
    );
    assert!(
        matches!(ending, Event::DownloadFinished { .. }),
        "{heard:?}"
    );
    let files = downloaded["files"].as_array().unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(
        files[0]["from"],
        json!("network"),
        "bob did not have these bytes, so they came over the network"
    );
    // 5b-3b: a download is a use of the item, and so is serving it.
    assert!(bob.store().last_used().await.unwrap().contains_key(&item));
    // Failed now and then on Windows CI: alice served the book before her own
    // read model had it, so the use matched nothing (C47). What it prints is
    // what told that apart from her store having stopped answering.
    let alice_used_it = tokio::time::timeout(SOON, async {
        while !alice.store().last_used().await.unwrap().contains_key(&item) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if alice_used_it.is_err() {
        let why = why_alice_has_no_use(&alice, [("bob", &bob), ("carol", &carol)], item).await;
        panic!("alice served the book, which is a use of it; {why}");
    }
    assert_eq!(
        std::fs::read(bobs_dest.join("dune.epub")).unwrap(),
        bytes,
        "and they are the bytes alice added"
    );
    assert!(
        bob.catalogue().holdings().holds(item),
        "a finished download is an item held — by the time it says finished"
    );

    // Bob read the book and tidied up. **This is what makes the rest of the
    // test mean anything**: with the exported file still sitting there, bob
    // would go on serving the blob even if the export had moved it out of
    // his store rather than copied it, and the claim would hold by accident.
    std::fs::remove_file(bobs_dest.join("dune.epub")).unwrap();

    // The restart. Bob comes back on a fresh port with the same data
    // directory, which is the only thing carrying the blob across.
    bob.shutdown().await;
    // Dropped as well as shut down: the runtime holds its databases open for
    // as long as it is alive, and `start` on the same directory would be
    // refused the lock — and after the drop, until its tasks are gone too.
    drop(bob);
    until_released(&bobs_dir).await;
    let bob = Runtime::start(&bob_key, &joining, &bobs_dir).await.unwrap();
    tokio::time::timeout(SOON, bob.catalogue().ready())
        .await
        .unwrap();
    // Held is kept in memory only; the replay every start runs works it out
    // again from the store.
    until_held(&bob, item, "the restarted bob").await;
    until(
        "carol finds out where the restarted bob is",
        || async { carol.node().known_addresses().address_of(bob_id) },
        Option::is_some,
    )
    .await;

    // And now the only other copy in the group goes away.
    alice.shutdown().await;

    let carols_dest = dest(dir.path(), "carol");
    // Retried rather than asserted first time: carol may reach for bob before
    // her endpoint has finished learning how, and a fetch that finds nobody
    // fails rather than waiting. What is being pinned is that it comes
    // through, not how soon.
    let carols_api = api(&carol, &carol_key);
    let downloaded = until(
        "carol gets the file from the node that downloaded it, with the adder gone",
        || {
            download(
                &carols_api,
                json!({ "item_id": item, "dest": &carols_dest }),
            )
        },
        Result::is_ok,
    )
    .await
    .expect("downloaded");

    assert_eq!(
        downloaded["files"].as_array().unwrap()[0]["from"],
        json!("network")
    );
    assert_eq!(
        std::fs::read(carols_dest.join("dune.epub")).unwrap(),
        bytes,
        "bob served what bob downloaded"
    );

    carol.shutdown().await;
    bob.shutdown().await;
}

/// A node downloading an item it added itself asks nobody, and it works in a
/// group with nobody to ask.
///
/// **The case the naive provider list cannot cover.** `library.download`
/// offers every member but this one, and in a group of one that list is
/// empty — a fetch against it has no chance of succeeding. So the local
/// store is asked first, and this is what says so: a solo node exporting its
/// own file never reaches the network at all.
///
/// **Mutation check:** dropping the `Blobs::has` guard and always fetching
/// turns this red — `NetError::Fetch`, from a download offered no providers.
#[tokio::test]
async fn downloading_something_this_node_already_has_asks_nobody() {
    init_logging();
    let (dir, runtime, key) = a_solo_node().await;
    let item = add_an_ebook(
        &api(&runtime, &key),
        &dir.path().join("dune.epub"),
        b"the same bytes, still here",
        "Dune",
    )
    .await;
    until_projected(&runtime, item, 1, "the solo node").await;

    let dest = dest(dir.path(), "me");
    let downloaded = download(
        &api(&runtime, &key),
        json!({ "item_id": item, "dest": &dest }),
    )
    .await
    .unwrap();

    assert_eq!(
        downloaded["files"].as_array().unwrap()[0]["from"],
        json!("store"),
        "nothing was fetched: the bytes were already in this node's own store"
    );
    assert_eq!(
        std::fs::read(dest.join("dune.epub")).unwrap(),
        b"the same bytes, still here"
    );

    runtime.shutdown().await;
}

/// A download asked for with no destination — the way the web UI asks, having
/// no working directory to offer — goes to the node's own `[library]
/// download_dir`, under the data directory unless configured elsewhere, and
/// made when it is first needed.
#[tokio::test]
async fn a_download_without_a_destination_goes_to_the_nodes_own_directory() {
    init_logging();
    let (dir, runtime, key) = a_solo_node().await;
    let item = add_an_ebook(
        &api(&runtime, &key),
        &dir.path().join("dune.epub"),
        b"for the web UI",
        "Dune",
    )
    .await;
    until_projected(&runtime, item, 1, "the solo node").await;
    let downloads = dir.path().join("solo").join("downloads");
    assert_eq!(runtime.downloads(), downloads);
    assert!(!downloads.exists(), "made only when a download needs it");

    let downloaded = download(&api(&runtime, &key), json!({ "item_id": item }))
        .await
        .unwrap();

    let written = downloads.join("dune.epub");
    assert_eq!(std::fs::read(&written).unwrap(), b"for the web UI");
    assert_eq!(downloaded["files"][0]["path"], json!(written));

    runtime.shutdown().await;
}

/// A file already sitting where the download would land is refused, and
/// refused without touching it.
///
/// The exported file is the operator's — they may have edited or replaced it
/// — so a download is not a reason to write over one. Deleting it is an
/// instruction; overwriting it would be a guess.
#[tokio::test]
async fn downloading_over_a_file_that_is_already_there_is_refused() {
    init_logging();
    let (dir, runtime, key) = a_solo_node().await;
    let item = add_an_ebook(
        &api(&runtime, &key),
        &dir.path().join("dune.epub"),
        b"what the group holds",
        "Dune",
    )
    .await;
    until_projected(&runtime, item, 1, "the solo node").await;

    let dest = dest(dir.path(), "me");
    let in_the_way = dest.join("dune.epub");
    std::fs::write(&in_the_way, b"something of mine").unwrap();

    let error = api(&runtime, &key)
        .call(
            "library.download",
            Some(json!({ "item_id": item, "dest": &dest })),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("already exists"), "{error}");
    assert_eq!(
        std::fs::read(&in_the_way).unwrap(),
        b"something of mine",
        "and the file that was there is untouched"
    );

    // The same size as the file the item names, so only its content can
    // tell them apart — the case the size check alone would let through.
    std::fs::write(&in_the_way, b"what the group HOLDS").unwrap();
    let error = api(&runtime, &key)
        .call(
            "library.download",
            Some(json!({ "item_id": item, "dest": &dest })),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("already exists"), "{error}");

    runtime.shutdown().await;
}

/// The second chapter's bytes: many of iroh-blobs' 16 KiB chunk groups, so
/// that recognising it at its destination by a plain BLAKE3 hash is checked
/// on a file whose hash tree has more than a leaf.
fn chapter_two() -> Vec<u8> {
    b"chapter two".repeat(20_000)
}

/// Adds a two-chapter audiobook to a solo node, `chapter-1.mp3` and
/// `chapter-2.mp3`, answering with the item.
async fn two_chapters(runtime: &Runtime, key: &SecretKey, dir: &Path) -> ItemId {
    let first = dir.join("chapter-1.mp3");
    std::fs::write(&first, b"chapter one").unwrap();
    let second = dir.join("chapter-2.mp3");
    std::fs::write(&second, chapter_two()).unwrap();

    let added = api(runtime, key)
        .call(
            "library.add",
            Some(json!({
                "kind": "audiobook",
                "files": [&first, &second],
                "title": "Dune",
            })),
        )
        .await
        .unwrap();
    let item: ItemId = serde_json::from_value(added["item_id"].clone()).unwrap();
    until_projected(runtime, item, 2, "the solo node").await;
    item
}

/// Asking again for an item part of which is already at its destination —
/// what a download that failed partway leaves — takes only what is missing,
/// rather than being refused because of the files it wrote itself.
///
/// Staged with `file` rather than a real failure: the state it leaves is the
/// same, a complete file of the item's at its destination and the rest not,
/// and it needs no network to make fail on cue.
#[tokio::test]
async fn downloading_again_takes_only_what_is_missing() {
    init_logging();
    let (dir, runtime, key) = a_solo_node().await;
    let item = two_chapters(&runtime, &key, dir.path()).await;
    let dest = dest(dir.path(), "me");
    download(
        &api(&runtime, &key),
        json!({ "item_id": item, "dest": &dest, "file": "chapter-2.mp3" }),
    )
    .await
    .unwrap();

    let downloaded = download(
        &api(&runtime, &key),
        json!({ "item_id": item, "dest": &dest }),
    )
    .await
    .expect("the chapter already there is this item's own, not in the way");

    let from: BTreeMap<&str, &Value> = downloaded["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| (file["filename"].as_str().unwrap(), &file["from"]))
        .collect();
    assert_eq!(
        from["chapter-2.mp3"], "destination",
        "kept, not written again"
    );
    assert_eq!(
        from["chapter-1.mp3"], "store",
        "and only the missing one written"
    );
    assert_eq!(
        std::fs::read(dest.join("chapter-1.mp3")).unwrap(),
        b"chapter one"
    );
    assert_eq!(
        std::fs::read(dest.join("chapter-2.mp3")).unwrap(),
        chapter_two()
    );

    runtime.shutdown().await;
}

/// `file` takes one of an item's files and leaves the rest alone.
///
/// Also the reason it is a name rather than §7.1's `file_index`: the name is
/// what the item's own record is keyed by, and what `library.item` prints
/// (C63). See `Api::download`.
#[tokio::test]
async fn downloading_one_file_of_an_item_takes_only_that_file() {
    init_logging();
    let (dir, runtime, key) = a_solo_node().await;
    let item = two_chapters(&runtime, &key, dir.path()).await;

    let dest = dest(dir.path(), "me");
    let downloaded = download(
        &api(&runtime, &key),
        json!({ "item_id": item, "dest": &dest, "file": "chapter-2.mp3" }),
    )
    .await
    .unwrap();

    assert_eq!(downloaded["files"].as_array().unwrap().len(), 1);
    assert_eq!(
        std::fs::read(dest.join("chapter-2.mp3")).unwrap(),
        chapter_two()
    );
    assert!(
        !dest.join("chapter-1.mp3").exists(),
        "the file that was not asked for is not here"
    );

    // A name the item does not have is the caller's mistake, said as one.
    let error = api(&runtime, &key)
        .call(
            "library.download",
            Some(json!({
                "item_id": item,
                "dest": &dest,
                "file": "chapter-9.mp3",
            })),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("has no file"), "{error}");

    runtime.shutdown().await;
}

/// **Two identical audiobook tracks download as two files** (C63): added
/// under two names, the item lists both, and a download writes both.
#[tokio::test]
async fn two_tracks_with_the_same_bytes_download_as_two_files() {
    init_logging();
    let (dir, runtime, key) = a_solo_node().await;
    let tracks = ["02 silence.mp3", "05 silence.mp3"].map(|name| dir.path().join(name));
    for track in &tracks {
        std::fs::write(track, b"two seconds of silence").unwrap();
    }
    let added = api(&runtime, &key)
        .call(
            "library.add",
            Some(json!({ "kind": "audiobook", "files": tracks, "title": "Quiet" })),
        )
        .await
        .unwrap();
    let item: ItemId = serde_json::from_value(added["item_id"].clone()).unwrap();
    until_projected(&runtime, item, 2, "the solo node").await;

    let dest = dest(dir.path(), "me");
    let downloaded = download(
        &api(&runtime, &key),
        json!({ "item_id": item, "dest": &dest }),
    )
    .await
    .unwrap();

    assert_eq!(downloaded["files"].as_array().unwrap().len(), 2);
    for name in ["02 silence.mp3", "05 silence.mp3"] {
        assert_eq!(
            std::fs::read(dest.join(name)).unwrap(),
            b"two seconds of silence"
        );
    }

    runtime.shutdown().await;
}

/// A destination that is not a directory is refused before anything is
/// fetched, so a mistyped path is not paid for with a transfer first.
#[tokio::test]
async fn downloading_into_something_that_is_not_a_directory_is_refused() {
    init_logging();
    let (dir, runtime, key) = a_solo_node().await;
    let item = add_an_ebook(
        &api(&runtime, &key),
        &dir.path().join("dune.epub"),
        b"never fetched",
        "Dune",
    )
    .await;
    until_projected(&runtime, item, 1, "the solo node").await;

    let error = api(&runtime, &key)
        .call(
            "library.download",
            Some(json!({ "item_id": item, "dest": dir.path().join("no-such-place") })),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("not a directory"), "{error}");

    runtime.shutdown().await;
}

/// A download that fails does so in the background, after `library.download`
/// has answered — so it has to be told, both to whoever asks after it and to
/// whoever is watching.
///
/// Seeded by hand, like the test below it: an item whose one file nobody in
/// the group holds, which `library.add` cannot make but a catalogue written by
/// a member who has since left can.
#[tokio::test]
async fn a_download_nobody_can_serve_fails_and_says_so() {
    init_logging();
    let (dir, runtime, key) = a_solo_node().await;
    let hash = ContentHash::from_bytes([0xdd; 32]);
    let item = ItemId::from_content_hashes(&[*hash.as_bytes()]);
    runtime
        .catalogue()
        .write(&Item {
            kind: Some(ItemKind::Ebook),
            title: Some("Lost".to_owned()),
            files: BTreeMap::from([(
                "lost.epub".to_owned(),
                FileRecord {
                    blob: hash,
                    format: "epub".to_owned(),
                    size: 1_000,
                    seq: None,
                    disc: None,
                    title: None,
                    duration: None,
                },
            )]),
            ..Item::new(item)
        })
        .await
        .unwrap();
    until_projected(&runtime, item, 1, "the solo node").await;

    let dest = dest(dir.path(), "me");
    let api = api(&runtime, &key);
    let mut watching = runtime.events().subscribe();
    let started = api
        .call(
            "library.download",
            Some(json!({ "item_id": item, "dest": &dest })),
        )
        .await
        .expect("nothing the caller could have got wrong, so it starts");

    let heard = told_about(&mut watching, &started).await;
    assert!(
        matches!(heard.last(), Some(Event::DownloadFailed { .. })),
        "{heard:?}"
    );
    let error = download(&api, json!({ "item_id": item, "dest": &dest }))
        .await
        .unwrap_err();
    assert!(
        error.contains(&hash.to_string()),
        "names what failed: {error}"
    );
    assert!(!dest.join("lost.epub").exists());

    runtime.shutdown().await;
}

/// One node, founded alone: enough for everything about this method except
/// who it asks.
async fn a_solo_node() -> (TempDir, Runtime, SecretKey) {
    let dir = TempDir::new().unwrap();
    let key = SecretKey::generate();
    let id = MemberId::from(key.public());
    let runtime = Runtime::start(&key, &config(&[id]), &DataDir::new(dir.path().join("solo")))
        .await
        .unwrap();
    found(&[&runtime], &[(&key, PLEDGE)], &group_settings()).await;
    tokio::time::timeout(SOON, runtime.catalogue().ready())
        .await
        .unwrap();
    (dir, runtime, key)
}

/// Two files of one item that share a basename cannot both be written to one
/// directory, and the download says so rather than writing one over the
/// other.
///
/// **The item is written straight into the catalogue rather than through
/// `library.add`, and that is the point.** Since Ivan's review on PR #52,
/// `library.add` refuses to *create* this item — the names are checked where
/// they are chosen, by whoever can still rename one. So the only way to meet
/// a collision here is the way a real node would: the catalogue is one
/// document for the whole group, and an item's files can be written by a
/// member running an older build. That is what this seeds, by hand.
///
/// Files are keyed by name, so the two names differ only in a directory,
/// and a download writes the last component alone. Without the check both
/// exports resolve to one path, the second overwrites the first, and the
/// answer reports two files at one location.
#[tokio::test]
async fn downloading_an_item_whose_files_share_a_name_is_refused() {
    init_logging();
    let (dir, runtime, key) = a_solo_node().await;
    let discs = dir.path().join("discs");
    std::fs::create_dir_all(discs.join("disc1")).unwrap();
    std::fs::create_dir_all(discs.join("disc2")).unwrap();
    let first = discs.join("disc1/track01.mp3");
    std::fs::write(&first, b"disc one, track one").unwrap();
    let second = discs.join("disc2/track01.mp3");
    std::fs::write(&second, b"disc two, track one").unwrap();

    let first = runtime.catalogue().add_file(&first).await.unwrap();
    let (first_hash, first_size) = (first.hash, first.size);
    let second = runtime.catalogue().add_file(&second).await.unwrap();
    let (second_hash, second_size) = (second.hash, second.size);
    let item = ItemId::from_content_hashes(&[*first_hash.as_bytes(), *second_hash.as_bytes()]);
    let track = |blob, size| FileRecord {
        blob,
        format: "mp3".to_owned(),
        size,
        seq: None,
        disc: None,
        title: None,
        duration: None,
    };
    runtime
        .catalogue()
        .write(&Item {
            kind: Some(ItemKind::Audiobook),
            title: Some("Dune".to_owned()),
            files: BTreeMap::from([
                (
                    "disc1/track01.mp3".to_owned(),
                    track(first_hash, first_size),
                ),
                (
                    "disc2/track01.mp3".to_owned(),
                    track(second_hash, second_size),
                ),
            ]),
            ..Item::new(item)
        })
        .await
        .unwrap();
    until_projected(&runtime, item, 2, "the solo node").await;

    let dest = dest(dir.path(), "me");
    let error = api(&runtime, &key)
        .call(
            "library.download",
            Some(json!({ "item_id": item, "dest": &dest })),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("track01.mp3"), "{error}");
    assert!(
        std::fs::read_dir(&dest).unwrap().next().is_none(),
        "refused before anything was written"
    );

    // And the way through: one at a time, which is what the refusal points
    // at, by the name the item lists it under.
    download(
        &api(&runtime, &key),
        json!({ "item_id": item, "dest": &dest, "file": "disc2/track01.mp3" }),
    )
    .await
    .unwrap();
    assert!(dest.join("track01.mp3").exists());

    runtime.shutdown().await;
}
