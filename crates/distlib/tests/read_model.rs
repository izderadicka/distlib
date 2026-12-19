//! The catalogue, projected into SQLite, across a restart.
//!
//! 2a-3's acceptance in one sentence: **kill and restart a node, and its SQLite
//! state matches a node that never restarted.** Both tests here are that
//! sentence; they differ in what the restarted node still has when it comes
//! back, and the difference is what makes each of them prove something.
//!
//! The comparison is between two *live* nodes rather than against an expected
//! set written out here, deliberately. An expected set would be a third
//! statement of the schema, able to be wrong in the same way the projection is
//! wrong; two nodes that agree is the property the design actually claims.

// Two whole runtimes with docs engines, on-disk blob stores and a founding
// election, one of them started twice: seconds, not milliseconds.
#![cfg(feature = "slow-tests")]
#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

use std::{collections::BTreeMap, net::SocketAddr, path::Path, time::Duration};

use distlib::Runtime;
use distlib_consensus::MembershipEvent;
use distlib_core::{
    Config, ContentHash, DataDir, Event, FileRecord, Item, ItemId, ItemKind, MemberId, Series,
};
use distlib_store::StoredItem;
use iroh::SecretKey;
use serde_json::json;
use tempfile::TempDir;

mod common;
use common::{
    api, bound, config, group_settings, init_logging, listed_item, profile, remove_once_closed,
    until, until_heard, until_released, until_within,
};

/// One item, with enough of §5.2 filled in that a dropped column shows up.
///
/// Every kind of value the schema has to carry: a one-word enum, a list, a
/// struct split across two columns, a fractional number, an optional integer,
/// and a file row. A projection that lost any one of them would still pass a
/// test written around a title.
fn an_item(seed: u8, title: &str) -> Item {
    Item {
        kind: Some(ItemKind::Audiobook),
        title: Some(title.to_owned()),
        authors: Some(vec!["Frank Herbert".to_owned(), "Brian Herbert".to_owned()]),
        genres: Some(vec!["science fiction".to_owned()]),
        series: Some(Series {
            name: "Dune".to_owned(),
            index: Some(2.5),
        }),
        year: Some(1965),
        lang: Some("en".to_owned()),
        description: Some("A desert planet, and the spice.".to_owned()),
        files: BTreeMap::from([(
            format!("{title}.mp3"),
            FileRecord {
                blob: ContentHash::from_bytes([seed; 32]),
                format: "mp3".to_owned(),
                size: 1_234_567,
                seq: Some(1),
                disc: None,
                title: Some(format!("{title}, chapter one")),
                duration: Some(3_600),
            },
        )]),
        ..Item::new(item_id(seed))
    }
}

/// The id of [`an_item`] `seed`: the fingerprint of its one file.
fn item_id(seed: u8) -> ItemId {
    ItemId::from_content_hashes(&[[seed; 32]])
}

/// Waits until both nodes' read models hold the same `items` items.
///
/// **Both sides are re-read on every poll**, which is the whole subtlety here.
/// A node projects an item as soon as it has an entry for it, and fills the
/// rest in as content arrives — the writer included, since its own projection
/// is behind its own writes. Reading the node being compared against once, at
/// the start, snapshots a half-projected item and then waits for the other node
/// to converge on something that is no longer true.
///
/// The count is asserted too, so two empty stores are not "agreement".
async fn agree_on(node: &Runtime, against: &Runtime, items: usize, what: &str) {
    let both = || async {
        let here = node.store().items().await.unwrap();
        (here, against.store().items().await.unwrap())
    };
    until(
        &format!("{what}: the two read models agree on {items} items"),
        both,
        |(here, there)| here.len() == items && here == there,
    )
    .await;
}

/// Waits until both nodes' search indexes rank `query` the same way.
///
/// Mirrors [`agree_on`]: both sides are re-read on every poll, for the same
/// reason — a node's own projection is behind its own writes, so reading the
/// side being compared against just once would snapshot a half-built index.
async fn agree_on_search(node: &Runtime, against: &Runtime, query: &str, what: &str) {
    let both = || async {
        let here = node.search().search(query, 10).await.unwrap();
        (here, against.search().search(query, 10).await.unwrap())
    };
    until(
        &format!("{what}: the two search indexes agree on {query:?}"),
        both,
        |(here, there)| !here.is_empty() && here == there,
    )
    .await;
}

/// Alice and bob, founded as one group, with bob's data directory named so the
/// test can start a second node on it.
async fn a_founded_pair(dir: &Path) -> (Runtime, Runtime, SecretKey, SecretKey, Config) {
    let alice_key = SecretKey::generate();
    let bob_key = SecretKey::generate();
    let alice_id = MemberId::from(alice_key.public());
    let bob_id = MemberId::from(bob_key.public());
    let config = config(&[alice_id, bob_id]);

    let alice = Runtime::start(&alice_key, &config, &DataDir::new(dir.join("alice")))
        .await
        .unwrap();
    let bob = Runtime::start(&bob_key, &config, &DataDir::new(dir.join("bob")))
        .await
        .unwrap();

    alice
        .node()
        .init_group(
            vec![
                (profile(alice_id, "alice"), bound(&alice)),
                (profile(bob_id, "bob"), bound(&bob)),
            ],
            group_settings(),
            &alice_key,
        )
        .await
        .unwrap();

    (alice, bob, alice_key, bob_key, config)
}

/// The acceptance, as the phase doc states it.
///
/// Bob misses a write while he is down, so catching up is not something the
/// restart could have got for free by having been there.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_node_holds_what_a_node_that_never_restarted_holds() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, _, bob_key, config) = a_founded_pair(dir.path()).await;

    alice.catalogue().ready().await;
    alice.catalogue().write(&an_item(1, "Dune")).await.unwrap();
    alice
        .catalogue()
        .write(&an_item(2, "Dune Messiah"))
        .await
        .unwrap();
    agree_on(&bob, &alice, 2, "before the restart").await;

    // Down, and something happens while he is down.
    bob.shutdown().await;
    drop(bob);
    until_released(&DataDir::new(dir.path().join("bob"))).await;
    alice
        .catalogue()
        .write(&an_item(3, "Children of Dune"))
        .await
        .unwrap();

    let bob = Runtime::start(&bob_key, &config, &DataDir::new(dir.path().join("bob")))
        .await
        .unwrap();
    agree_on(&bob, &alice, 3, "after the restart").await;

    // **Against what was written, not against the other node.** Everything
    // above compares two projections of the same code: a field this crate
    // silently dropped on the way out of the catalogue would be dropped on both
    // nodes, and they would agree about it. `an_item` carries every shape the
    // schema has to hold — a one-word enum, a list, a struct split over two
    // columns, a fraction, an optional integer and a file row — so this pins
    // the whole chain against something a person wrote down.
    let projected = bob
        .store()
        .item(item_id(1))
        .await
        .unwrap()
        .expect("the restarted node projected the first item");
    assert_eq!(projected.item, an_item(1, "Dune"));

    // The `members` table comes from the log rather than the document, so it
    // has its own path through the restart and its own chance to be missed.
    assert_eq!(
        bob.store().members().await.unwrap(),
        alice.store().members().await.unwrap(),
        "the restarted node projected the group differently",
    );

    bob.shutdown().await;
    alice.shutdown().await;
}

/// The same, with the read model deleted rather than merely stopped.
///
/// **This is the one that pins the cold-start replay**, and the other one
/// cannot: with the database still on disk, a restarted node is already almost
/// right, and the handful of entries it missed arrive as live changes. Delete
/// the database and nothing on the live path will ever mention the entries that
/// were already synced — only a full replay of the document rebuilds them. Take
/// the replay out of `distlib-store`'s projection and this test fails while the
/// one above still passes.
///
/// Not a contrived failure, either: it is what a node does the first time it
/// runs a build that has a read model, and after any schema change, since
/// `db/` is documented as the one directory under the root that can be deleted.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_model_that_was_lost_is_rebuilt_from_the_document() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, _, bob_key, config) = a_founded_pair(dir.path()).await;

    alice.catalogue().ready().await;
    // More than the projection reads at once.
    for seed in 1..=ITEMS_REPLAYED {
        alice
            .catalogue()
            .write(&an_item(seed, &format!("Book {seed}")))
            .await
            .unwrap();
    }
    let items = usize::from(ITEMS_REPLAYED);
    agree_on(&bob, &alice, items, "before the read model is deleted").await;

    bob.shutdown().await;
    drop(bob);
    until_released(&DataDir::new(dir.path().join("bob"))).await;

    let bobs_dir = DataDir::new(dir.path().join("bob"));
    assert!(bobs_dir.db_dir().exists(), "bob had a read model to delete");
    remove_once_closed(&bobs_dir.db_dir()).await;

    let bob = Runtime::start(&bob_key, &config, &bobs_dir).await.unwrap();
    agree_on(&bob, &alice, items, "after the read model is deleted").await;

    bob.shutdown().await;
    alice.shutdown().await;
}

/// How many items the rebuilt read model replays: more than the projection
/// reads at once (6g-8e).
const ITEMS_REPLAYED: u8 = 40;

/// Bob's projection of `item`, once he has one.
async fn projected(bob: &Runtime, item: ItemId) -> StoredItem {
    until(
        &format!("bob projects {item}"),
        || async { bob.store().item(item).await.unwrap() },
        Option::is_some,
    )
    .await
    .expect("projected")
}

/// Puts bob's row of `item` wrong by hand: a replay writes it right again,
/// and going on from a clean stop leaves it as it is.
async fn put_wrong(bob: &Runtime, item: ItemId) {
    let mut wrong = projected(bob, item).await;
    wrong.item.title = Some("Put wrong by hand".to_owned());
    bob.store().upsert_item(wrong).await.unwrap();
}

/// A node stopped cleanly goes on from where it stopped rather than replay
/// the document (6g-8b2), and an item that reached its catalogue as it
/// stopped, not projected yet, is projected at its next start.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_stopped_cleanly_goes_on_from_where_it_stopped() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, _, bob_key, config) = a_founded_pair(dir.path()).await;
    alice.catalogue().ready().await;
    alice.catalogue().write(&an_item(6, "Dune")).await.unwrap();
    agree_on(&bob, &alice, 1, "after the first item").await;
    // Projected from a batch, which takes every change waiting with it: the
    // first item's own changes, left from bob's start, are not carried below.
    alice
        .catalogue()
        .write(&an_item(5, "God Emperor of Dune"))
        .await
        .unwrap();
    agree_on(&bob, &alice, 2, "before the row is put wrong").await;
    put_wrong(&bob, item_id(6)).await;

    // Bob projects nothing more, so the next item reaches his catalogue
    // alone.
    bob.projection().stop();
    alice
        .catalogue()
        .write(&an_item(7, "Dune Messiah"))
        .await
        .unwrap();
    until(
        "bob's catalogue has the second item",
        || async { bob.catalogue().item_ids().await.unwrap() },
        |ids| ids.contains(&item_id(7)),
    )
    .await;
    assert_eq!(bob.store().item(item_id(7)).await.unwrap(), None);
    bob.shutdown().await;
    drop(bob);
    let bobs_dir = DataDir::new(dir.path().join("bob"));
    until_released(&bobs_dir).await;

    let bob = Runtime::start(&bob_key, &config, &bobs_dir).await.unwrap();
    // Changes once what the start does is done, replay or not.
    tokio::time::timeout(
        Duration::from_secs(10),
        bob.projection().replays().changed(),
    )
    .await
    .expect("the start's projection finishes")
    .unwrap();
    until(
        "bob projects the second item at the start",
        || async { bob.store().item(item_id(7)).await.unwrap() },
        |item| item.as_ref().map(|stored| &stored.item) == Some(&an_item(7, "Dune Messiah")),
    )
    .await;
    assert_eq!(
        projected(&bob, item_id(6)).await.item.title.as_deref(),
        Some("Put wrong by hand"),
        "not replayed"
    );

    bob.shutdown().await;
    alice.shutdown().await;
}

/// A member who joins having written nothing changes no row, so the read
/// model is not replayed (6g-8k): at 100k items a replay took every node three
/// minutes.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_who_joins_having_written_nothing_replays_nothing() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, alice_key, _, _) = a_founded_pair(dir.path()).await;
    alice.catalogue().ready().await;
    alice.catalogue().write(&an_item(9, "Ubik")).await.unwrap();
    agree_on(&bob, &alice, 1, "after the first item").await;
    // A batch takes every change waiting with it, so the first item's own
    // late changes cannot write its row again after it is put wrong.
    alice
        .catalogue()
        .write(&an_item(12, "The Man in the High Castle"))
        .await
        .unwrap();
    agree_on(&bob, &alice, 2, "before the row is put wrong").await;
    put_wrong(&bob, item_id(9)).await;

    let newcomer = MemberId::from(SecretKey::generate().public());
    alice
        .node()
        .propose(
            MembershipEvent::MemberAdded {
                member: profile(newcomer, "newcomer"),
            },
            &alice_key,
        )
        .await
        .unwrap();
    // Written before the projection decides, in the same turn of its loop:
    // so once a later item is projected, the join has been dealt with.
    until(
        "bob's read model has the newcomer",
        || async { bob.store().members().await.unwrap() },
        |members| members.iter().any(|stored| stored.member == newcomer),
    )
    .await;
    alice
        .catalogue()
        .write(&an_item(10, "Valis"))
        .await
        .unwrap();
    projected(&bob, item_id(10)).await;

    assert_eq!(
        projected(&bob, item_id(9)).await.item.title.as_deref(),
        Some("Put wrong by hand"),
        "not replayed"
    );
    bob.shutdown().await;
    alice.shutdown().await;
}

/// A member who joined while the read model was stopped, having written
/// nothing, does not make the next start replay: it goes on from the clean
/// stop (6g-8k).
#[tokio::test(flavor = "multi_thread")]
async fn a_member_who_joined_during_a_clean_stop_replays_nothing_at_the_start() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, alice_key, bob_key, config) = a_founded_pair(dir.path()).await;
    alice.catalogue().ready().await;
    alice
        .catalogue()
        .write(&an_item(11, "Solaris"))
        .await
        .unwrap();
    agree_on(&bob, &alice, 1, "after the first item").await;
    // As in the join test above: the first item's late changes go first.
    alice
        .catalogue()
        .write(&an_item(13, "His Master's Voice"))
        .await
        .unwrap();
    agree_on(&bob, &alice, 2, "before the row is put wrong").await;
    put_wrong(&bob, item_id(11)).await;

    // Bob's projection stops with the old members; the group then grows.
    bob.projection().stop();
    let newcomer = MemberId::from(SecretKey::generate().public());
    alice
        .node()
        .propose(
            MembershipEvent::MemberAdded {
                member: profile(newcomer, "newcomer"),
            },
            &alice_key,
        )
        .await
        .unwrap();
    until(
        "bob's node has the newcomer",
        || async { bob.node().membership() },
        |membership| membership.is_member(&newcomer),
    )
    .await;
    bob.shutdown().await;
    drop(bob);
    let bobs_dir = DataDir::new(dir.path().join("bob"));
    until_released(&bobs_dir).await;

    let bob = Runtime::start(&bob_key, &config, &bobs_dir).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        bob.projection().replays().changed(),
    )
    .await
    .expect("the start's projection finishes")
    .unwrap();
    assert_eq!(
        projected(&bob, item_id(11)).await.item.title.as_deref(),
        Some("Put wrong by hand"),
        "not replayed"
    );

    bob.shutdown().await;
    alice.shutdown().await;
}

/// A node that did not stop cleanly, its projection stopped where it was as a
/// crash leaves it, replays at its next start.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_did_not_stop_cleanly_replays() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, _, bob_key, config) = a_founded_pair(dir.path()).await;
    alice.catalogue().ready().await;
    alice
        .catalogue()
        .write(&an_item(8, "Hyperion"))
        .await
        .unwrap();
    agree_on(&bob, &alice, 1, "before the row is put wrong").await;
    put_wrong(&bob, item_id(8)).await;

    bob.projection().shutdown();
    bob.shutdown().await;
    drop(bob);
    let bobs_dir = DataDir::new(dir.path().join("bob"));
    until_released(&bobs_dir).await;

    let bob = Runtime::start(&bob_key, &config, &bobs_dir).await.unwrap();
    agree_on(&bob, &alice, 1, "after the replay").await;

    bob.shutdown().await;
    alice.shutdown().await;
}

/// How long an item the content sweep repaired may take to be projected
/// whole: the sweep's first round, five seconds after the catalogue opens,
/// and room to spare — but under the thirty seconds after which a sync round
/// used to re-read it by accident.
const REPAIRED: Duration = Duration::from_secs(20);

/// **An item whose content the sweep fetched is re-read at once** (phase 4's
/// 4b-6, ground truth 12).
///
/// Bob comes back with his entries and nothing else. No read model, so the
/// replay projects the item without the fields whose bytes are gone; no
/// content, and iroh-docs fetches content only when an entry *arrives*, so it
/// will never ask. The catalogue's content sweep does, behind the engine's
/// back, and no `ContentReady` follows. The sweep's own nudge is what re-reads
/// the item; before it, that was the next sync round, which a quiet group got
/// only from the catalogue's thirty-second timer.
#[tokio::test(flavor = "multi_thread")]
async fn an_item_whose_content_the_sweep_fetched_is_projected_whole() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, _, bob_key, config) = a_founded_pair(dir.path()).await;
    let item = an_item(6, "Dune");

    alice.catalogue().ready().await;
    alice.catalogue().write(&item).await.unwrap();
    agree_on(&bob, &alice, 1, "before bob loses his content").await;

    bob.shutdown().await;
    drop(bob);
    until_released(&DataDir::new(dir.path().join("bob"))).await;
    let bobs_dir = DataDir::new(dir.path().join("bob"));
    remove_once_closed(&bobs_dir.db_dir()).await;
    remove_once_closed(&bobs_dir.blobs_dir()).await;

    let bob = Runtime::start(&bob_key, &config, &bobs_dir).await.unwrap();
    bob.catalogue().ready().await;
    let read = bob.catalogue().read_item(item.id).await.unwrap().unwrap();
    assert!(
        !read.content_missing.is_empty(),
        "bob must come back without the content, or the sweep has nothing to repair"
    );

    until_within(
        REPAIRED,
        "the repaired item is projected whole",
        || async { bob.store().item(item.id).await.unwrap() },
        |stored| stored.as_ref().is_some_and(|stored| stored.item == item),
    )
    .await;

    bob.shutdown().await;
    alice.shutdown().await;
}

/// **An item waiting for its content at a clean stop waits on after it**
/// (6g-8g2): content landing after the next start re-reads only the items
/// waiting on it, so the clean stop has to keep which those are.
///
/// Bob comes back without his content while alice is away, so nobody can
/// send it and his item waits. He stops cleanly and starts again; alice
/// returns, the sweep fetches the content, and the item is projected whole.
#[tokio::test(flavor = "multi_thread")]
async fn an_item_waiting_for_content_at_a_clean_stop_is_projected_whole_after_it() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, alice_key, bob_key, config) = a_founded_pair(dir.path()).await;
    let item = an_item(6, "Dune");
    alice.catalogue().ready().await;
    alice.catalogue().write(&item).await.unwrap();
    agree_on(&bob, &alice, 1, "before bob loses his content").await;

    // Alice comes back where bob's log says she is.
    let mut alices_config = config.clone();
    alices_config.net.bind_addr_v4 = alice
        .endpoint()
        .bound_sockets()
        .into_iter()
        .find(SocketAddr::is_ipv4)
        .expect("alice is bound to IPv4");
    let alices_dir = DataDir::new(dir.path().join("alice"));
    let bobs_dir = DataDir::new(dir.path().join("bob"));
    alice.shutdown().await;
    bob.shutdown().await;
    drop((alice, bob));
    until_released(&alices_dir).await;
    until_released(&bobs_dir).await;
    remove_once_closed(&bobs_dir.db_dir()).await;
    remove_once_closed(&bobs_dir.blobs_dir()).await;

    let bob = Runtime::start(&bob_key, &config, &bobs_dir).await.unwrap();
    bob.catalogue().ready().await;
    let read = bob.catalogue().read_item(item.id).await.unwrap().unwrap();
    assert!(
        !read.content_missing.is_empty(),
        "bob must come back without the content"
    );
    let finished = |bob: &Runtime| {
        let mut replays = bob.projection().replays();
        async move {
            tokio::time::timeout(Duration::from_secs(10), replays.changed())
                .await
                .expect("the start's projection finishes")
                .unwrap();
        }
    };
    finished(&bob).await;
    bob.shutdown().await;
    drop(bob);
    until_released(&bobs_dir).await;

    let bob = Runtime::start(&bob_key, &config, &bobs_dir).await.unwrap();
    finished(&bob).await;
    assert_ne!(
        bob.store()
            .item(item.id)
            .await
            .unwrap()
            .map(|stored| stored.item),
        Some(item.clone()),
        "nobody could send bob the content yet"
    );
    let alice = Runtime::start(&alice_key, &alices_config, &alices_dir)
        .await
        .unwrap();
    until_within(
        Duration::from_secs(60),
        "the item is projected whole once its content lands",
        || async { bob.store().item(item.id).await.unwrap() },
        |stored| stored.as_ref().is_some_and(|stored| stored.item == item),
    )
    .await;

    bob.shutdown().await;
    alice.shutdown().await;
}

/// 2a-3b's half of the acceptance: delete the search index alone, and the
/// replay that rebuilds `db/` rebuilds `index/` too — because, per P2-19,
/// a start and a reindex are one operation and there is only the one replay
/// to run either of them.
///
/// `db/` is left in place here, deliberately: this isolates the index's own
/// rebuild from SQLite's. If the index were instead fed from the tables
/// rather than from the same catalogue re-read, this would pass by accident
/// while a cold start of both together still failed.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_index_that_was_lost_is_rebuilt_from_the_document() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, _, bob_key, config) = a_founded_pair(dir.path()).await;

    alice.catalogue().ready().await;
    alice
        .catalogue()
        .write(&an_item(6, "Snow Crash"))
        .await
        .unwrap();
    agree_on_search(
        &bob,
        &alice,
        "Snow Crash",
        "before the search index is deleted",
    )
    .await;

    bob.shutdown().await;
    drop(bob);
    until_released(&DataDir::new(dir.path().join("bob"))).await;

    let bobs_dir = DataDir::new(dir.path().join("bob"));
    assert!(
        bobs_dir.index_dir().exists(),
        "bob had a search index to delete"
    );
    remove_once_closed(&bobs_dir.index_dir()).await;

    let bob = Runtime::start(&bob_key, &config, &bobs_dir).await.unwrap();
    agree_on_search(
        &bob,
        &alice,
        "Snow Crash",
        "after the search index is deleted",
    )
    .await;

    bob.shutdown().await;
    alice.shutdown().await;
}

/// `admin.reindex` actually rebuilds the search index from the document,
/// rather than being wired to a `replay` nothing here exercises.
///
/// The drift is manufactured directly against `SearchIndex`, bypassing the
/// projection, because that is the only way to get the index to disagree with
/// the document without waiting on a race: a corruption the projection would
/// otherwise repair on its own the moment anything touched the item again.
///
/// **Which is why the drift waits for the projection to be done with the item**,
/// and "searchable" is not that. `write` puts an item one entry at a time, and
/// each entry's event reaches the projection on its own schedule: a pass that
/// ran after the first has the item indexed, and one more entry arriving after
/// the drift writes "Dune" straight back over it. That happened on a loaded
/// Windows runner, and waiting for the whole item in SQLite would not have
/// stopped it — a pass reads the whole item from the document, so the row can
/// be complete while its later entries' events are still on their way.
#[tokio::test(flavor = "multi_thread")]
async fn reindex_repairs_a_search_index_that_has_drifted_from_the_document() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let key = SecretKey::generate();
    let id = MemberId::from(key.public());
    let config = config(&[id]);
    let runtime = Runtime::start(&key, &config, &DataDir::new(dir.path().join("solo")))
        .await
        .unwrap();
    runtime
        .node()
        .init_group(
            vec![(profile(id, "solo"), bound(&runtime))],
            group_settings(),
            &key,
        )
        .await
        .unwrap();

    let item_id = item_id(9);
    runtime.catalogue().ready().await;
    let mut events = runtime.events().subscribe();
    runtime
        .catalogue()
        .write(&an_item(9, "Dune"))
        .await
        .unwrap();

    // So a marker, written after it: the document reports its entries in the
    // order they were written, and a pass takes everything reported so far, so
    // the pass that projects the marker has every one of the item's entries
    // behind it — and its event is published only after its index commit.
    let marker = listed_item(0xff).id;
    runtime
        .catalogue()
        .write(&Item {
            title: Some("a marker".to_owned()),
            ..listed_item(0xff)
        })
        .await
        .unwrap();
    until_heard(
        "the marker is projected, and the item before it",
        &mut events,
        |event| *event == (Event::ItemAdded { item_id: marker }),
    )
    .await;
    assert_eq!(
        runtime.search().search("Dune", 10).await.unwrap(),
        vec![item_id],
        "the item is searchable before it is drifted"
    );

    // Drift the index away from what the document says, directly.
    runtime
        .search()
        .index_item(Item {
            title: Some("an imposter".to_owned()),
            ..Item::new(item_id)
        })
        .await
        .unwrap();
    runtime.search().commit().await.unwrap();
    assert_eq!(
        runtime.search().search("Dune", 10).await.unwrap(),
        Vec::new(),
        "the drift did not take, so the rest of this test proves nothing"
    );

    runtime
        .projection()
        .reindex()
        .await
        .expect("admin.reindex completes");

    assert_eq!(
        runtime.search().search("Dune", 10).await.unwrap(),
        vec![item_id],
        "reindex did not restore the document's own title"
    );
    assert_eq!(
        runtime.search().search("imposter", 10).await.unwrap(),
        Vec::new(),
        "the drifted title should not have survived a reindex"
    );

    runtime.shutdown().await;
}

/// **A reindex answers with what did not project, and status counts it**
/// (6g-3). An item whose file declares more bytes than SQLite can hold —
/// any member's word, since `library.add` is not the only writer — is
/// refused by the read model: status counts it and a reindex names it, while
/// the item written after it projects all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_reindex_names_an_item_that_did_not_project_and_status_counts_it() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let key = SecretKey::generate();
    let id = MemberId::from(key.public());
    let runtime = Runtime::start(&key, &config(&[id]), &DataDir::new(dir.path().join("solo")))
        .await
        .unwrap();
    runtime
        .node()
        .init_group(
            vec![(profile(id, "solo"), bound(&runtime))],
            group_settings(),
            &key,
        )
        .await
        .unwrap();
    runtime.catalogue().ready().await;

    let mut absurd = listed_item(1);
    for file in absurd.files.values_mut() {
        file.size = u64::MAX;
    }
    runtime.catalogue().write(&absurd).await.unwrap();
    let after = listed_item(2).id;
    runtime.catalogue().write(&listed_item(2)).await.unwrap();

    // Polled, not heard: the start's replay may be what projects these, and
    // a replay publishes nothing and counts its failures once it is done.
    let api = api(&runtime, &key);
    until(
        "the item written after it is projected, and the other counted",
        || async {
            let projected = runtime.store().item(after).await.unwrap().is_some();
            let status = api.call("node.status", None).await.unwrap();
            (projected, status["read_model"].clone())
        },
        |seen| *seen == (true, json!({ "stopped": false, "items_not_projected": 1 })),
    )
    .await;
    let reindexed = api.call("admin.reindex", None).await.unwrap();
    assert_eq!(reindexed, json!({ "not_projected": [absurd.id] }));

    // Tried again after a clean stop, as a replay would (6g-8b2).
    runtime.shutdown().await;
    drop((api, runtime));
    let solo = DataDir::new(dir.path().join("solo"));
    until_released(&solo).await;
    let runtime = Runtime::start(&key, &config(&[id]), &solo).await.unwrap();
    let api = common::api(&runtime, &key);
    until(
        "the item that did not project is tried again and counted",
        || async { api.call("node.status", None).await.unwrap()["read_model"].clone() },
        |read_model| *read_model == json!({ "stopped": false, "items_not_projected": 1 }),
    )
    .await;

    runtime.shutdown().await;
}

/// The regression this is named for: `run` awaits `catalogue.ready()` before
/// its main loop even starts, and a node that has been started but has not
/// yet founded or joined a group sits there forever. `admin.reindex` must not
/// be a hung HTTP request for that entirely ordinary case — `distlib run`
/// prints exactly this warning on a fresh node — so a request arriving before
/// the catalogue exists is acknowledged at once: an empty catalogue reindexes
/// to nothing.
#[tokio::test(flavor = "multi_thread")]
async fn admin_reindex_does_not_hang_before_a_group_exists() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let key = SecretKey::generate();
    let runtime = Runtime::start(
        &key,
        &config(&[MemberId::from(key.public())]),
        &DataDir::new(dir.path().join("node")),
    )
    .await
    .unwrap();

    let reindexed = tokio::time::timeout(Duration::from_secs(5), runtime.projection().reindex())
        .await
        .expect("admin.reindex hung on a node with no group yet");
    assert!(reindexed.is_ok());

    runtime.shutdown().await;
}

/// 2a-4's acceptance, the part of it that does not need `library.add`: an
/// item written through the catalogue — not seeded into `store`/`search`
/// directly, the way the `distlib-api` unit tests do it — becomes findable
/// and readable through `library.search` and `library.item`, over the same
/// `Api::call` dispatch `distlib-api serve` runs in production.
///
/// **What this does not cover.** The phase names its acceptance "two nodes,
/// add metadata on one, search by author on the other" — this is one node,
/// because the write path and the read path are the same code however many
/// nodes are running, and `Runtime`'s two-node convergence is already what
/// `a_restarted_node_holds_what_a_node_that_never_restarted_holds` and its
/// neighbours pin. What is new here, and untested until now, is the second
/// half: that `library.*` actually reads what the projection wrote, over the
/// real dispatch a caller uses — not `Store`/`SearchIndex` called directly.
#[tokio::test(flavor = "multi_thread")]
async fn library_search_and_item_read_what_the_catalogue_wrote() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let key = SecretKey::generate();
    let id = MemberId::from(key.public());
    let config = config(&[id]);
    let runtime = Runtime::start(&key, &config, &DataDir::new(dir.path().join("solo")))
        .await
        .unwrap();
    runtime
        .node()
        .init_group(
            vec![(profile(id, "solo"), bound(&runtime))],
            group_settings(),
            &key,
        )
        .await
        .unwrap();

    let item_id = item_id(9);
    runtime.catalogue().ready().await;
    runtime
        .catalogue()
        .write(&an_item(9, "Dune"))
        .await
        .unwrap();
    // **Waits for what the assertions below actually need, which is not the
    // same thing as "the item is searchable".**
    //
    // This gate used to be `search("Dune")` — the *title* — while the first
    // assertion searches for *Herbert*, an author. Those are two separate
    // projection passes over the same item: the projection re-reads the whole
    // item on every change rather than applying what a change said (P2-19), so
    // a pass that runs while `Catalogue::write` is partway through its per-key
    // loop indexes an item that genuinely has a title and no authors yet.
    // That satisfied a title gate and then failed an author assertion, about
    // one run in seven on an idle machine — measured, after it turned up
    // twice in CI and was written off the first time as load.
    //
    // Nothing is wrong with the projection here: the item converges, and a
    // reader who asks again gets the whole of it. What was wrong is a test
    // waiting on one field and asserting another. So both halves of what
    // follows are waited for by name — the index, under the term the search
    // below actually uses, and the record's own fields out of SQLite, which
    // is a different store catching up on its own schedule.
    let found_and_stored = || async {
        let found = runtime.search().search("Herbert", 10).await.unwrap();
        (found, runtime.store().item(item_id).await.unwrap())
    };
    until(
        "the item becomes searchable by author, with its record fully projected",
        found_and_stored,
        |(found, stored)| {
            *found == vec![item_id]
                && stored.as_ref().is_some_and(|stored| {
                    stored.item.authors.is_some() && stored.item.files.len() == 1
                })
        },
    )
    .await;

    let api = api(&runtime, &key);

    let found = api
        .call("library.search", Some(json!({ "query": "Herbert" })))
        .await
        .unwrap();
    let hits = found["results"].as_array().unwrap();
    assert_eq!(hits.len(), 1, "{found}");
    assert_eq!(hits[0]["item_id"], json!(item_id));
    assert_eq!(hits[0]["title"], json!("Dune"));

    let record = api
        .call("library.item", Some(json!({ "item_id": item_id })))
        .await
        .unwrap();
    assert_eq!(record["title"], json!("Dune"));
    assert_eq!(record["authors"], json!(["Frank Herbert", "Brian Herbert"]));
    assert_eq!(record["files"].as_object().unwrap().len(), 1);
    assert_eq!(record["added_by"], json!(id));

    runtime.shutdown().await;
}

/// Two members who each wrote the item's file list: the first to write it
/// created the item, on every node (P5-66).
#[tokio::test(flavor = "multi_thread")]
async fn the_member_who_wrote_the_file_list_first_created_the_item() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, _, _, _) = a_founded_pair(dir.path()).await;
    alice.catalogue().ready().await;
    bob.catalogue().ready().await;

    let item = an_item(4, "Dune");
    alice.catalogue().write(&item).await.unwrap();
    until_projected(&bob, item.id, "Dune").await;
    // Bob's list, then a title after it: once the title is on alice, so is
    // the list.
    bob.catalogue().write(&item).await.unwrap();
    let retitled = Item {
        title: Some("Dune, again".to_owned()),
        ..Item::new(item.id)
    };
    bob.catalogue().write(&retitled).await.unwrap();

    for node in [&alice, &bob] {
        let stored = until_projected(node, item.id, "Dune, again").await;
        assert_eq!(stored.creator, alice.node().id(), "the first list's author");
    }

    bob.shutdown().await;
    alice.shutdown().await;
}

/// An item's fields without its file list are not an item yet: nothing is
/// projected, so nothing is held or kept for it, until the list is here
/// (#185, P5-66).
#[tokio::test(flavor = "multi_thread")]
async fn an_item_is_projected_only_once_its_file_list_is_here() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (alice, bob, _, _, _) = a_founded_pair(dir.path()).await;
    alice.catalogue().ready().await;

    let item = an_item(5, "Dune");
    let fields = Item {
        files: BTreeMap::new(),
        ..item.clone()
    };
    alice.catalogue().write(&fields).await.unwrap();
    // Projected in the order written: once this one is, the fields were read.
    alice.catalogue().write(&an_item(6, "Emma")).await.unwrap();
    until_projected(&alice, item_id(6), "Emma").await;
    assert_eq!(alice.store().item(item.id).await.unwrap(), None);
    assert_eq!(alice.catalogue().item(item.id).await.unwrap(), None);

    alice.catalogue().write(&item).await.unwrap();
    let stored = until_projected(&alice, item.id, "Dune").await;
    assert_eq!(stored.item, item);

    bob.shutdown().await;
    alice.shutdown().await;
}

/// Waits until `node`'s read model holds `item` titled `title`.
async fn until_projected(node: &Runtime, item: ItemId, title: &str) -> StoredItem {
    until(
        &format!("{item} titled {title:?} is projected"),
        || async { node.store().item(item).await.unwrap() },
        |stored| {
            stored
                .as_ref()
                .is_some_and(|stored| stored.item.title.as_deref() == Some(title))
        },
    )
    .await
    .expect("projected")
}
