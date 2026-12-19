//! Two members, one catalogue: what one writes, the other reads.
//!
//! Deliberately without a running `MembershipNode`. What is under test is the
//! catalogue — the derived document key, the import, the sync — and the only
//! thing it needs from consensus is the projection, which a test can fold by
//! hand from a founding event. A failure here is iroh-docs or this crate, not
//! Raft.

#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point
#![allow(clippy::too_many_lines)] // a test is a scenario, read top to bottom

use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

use distlib_consensus::{MemberProfile, MembershipEvent, MembershipState, SignedEvent, Timestamp};
use distlib_core::{
    Bookmark, BookmarkId, Comment, CommunityKey, ContentHash, FileRecord, Item, ItemId, ItemKind,
    MemberId, NodeAddr, ProbeFailure, Rating, Review, SignedAddress, Wish, WishFields, WishId,
    WishStatus, community::CLEARED,
};
use distlib_net::Transport;
use distlib_sync::{Catalogue, CatalogueStorage, RecordedFailure, catalogue_key};
use iroh::{
    Endpoint, SecretKey,
    endpoint::{RelayMode, presets},
    protocol::Router,
};
use iroh_blobs::store::mem::MemStore;
use iroh_gossip::net::GOSSIP_ALPN;
use tokio::sync::watch;

/// Logs to this test's output, filtered by `RUST_LOG`.
///
/// CI sets `RUST_LOG`, and nextest shows a test's output only when it fails,
/// so a failure that will not reproduce arrives with the log of what led to
/// it. Unset, only errors are logged. One subscriber serves every node in the
/// process: the first call installs it and the rest do nothing.
fn init_logging() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
}

/// A member with a catalogue, and the transport under it.
struct Node {
    catalogue: Catalogue,
    addr: NodeAddr,
    /// Kept so one test can break the content store without touching the
    /// document store beside it.
    blobs: MemStore,
    /// Kept so one test can tell a node where a member is, the way an
    /// announcement would.
    directory: distlib_net::Directory,
    router: Router,
}

impl Node {
    async fn start(secret: SecretKey, membership: watch::Receiver<MembershipState>) -> Self {
        Self::start_storing(secret, membership, None).await
    }

    /// [`Self::start`] with the document store named, so one test can stop a
    /// node and bring it back holding the entries it had.
    async fn start_storing(
        secret: SecretKey,
        membership: watch::Receiver<MembershipState>,
        documents: Option<PathBuf>,
    ) -> Self {
        init_logging();
        let endpoint = Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .secret_key(secret.clone())
            .alpns(
                distlib_sync::alpns()
                    .into_iter()
                    .chain([GOSSIP_ALPN.to_vec()])
                    .collect(),
            )
            .bind_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .unwrap()
            .bind()
            .await
            .unwrap();
        let addr = NodeAddr {
            relay: None,
            direct: endpoint.bound_sockets().into_iter().collect(),
        };

        let gossip = distlib_net::spawn_gossip(&endpoint);
        let transport = Transport::new(endpoint.clone(), gossip.clone()).unwrap();
        let directory = transport.directory.clone();
        // In memory: this test is about convergence, not about what survives a
        // restart, and `FsStore` spawns a runtime of its own per node.
        let blobs = MemStore::new();
        let storage = CatalogueStorage {
            blobs: (*blobs).clone(),
            documents,
            protect: None,
            serving_events: None,
        };
        let catalogue = Catalogue::start(transport, storage, &secret, membership)
            .await
            .unwrap();
        // **Gossip is served here, not by the catalogue.** A document's live
        // updates ride the process's gossip swarm — without it a node gets
        // only what the first reconciliation brought and never hears another
        // word. In production `MembershipNode` serves it, since one ALPN has
        // one owner; here the test has to.
        let router = distlib_net::serve(
            endpoint,
            catalogue
                .protocols()
                .into_iter()
                .chain([(
                    GOSSIP_ALPN.to_vec(),
                    Box::new(gossip.clone()) as Box<dyn iroh::protocol::DynProtocolHandler>,
                )])
                .collect(),
        );

        Self {
            catalogue,
            addr,
            blobs,
            directory,
            router,
        }
    }

    async fn shutdown(&self) {
        self.catalogue.shutdown();
        let _ = self.router.shutdown().await;
    }
}

/// The same projection with one more member admitted, folded by hand.
fn admitting(founded: &MembershipState, member: MemberProfile, by: &SecretKey) -> MembershipState {
    let event = MembershipEvent::MemberAdded { member };
    let signed = SignedEvent::sign(by, event, Timestamp::from_millis(2), 1).unwrap();
    let mut state = founded.clone();
    state.apply(2, &signed).unwrap();
    state
}

/// The projection a founded two-member group produces, folded by hand.
fn founded(founders: Vec<(MemberProfile, NodeAddr)>, by: &SecretKey) -> MembershipState {
    let event =
        MembershipEvent::found(founders, Default::default(), Timestamp::from_millis(1)).unwrap();
    let signed = SignedEvent::sign(by, event, Timestamp::from_millis(1), 0).unwrap();
    let mut state = MembershipState::new();
    state.apply(1, &signed).unwrap();
    state
}

fn profile(id: MemberId, name: &str) -> MemberProfile {
    MemberProfile {
        member_id: id,
        display_name: name.to_owned(),
    }
}

/// Long enough for two nodes to find each other and reconcile; short enough
/// that a broken sync fails the run rather than hanging it.
const SOON: Duration = Duration::from_secs(30);

/// For a write crossing between two nodes that have both opened the catalogue.
///
/// Under the catalogue's re-offer as it then was, thirty seconds, deliberately:
/// a write made just as the two connect can miss both the broadcast and the
/// first sync round, and what must carry it is the round the pump asks for, not
/// the timer behind it (C31). At [`SOON`] the timer passed for the fix — once,
/// on macOS, by milliseconds too late. It is a ten-minute backstop now (4b-6).
const PROMPTLY: Duration = Duration::from_secs(10);

#[tokio::test]
async fn what_one_member_writes_the_other_reads() {
    let alice_key = SecretKey::generate();
    let bob_key = SecretKey::generate();
    let alice_id = MemberId::from(alice_key.public());
    let bob_id = MemberId::from(bob_key.public());

    // Bound first, because founding records each member's address and the
    // catalogue dials what the log says.
    let (to_alice, alice_sees) = watch::channel(MembershipState::new());
    let (to_bob, bob_sees) = watch::channel(MembershipState::new());
    let alice = Node::start(alice_key.clone(), alice_sees).await;
    let bob = Node::start(bob_key, bob_sees).await;

    let founding = founded(
        vec![
            (profile(alice_id, "alice"), alice.addr.clone()),
            (profile(bob_id, "bob"), bob.addr.clone()),
        ],
        &alice_key,
    );
    to_alice.send(founding.clone()).unwrap();
    to_bob.send(founding).unwrap();

    tokio::time::timeout(SOON, alice.catalogue.ready())
        .await
        .expect("alice opens her catalogue once she knows the group");
    tokio::time::timeout(SOON, bob.catalogue.ready())
        .await
        .expect("and so does bob");

    alice.catalogue.put("item/1/title", "Dune").await.unwrap();

    let read = tokio::time::timeout(PROMPTLY, async {
        loop {
            // `MissingContent` is "the entry is here and its value is still
            // being fetched", which is a moment this poll is meant to wait
            // out rather than a failure — see `Catalogue::get`.
            match bob.catalogue.get("item/1/title").await {
                Ok(Some(value)) => return value,
                Ok(None) | Err(distlib_sync::SyncError::MissingContent { .. }) => {}
                Err(error) => panic!("reading the catalogue failed: {error}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("what alice wrote must reach bob");
    assert_eq!(&read[..], b"Dune");

    alice.shutdown().await;
    bob.shutdown().await;
}

/// The documents' store answers a check while it runs, and once it has shut
/// down does not: what a store that failed for good looks like (6e-0). It
/// fails the check, or keeps it unanswered, as a check that reaches it as it
/// stops is. The requests it takes count up while it runs, and stop with it
/// (6g-8g3).
#[tokio::test]
async fn a_documents_store_that_has_shut_down_does_not_answer() {
    let (_to_alice, alice_sees) = watch::channel(MembershipState::new());
    let alice = Node::start(SecretKey::generate(), alice_sees).await;
    let taken_before = alice.catalogue.store_requests_taken();
    alice.catalogue.check().await.unwrap();
    assert!(alice.catalogue.store_requests_taken() > taken_before);

    alice.shutdown().await;

    let taken_at_shutdown = alice.catalogue.store_requests_taken();
    let answer = tokio::time::timeout(Duration::from_secs(10), alice.catalogue.check()).await;
    assert!(!matches!(answer, Ok(Ok(()))), "it answered");
    assert_eq!(
        alice.catalogue.store_requests_taken(),
        taken_at_shutdown,
        "a store shut down takes no more"
    );
}

/// Three founders, each with its catalogue open — and the senders of the
/// membership each one sees, which must outlive the test: a dropped one reads
/// as the log having gone.
async fn three_founders() -> (
    [MemberId; 3],
    [Node; 3],
    Vec<watch::Sender<MembershipState>>,
) {
    let keys = [(); 3].map(|()| SecretKey::generate());
    let ids = keys.each_ref().map(|key| MemberId::from(key.public()));
    let mut nodes = Vec::new();
    let mut logs = Vec::new();
    for key in &keys {
        let (log, sees) = watch::channel(MembershipState::new());
        nodes.push(Node::start(key.clone(), sees).await);
        logs.push(log);
    }
    let founders = ids
        .iter()
        .zip(&nodes)
        .zip(["alice", "bob", "carol"])
        .map(|((id, node), name)| (profile(*id, name), node.addr.clone()))
        .collect();
    let founding = founded(founders, &keys[0]);
    for log in &logs {
        log.send(founding.clone()).unwrap();
    }
    for node in &nodes {
        tokio::time::timeout(SOON, node.catalogue.ready())
            .await
            .expect("a founder opens its catalogue once it knows the group");
    }
    let nodes = nodes
        .try_into()
        .unwrap_or_else(|_| unreachable!("one node per key"));
    (ids, nodes, logs)
}

/// Polls until `ready` answers true, or fails saying `what` did not happen.
async fn until<F: Future<Output = bool>>(what: &str, mut ready: impl FnMut() -> F) {
    tokio::time::timeout(PROMPTLY, async {
        while !ready().await {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} within {PROMPTLY:?}"));
}

/// **4c-1's acceptance: a rating forged in another member's name counts on no
/// node.**
///
/// iroh-docs checks that an entry is signed by its author and nothing more, so
/// carol can write `rating/X/bob` — and being newer, hers is what a read that
/// does not check the author answers with (ground truth 9). She forges two:
/// bob's, over the rating he did make, and alice's, who made none.
#[tokio::test]
async fn a_rating_forged_in_another_members_name_counts_on_no_node() {
    let ([alice, bob, _], nodes, _logs) = three_founders().await;
    let item = ItemId::from_bytes([9; 32]);
    let rating = |value| Rating::try_from(value).unwrap();
    let key = |member| CommunityKey::Rating { item, member }.encode();

    nodes[1].catalogue.rate(item, rating(5)).await.unwrap();
    let carol = &nodes[2].catalogue;
    carol.put(key(bob), rating(1).encode()).await.unwrap();
    carol.put(key(alice), rating(2).encode()).await.unwrap();

    for (name, node) in ["alice", "bob", "carol"].into_iter().zip(&nodes) {
        // Here, and newer than bob's: the forgeries are what an item's kind
        // of read would answer with.
        until(
            &format!("bob's rating and both forgeries reach {name}"),
            || async {
                let read = |key| async move { node.catalogue.get(key).await.ok().flatten() };
                read(key(bob)).await.as_deref() == Some(&rating(1).encode()[..])
                    && read(key(alice)).await.is_some()
                    && node
                        .catalogue
                        .ratings(item)
                        .await
                        .unwrap()
                        .contains_key(&bob)
            },
        )
        .await;
        assert_eq!(
            node.catalogue.ratings(item).await.unwrap(),
            BTreeMap::from([(bob, rating(5))]),
            "on {name}"
        );
    }

    for node in &nodes {
        node.shutdown().await;
    }
}

/// Phase 5's D12: alice's failed probe of bob reaches every node, carol's
/// forgery of one in alice's name counts on none, and once alice clears hers
/// it is gone from every node.
#[tokio::test]
async fn a_probe_failure_reaches_every_node_until_its_prober_clears_it() {
    let ([alice, bob, carol], nodes, _logs) = three_founders().await;
    let item = ItemId::from_bytes([9; 32]);
    let failure = ProbeFailure {
        blob: ContentHash::from_bytes([7; 32]),
        chunk: 3,
        in_a_row: 1,
    };
    nodes[0]
        .catalogue
        .record_probe_failure(bob, item, &failure)
        .await
        .unwrap();
    let forged = CommunityKey::ProbeFailure {
        custodian: carol,
        item,
        prober: alice,
    };
    nodes[2]
        .catalogue
        .put(forged.encode(), failure.encode())
        .await
        .unwrap();

    let failures_on = |node: &Node| {
        let catalogue = node.catalogue.clone();
        async move {
            let failures = catalogue.probe_failures().await.unwrap();
            failures
                .iter()
                .map(|recorded| {
                    let RecordedFailure {
                        custodian,
                        item,
                        prober,
                        failure,
                        ..
                    } = *recorded;
                    (custodian, item, prober, failure)
                })
                .collect::<Vec<_>>()
        }
    };
    for (name, node) in ["alice", "bob", "carol"].into_iter().zip(&nodes) {
        until(
            &format!("alice's failure and the forgery reach {name}"),
            || async {
                node.catalogue
                    .get(forged.encode())
                    .await
                    .ok()
                    .flatten()
                    .is_some()
                    && !failures_on(node).await.is_empty()
            },
        )
        .await;
        assert_eq!(
            failures_on(node).await,
            [(bob, item, alice, failure)],
            "on {name}"
        );
    }

    nodes[0]
        .catalogue
        .clear_probe_failure(bob, item)
        .await
        .unwrap();
    // Cleared by a newer value, never deleted: a delete an older copy from a
    // peer would undo (C58).
    let alices = CommunityKey::ProbeFailure {
        custodian: bob,
        item,
        prober: alice,
    };
    assert_eq!(
        nodes[0]
            .catalogue
            .get(alices.encode())
            .await
            .unwrap()
            .as_deref(),
        Some(CLEARED)
    );
    for (name, node) in ["alice", "bob", "carol"].into_iter().zip(&nodes) {
        until(&format!("the clearing reaches {name}"), || async {
            failures_on(node).await.is_empty()
        })
        .await;
    }

    for node in &nodes {
        node.shutdown().await;
    }
}

/// **And two members rating one item at once both count**, on every node: two
/// keys, not one written twice. A review travels the same way.
#[tokio::test]
async fn two_ratings_made_at_once_both_count_on_every_node() {
    let ([alice, bob, carol], nodes, _logs) = three_founders().await;
    let item = ItemId::from_bytes([9; 32]);
    let (four, two) = (Rating::try_from(4).unwrap(), Rating::try_from(2).unwrap());
    let review = Review::try_from("Better than the film.".to_owned()).unwrap();

    let (rated, rated_too, reviewed) = tokio::join!(
        nodes[0].catalogue.rate(item, four),
        nodes[1].catalogue.rate(item, two),
        nodes[2].catalogue.review(item, &review),
    );
    rated.unwrap();
    rated_too.unwrap();
    reviewed.unwrap();

    let ratings = BTreeMap::from([(alice, four), (bob, two)]);
    let reviews = BTreeMap::from([(carol, review)]);
    for (name, node) in ["alice", "bob", "carol"].into_iter().zip(&nodes) {
        until(
            &format!("both ratings and the review reach {name}"),
            || async {
                node.catalogue.ratings(item).await.unwrap() == ratings
                    && node.catalogue.reviews(item).await.unwrap() == reviews
            },
        )
        .await;
    }

    for node in &nodes {
        node.shutdown().await;
    }
}

/// Two of bob's bookmarks on one item both count, on every node — a bookmark
/// has an id of its own, so a second is a second key (D8) — and one carol
/// forges in his name counts on none (D9).
#[tokio::test]
async fn two_bookmarks_by_one_member_both_count_and_a_forged_one_on_no_node() {
    let ([_, bob, _], nodes, _logs) = three_founders().await;
    let item = ItemId::from_bytes([9; 32]);
    let mark = |note: &str| Bookmark::new("ch. 3".to_owned(), note.to_owned(), 1).unwrap();
    let ids = [1, 2, 3].map(|byte| BookmarkId::from_bytes([byte; 16]));

    nodes[1]
        .catalogue
        .bookmark(item, ids[0], &mark("first"))
        .await
        .unwrap();
    nodes[1]
        .catalogue
        .bookmark(item, ids[1], &mark("second"))
        .await
        .unwrap();
    let forged = CommunityKey::Bookmark {
        item,
        member: bob,
        bookmark: ids[2],
    }
    .encode();
    nodes[2]
        .catalogue
        .put(forged.clone(), mark("forged").encode())
        .await
        .unwrap();

    let wanted = [(ids[0], mark("first")), (ids[1], mark("second"))];
    for (name, node) in ["alice", "bob", "carol"].into_iter().zip(&nodes) {
        let read = || async {
            node.catalogue
                .bookmarks(item)
                .await
                .unwrap()
                .into_iter()
                .map(|read| (read.member, read.id, read.bookmark))
                .collect::<Vec<_>>()
        };
        until(
            &format!("bob's bookmarks and the forgery reach {name}"),
            || async {
                read().await.len() >= 2
                    && node
                        .catalogue
                        .get(forged.clone())
                        .await
                        .ok()
                        .flatten()
                        .is_some()
            },
        )
        .await;
        let expected: Vec<_> = wanted
            .iter()
            .map(|(id, mark)| (bob, *id, mark.clone()))
            .collect();
        assert_eq!(read().await, expected, "on {name}");
    }

    for node in &nodes {
        node.shutdown().await;
    }
}

/// An edited bookmark keeps when it was made, and is dated by its entry:
/// "updated" is not a field of its own.
#[tokio::test]
async fn an_edited_bookmark_keeps_when_it_was_made_and_is_dated_by_its_entry() {
    let (_, nodes, _logs) = three_founders().await;
    let item = ItemId::from_bytes([9; 32]);
    let id = BookmarkId::from_bytes([1; 16]);
    let bob = &nodes[1].catalogue;
    let mark = |note: &str| Bookmark::new("01:23:45".to_owned(), note.to_owned(), 100).unwrap();

    bob.bookmark(item, id, &mark("before")).await.unwrap();
    let before = bob.bookmarks(item).await.unwrap()[0].last_modified;
    bob.bookmark(item, id, &mark("after")).await.unwrap();

    for (name, node) in ["alice", "bob", "carol"].into_iter().zip(&nodes) {
        until(&format!("the edit reaches {name}"), || async {
            node.catalogue
                .bookmarks(item)
                .await
                .unwrap()
                .first()
                .map(|read| read.bookmark.note().to_owned())
                == Some("after".to_owned())
        })
        .await;
        let [read] = <[_; 1]>::try_from(node.catalogue.bookmarks(item).await.unwrap()).unwrap();
        assert_eq!(read.bookmark.created_at(), 100, "on {name}");
        assert!(read.last_modified > before, "on {name}: the edit dates it");
    }

    for node in &nodes {
        node.shutdown().await;
    }
}

/// A wish's entries and comments reach every node, each counted only from the
/// member it names: alice wishes, bob comments, carol fulfils it — and forges
/// a comment in alice's name, which counts on none. Who created the wish and
/// whether it is fulfilled are resolved from these when read (D10, 4c-4).
#[tokio::test]
async fn a_wish_its_comment_and_its_fulfilment_reach_every_node() {
    let ([alice, bob, carol], nodes, _logs) = three_founders().await;
    let wish = WishId::from_bytes([5; 32]);
    let item = ItemId::from_bytes([9; 32]);
    let made = Wish::new(WishFields {
        kind: Some(ItemKind::Ebook),
        title: Some("Hordubal".to_owned()),
        authors: Some(vec!["Karel Čapek".to_owned()]),
        description: None,
        created_at: Some(1),
        status: WishStatus::Open,
    })
    .unwrap();
    let fulfilled = Wish::new(WishFields {
        kind: None,
        title: None,
        authors: None,
        description: None,
        created_at: None,
        status: WishStatus::Fulfilled { item_id: item },
    })
    .unwrap();
    let said = |text: &str| Comment::try_from(text.to_owned()).unwrap();

    nodes[0].catalogue.wish(wish, &made).await.unwrap();
    nodes[1]
        .catalogue
        .wish_comment(wish, &said("I have it on paper"))
        .await
        .unwrap();
    nodes[2].catalogue.wish(wish, &fulfilled).await.unwrap();
    let forged = CommunityKey::WishComment {
        wish,
        member: alice,
    }
    .encode();
    nodes[2]
        .catalogue
        .put(forged.clone(), said("never mind").encode())
        .await
        .unwrap();

    let entries = BTreeMap::from([(alice, made), (carol, fulfilled)]);
    let comments = BTreeMap::from([(bob, said("I have it on paper"))]);
    for (name, node) in ["alice", "bob", "carol"].into_iter().zip(&nodes) {
        until(
            &format!("the wish, its comment and the forgery reach {name}"),
            || async {
                node.catalogue.wishes(wish).await.unwrap() == entries
                    && !node.catalogue.wish_comments(wish).await.unwrap().is_empty()
                    && node
                        .catalogue
                        .get(forged.clone())
                        .await
                        .ok()
                        .flatten()
                        .is_some()
            },
        )
        .await;
        assert_eq!(
            node.catalogue.wish_comments(wish).await.unwrap(),
            comments,
            "on {name}"
        );
    }

    for node in &nodes {
        node.shutdown().await;
    }
}

/// A whole item, written on one node and read back on the other.
///
/// The field-level test of what `what_one_member_writes_the_other_reads`
/// proves for a single key: an item is a set of entries, and the set survives
/// the crossing intact.
#[tokio::test]
async fn an_item_written_on_one_node_reads_back_whole_on_the_other() {
    let alice_key = SecretKey::generate();
    let bob_key = SecretKey::generate();
    let alice_id = MemberId::from(alice_key.public());
    let bob_id = MemberId::from(bob_key.public());

    let (to_alice, alice_sees) = watch::channel(MembershipState::new());
    let (to_bob, bob_sees) = watch::channel(MembershipState::new());
    let alice = Node::start(alice_key.clone(), alice_sees).await;
    let bob = Node::start(bob_key, bob_sees).await;

    let founding = founded(
        vec![
            (profile(alice_id, "alice"), alice.addr.clone()),
            (profile(bob_id, "bob"), bob.addr.clone()),
        ],
        &alice_key,
    );
    to_alice.send(founding.clone()).unwrap();
    to_bob.send(founding).unwrap();
    tokio::time::timeout(SOON, alice.catalogue.ready())
        .await
        .unwrap();
    tokio::time::timeout(SOON, bob.catalogue.ready())
        .await
        .unwrap();

    let chapters = [[11u8; 32], [12u8; 32]];
    // The id is the fingerprint of the files, which is what makes two
    // members adding the same files converge on one item (§5.2, P0-7).
    let mut item = Item::new(ItemId::from_content_hashes(&chapters));
    item.kind = Some(ItemKind::Audiobook);
    item.title = Some("The Dispossessed".to_owned());
    item.authors = Some(vec!["Ursula K. Le Guin".to_owned()]);
    item.year = Some(1974);
    for (index, chapter) in chapters.iter().enumerate() {
        item.files.insert(
            format!("{:02}.mp3", index + 1),
            FileRecord {
                blob: ContentHash::from_bytes(*chapter),
                format: "mp3".to_owned(),
                size: 4_200_000,
                seq: Some(index as u32 + 1),
                disc: None,
                title: None,
                duration: Some(1_800),
            },
        );
    }
    assert_eq!(item.fingerprint(), Some(item.id), "it is what it contains");

    alice.catalogue.write(&item).await.unwrap();

    let read = tokio::time::timeout(PROMPTLY, async {
        loop {
            // An item arrives entry by entry, so a read during the crossing is
            // a partial item rather than a failure — wait for the whole thing.
            match bob.catalogue.item(item.id).await {
                Ok(Some(read)) if read == item => return read,
                Ok(_) => {}
                Err(distlib_sync::SyncError::MissingContent { .. }) => {}
                Err(error) => panic!("reading the catalogue failed: {error}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the whole item must reach bob");

    assert_eq!(read.title.as_deref(), Some("The Dispossessed"));
    assert_eq!(read.files.len(), 2);

    // **A second write, after the first has already crossed.** The first one
    // could ride the reconciliation two nodes do when they start syncing; this
    // one cannot, so it pins the live path — which is the half that goes
    // quietly missing when the document's gossip swarm is not connected.
    let mut correction = Item::new(item.id);
    correction.description = Some("Two planets, one wall.".to_owned());
    alice.catalogue.write(&correction).await.unwrap();

    tokio::time::timeout(PROMPTLY, async {
        loop {
            if let Ok(Some(read)) = bob.catalogue.item(item.id).await
                && read.description == correction.description
            {
                assert_eq!(
                    read.title.as_deref(),
                    Some("The Dispossessed"),
                    "a one-field write must not disturb the fields beside it"
                );
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a later edit must reach bob too");
    assert_eq!(
        bob.catalogue
            .item(ItemId::from_bytes([99u8; 32]))
            .await
            .unwrap(),
        None,
        "an item nobody has written is not an empty item"
    );

    alice.shutdown().await;
    bob.shutdown().await;
}

/// A store that is *broken* must not look like a store that is merely behind.
///
/// The distinction is the whole of `MissingContent`: a caller polling for an
/// entry to arrive waits out that error, so anything else going wrong has to
/// be reported as something else — or a node with a closed, full or corrupt
/// store waits for ever for content that is never coming. Shutting the store
/// down is the one breakage a test can stage.
#[tokio::test]
async fn a_broken_store_is_not_reported_as_content_on_its_way() {
    let key = SecretKey::generate();
    let id = MemberId::from(key.public());
    let (to_node, sees) = watch::channel(MembershipState::new());
    let node = Node::start(key.clone(), sees).await;
    to_node
        .send(founded(
            vec![(profile(id, "alice"), node.addr.clone())],
            &key,
        ))
        .unwrap();
    tokio::time::timeout(SOON, node.catalogue.ready())
        .await
        .unwrap();

    node.catalogue.put("item/1/title", "Dune").await.unwrap();
    assert!(node.catalogue.get("item/1/title").await.unwrap().is_some());

    // Only the content store, so the document store beside it still answers:
    // the entry is found, and its bytes cannot be. This is the state a read
    // hits while the router is tearing the store down, and it stands in for
    // every other way a store can be broken — full, corrupt, unreadable.
    node.blobs.shutdown().await.unwrap();

    match node.catalogue.get("item/1/title").await {
        Err(distlib_sync::SyncError::MissingContent { .. }) => {
            panic!("a closed store must not read as content that is still on its way")
        }
        Err(_) => {}
        Ok(value) => panic!("a closed store cannot answer with {value:?}"),
    }

    node.shutdown().await;
}

// Waits out a real timer rather than doing work, so it belongs in the slow
// lane — see the carried item C10.
#[cfg(feature = "slow-tests")]
/// A node that keeps its entries and loses their content asks for it again.
///
/// **This is the state iroh-docs has no way out of, staged so that it is
/// certain rather than occasional.** An entry and its content replicate
/// separately, and the engine fetches content only when an entry *arrives*. A
/// node holding an entry whose bytes are not in its store is therefore finished
/// as far as the engine is concerned: set reconciliation finds nothing to send,
/// so there is no insert, so there is no download, ever.
///
/// The same dead end is reached by ordinary means and much less predictably. An
/// entry that arrives over gossip is credited with content at its sender only
/// when it came straight from the publisher — `engine/gossip.rs` checks
/// `msg.scope.is_direct()` — so a *relayed* entry starts no download at all and
/// waits on `Op::ContentReady`, which is sent once, to direct neighbours only,
/// and never by the author. Whoever is not a neighbour of the first node to
/// finish downloading keeps the key and never gets the value. That is the flake
/// this repairs, and the reason it is staged this way instead is that provoking
/// it for real means dictating a gossip topology, which no test can do.
///
/// Losing a content store is not a contrivance either: an in-memory store on a
/// node that restarts is exactly this, and so is a backup that kept the
/// documents and not the blobs.
#[tokio::test]
async fn a_node_that_lost_its_content_asks_for_it_again() {
    let alice_key = SecretKey::generate();
    let bob_key = SecretKey::generate();
    let alice_id = MemberId::from(alice_key.public());
    let bob_id = MemberId::from(bob_key.public());

    // Bob's documents outlive his process; his content store does not.
    let documents = tempfile::TempDir::new().unwrap();

    let (to_alice, alice_sees) = watch::channel(MembershipState::new());
    let (to_bob, bob_sees) = watch::channel(MembershipState::new());
    let alice = Node::start(alice_key.clone(), alice_sees).await;
    let bob = Node::start_storing(
        bob_key.clone(),
        bob_sees,
        Some(documents.path().to_path_buf()),
    )
    .await;

    let founding = founded(
        vec![
            (profile(alice_id, "alice"), alice.addr.clone()),
            (profile(bob_id, "bob"), bob.addr.clone()),
        ],
        &alice_key,
    );
    to_alice.send(founding.clone()).unwrap();
    to_bob.send(founding.clone()).unwrap();
    tokio::time::timeout(SOON, alice.catalogue.ready())
        .await
        .unwrap();
    tokio::time::timeout(SOON, bob.catalogue.ready())
        .await
        .unwrap();

    alice.catalogue.put("item/1/title", "Dune").await.unwrap();
    tokio::time::timeout(PROMPTLY, async {
        while bob
            .catalogue
            .get("item/1/title")
            .await
            .ok()
            .flatten()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("bob reads it the ordinary way first");

    // Bob comes back with the same entries and an empty content store. Nothing
    // in the engine will ever ask for those bytes again.
    bob.shutdown().await;
    let (to_bob, bob_sees) = watch::channel(MembershipState::new());
    let bob = Node::start_storing(bob_key, bob_sees, Some(documents.path().to_path_buf())).await;
    to_bob.send(founding).unwrap();
    tokio::time::timeout(SOON, bob.catalogue.ready())
        .await
        .unwrap();

    assert!(
        matches!(
            bob.catalogue.get("item/1/title").await,
            Err(distlib_sync::SyncError::MissingContent { .. })
        ),
        "the entry must survive the restart and its content must not — \
         otherwise this test proves nothing about fetching it back"
    );

    let read = tokio::time::timeout(SOON, async {
        loop {
            match bob.catalogue.get("item/1/title").await {
                Ok(Some(value)) => return value,
                Ok(None) | Err(distlib_sync::SyncError::MissingContent { .. }) => {}
                Err(error) => panic!("reading the catalogue failed: {error}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("bob must ask alice for the content he is missing and get it");
    assert_eq!(&read[..], b"Dune");

    alice.shutdown().await;
    bob.shutdown().await;
}

/// The document key is a wire fact: two nodes that compute it differently see
/// two empty catalogues and no error anywhere. Pinned to a golden value, like
/// the group id derivation it is built on.
#[test]
fn the_catalogue_key_derivation_is_fixed() {
    let group = distlib_core::GroupId::from_bytes([7u8; 32]);
    assert_eq!(
        data_encoding::HEXLOWER.encode(&catalogue_key(group).to_bytes()),
        "f3f1f6bdd8d025d7bfb4ebe346d0d83a123ff3b0e9006da69512fdb260cba882",
        "changing this splits every existing group's catalogue in two"
    );
}

#[cfg(feature = "slow-tests")]
/// Alice and bob, both holding the entry `item/1/title` and neither its bytes,
/// so the group is a place where this content does not exist: bob asks, alice
/// cannot answer. What the sweep's tests start from.
struct Stranded {
    alice: Node,
    bob: Node,
    alice_key: SecretKey,
    founding: MembershipState,
    to_alice: watch::Sender<MembershipState>,
    to_bob: watch::Sender<MembershipState>,
    _documents: [tempfile::TempDir; 2],
}

#[cfg(feature = "slow-tests")]
async fn stranded() -> Stranded {
    let alice_key = SecretKey::generate();
    let bob_key = SecretKey::generate();
    let alice_id = MemberId::from(alice_key.public());
    let bob_id = MemberId::from(bob_key.public());

    let alice_docs = tempfile::TempDir::new().unwrap();
    let bob_docs = tempfile::TempDir::new().unwrap();

    let (to_alice, alice_sees) = watch::channel(MembershipState::new());
    let (to_bob, bob_sees) = watch::channel(MembershipState::new());
    let alice = Node::start_storing(
        alice_key.clone(),
        alice_sees,
        Some(alice_docs.path().to_path_buf()),
    )
    .await;
    let bob = Node::start_storing(
        bob_key.clone(),
        bob_sees,
        Some(bob_docs.path().to_path_buf()),
    )
    .await;

    let founding = founded(
        vec![
            (profile(alice_id, "alice"), alice.addr.clone()),
            (profile(bob_id, "bob"), bob.addr.clone()),
        ],
        &alice_key,
    );
    to_alice.send(founding.clone()).unwrap();
    to_bob.send(founding.clone()).unwrap();
    for node in [&alice, &bob] {
        tokio::time::timeout(SOON, node.catalogue.ready())
            .await
            .unwrap();
    }

    alice.catalogue.put("item/1/title", "Dune").await.unwrap();
    tokio::time::timeout(SOON, async {
        while bob
            .catalogue
            .get("item/1/title")
            .await
            .ok()
            .flatten()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("bob reads it the ordinary way first");

    // Both come back holding the entry and no bytes at all.
    alice.shutdown().await;
    bob.shutdown().await;
    let (to_alice, alice_sees) = watch::channel(MembershipState::new());
    let (to_bob, bob_sees) = watch::channel(MembershipState::new());
    let alice = Node::start_storing(
        alice_key.clone(),
        alice_sees,
        Some(alice_docs.path().to_path_buf()),
    )
    .await;
    let bob = Node::start_storing(
        bob_key.clone(),
        bob_sees,
        Some(bob_docs.path().to_path_buf()),
    )
    .await;
    // Where each is now, as members announce it: both came back elsewhere.
    alice
        .directory
        .learn(&SignedAddress::sign(&bob_key, bob.addr.clone(), 1).unwrap())
        .unwrap();
    bob.directory
        .learn(&SignedAddress::sign(&alice_key, alice.addr.clone(), 1).unwrap())
        .unwrap();
    to_alice.send(founding.clone()).unwrap();
    to_bob.send(founding.clone()).unwrap();
    for node in [&alice, &bob] {
        tokio::time::timeout(SOON, node.catalogue.ready())
            .await
            .unwrap();
    }
    assert!(
        matches!(
            bob.catalogue.get("item/1/title").await,
            Err(distlib_sync::SyncError::MissingContent { .. })
        ),
        "neither node may hold the bytes, or the rest of this proves nothing"
    );
    Stranded {
        alice,
        bob,
        alice_key,
        founding,
        to_alice,
        to_bob,
        _documents: [alice_docs, bob_docs],
    }
}

// Waits out a real timer rather than doing work, so it belongs in the slow
// lane — see the carried item C10.
#[cfg(feature = "slow-tests")]
/// A member joining is what makes this node ask again for content nobody had.
///
/// The sweep waits longer before asking about a hash each time it fails —
/// otherwise a node holding an entry whose bytes no reachable member has dials
/// the whole group for it on every round for as long as it runs.
///
/// That rule is only safe because of the reset this test pins. Somebody who has
/// just joined is the likeliest holder of bytes nobody here had, so a sweep
/// that slept through a membership change would be one that backed off from its
/// own answer. **Fifty seconds** of failing first: by then bob's next ask is
/// about forty seconds away, so only the reset gets him the bytes within the
/// twenty this allows.
///
/// **Carol is given the bytes directly rather than by writing the entry**, and
/// the difference is the whole test. A write would publish a new entry straight
/// from its author, which is the one case iroh-docs *does* fetch content for —
/// so it would pass with the reset removed and prove nothing.
#[tokio::test]
async fn a_member_who_arrives_with_the_content_is_asked_at_once() {
    let carol_key = SecretKey::generate();
    let carol_id = MemberId::from(carol_key.public());
    let Stranded {
        alice,
        bob,
        alice_key,
        founding,
        to_alice,
        to_bob,
        _documents,
    } = stranded().await;

    tokio::time::sleep(Duration::from_secs(50)).await;

    // Carol holds the bytes without ever having written the entry.
    let (to_carol, carol_sees) = watch::channel(MembershipState::new());
    let carol = Node::start(carol_key.clone(), carol_sees).await;
    carol.blobs.add_bytes(&b"Dune"[..]).await.unwrap();

    // Where she is arrives by announcement, and that she is a member arrives by
    // the log — two channels, as in production.
    let announced = SignedAddress::sign(&carol_key, carol.addr.clone(), 1).unwrap();
    for node in [&alice, &bob] {
        node.directory.learn(&announced).unwrap();
    }
    let with_carol = admitting(&founding, profile(carol_id, "carol"), &alice_key);
    to_alice.send(with_carol.clone()).unwrap();
    to_bob.send(with_carol.clone()).unwrap();
    to_carol.send(with_carol).unwrap();
    tokio::time::timeout(SOON, carol.catalogue.ready())
        .await
        .unwrap();

    let read = tokio::time::timeout(PROMPTLY * 2, async {
        loop {
            match bob.catalogue.get("item/1/title").await {
                Ok(Some(value)) => return value,
                Ok(None) | Err(distlib_sync::SyncError::MissingContent { .. }) => {}
                Err(error) => panic!("reading the catalogue failed: {error}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a member arriving with the bytes must make bob ask again, not wait out the timer");
    assert_eq!(&read[..], b"Dune");

    carol.shutdown().await;
    alice.shutdown().await;
    bob.shutdown().await;
}

// Waits out a real timer rather than doing work, so it belongs in the slow
// lane — see the carried item C10.
#[cfg(feature = "slow-tests")]
/// A member who gets the bytes after bob asked is asked again within seconds,
/// with no membership change to prompt it.
///
/// Bob's first asks fail, because nobody has the bytes; then alice gets them.
/// Bob used to wait out a five-minute timer before asking again, which on CI
/// was a node that never showed a book (5d's flake fix). Alice is given the
/// bytes directly, as carol is below, so that iroh-docs has nothing to fetch.
#[tokio::test]
async fn content_that_turns_up_later_is_asked_for_again_within_seconds() {
    // The senders kept: the membership log ending stops the sweep.
    let Stranded {
        alice,
        bob,
        to_alice: _to_alice,
        to_bob: _to_bob,
        _documents,
        ..
    } = stranded().await;

    tokio::time::sleep(Duration::from_secs(12)).await;
    alice.blobs.add_bytes(&b"Dune"[..]).await.unwrap();

    let read = tokio::time::timeout(SOON, async {
        loop {
            match bob.catalogue.get("item/1/title").await {
                Ok(Some(value)) => return value,
                Ok(None) | Err(distlib_sync::SyncError::MissingContent { .. }) => {}
                Err(error) => panic!("reading the catalogue failed: {error}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("bob must ask again soon after failing, not after five minutes");
    assert_eq!(&read[..], b"Dune");

    alice.shutdown().await;
    bob.shutdown().await;
}

/// What the read model is told to re-read is items, not entries.
///
/// One item is several entries — one per field, one per file — and a key
/// belonging to some other part of the document is not an item at all. Both
/// halves matter to the consumer: the first is what makes a projection that
/// re-reads whole items affordable, and the second is what stops phase 4's
/// ratings from waking it for nothing.
#[tokio::test]
async fn changes_are_reported_as_items_rather_than_as_entries() {
    let alice_key = SecretKey::generate();
    let alice_id = MemberId::from(alice_key.public());
    let (to_alice, alice_sees) = watch::channel(MembershipState::new());
    let alice = Node::start(alice_key.clone(), alice_sees).await;
    to_alice
        .send(founded(
            vec![(profile(alice_id, "alice"), alice.addr.clone())],
            &alice_key,
        ))
        .unwrap();
    tokio::time::timeout(SOON, alice.catalogue.ready())
        .await
        .expect("alice opens her catalogue once she knows the group");

    let mut changes = alice.catalogue.changes().unwrap();

    // A key this build does not recognise, written *first* so that anything
    // reporting it would be reported before the item is.
    alice
        .catalogue
        .put("rating/something/else", b"{}".to_vec())
        .await
        .unwrap();

    let id = ItemId::from_content_hashes(&[[12; 32]]);
    let item = Item {
        kind: Some(ItemKind::Ebook),
        title: Some("Dune".to_owned()),
        authors: Some(vec!["Frank Herbert".to_owned()]),
        year: Some(1965),
        files: [(
            "dune.epub".to_owned(),
            FileRecord {
                blob: ContentHash::from_bytes([12; 32]),
                format: "epub".to_owned(),
                size: 42,
                seq: None,
                disc: None,
                title: None,
                duration: None,
            },
        )]
        .into_iter()
        .collect(),
        ..Item::new(id)
    };
    // Five entries, one item.
    alice.catalogue.write(&item).await.unwrap();

    // Whether the five arrive in one batch or several is the engine's business
    // and not something to assert; that every batch names this item and only
    // this item is the claim.
    let mut seen = std::collections::BTreeSet::new();
    while seen.is_empty() {
        let batch = tokio::time::timeout(SOON, changes.take())
            .await
            .expect("the catalogue reports what was just written")
            .expect("the change stream is still open");
        assert_eq!(
            batch.items.iter().copied().collect::<Vec<_>>(),
            vec![id],
            "a batch named something other than the one item that was written",
        );
        seen.extend(batch.items);
    }

    alice.shutdown().await;
}
