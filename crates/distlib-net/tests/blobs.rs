//! 2b-1's acceptance: a media blob added on one node is fetched by another
//! through `distlib_net::blobs`, not through iroh-docs' own machinery.
//!
//! **Why a docs entry could not stand in for this.** Blobs already moved
//! between two nodes in 2a-2 — but that was iroh-docs fetching its own entry
//! *values* through its own engine and downloader, machinery this crate does
//! not call. Proving the same bytes arrive by adding one as a docs entry
//! would pin that path, not this one. So the blob here is added straight to
//! a store with [`iroh_blobs::api::blobs::Blobs::add_bytes`] — never a
//! document entry's value — and only `distlib_net::Blobs::fetch` ever asks
//! for it.
//!
//! No consensus, no gossip, no docs: two bare `iroh::Endpoint`s, `relay_mode
//! = "disabled"`, and nothing else of ours — the same level `moved.rs` pins
//! its own behaviour at.
//!
//! **Mutation check:** with A's router left unspawned (so nothing answers
//! `iroh_blobs::ALPN`), `a_media_blob_added_on_one_node_is_fetched_by_another`
//! fails with `NetError::Fetch` rather than passing some other way — checked
//! by hand rather than left as an assumption, since a test that passed
//! without A ever serving the blob would be proving nothing about the fetch.

#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

use std::{
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroU64,
    sync::Arc,
    time::{Duration, Instant},
};

use distlib_core::{ContentHash, ItemId, KeepReason, MemberId, NodeAddr, StorageUse};
use distlib_net::{
    AddressBook, Blobs, BytePacer, NetError,
    blobs::{Probed, ServingGate, serving_events},
};
use iroh::{
    Endpoint, PublicKey, SecretKey,
    endpoint::{RelayMode, presets},
    protocol::Router,
};
use iroh_blobs::{
    BlobsProtocol,
    api::Store,
    protocol::{ChunkRanges, GetManyRequest},
    store::{fs::FsStore, mem::MemStore},
};
use tokio::sync::mpsc;

/// Puts bytes in a store and says what the catalogue would call them.
///
/// The conversion is this crate's own seam in reverse: iroh-blobs answers
/// with its `Hash`, an item's file record names a [`ContentHash`], and both
/// are the same 32 bytes.
async fn added(store: &MemStore, bytes: &'static [u8]) -> ContentHash {
    let hash = store.add_bytes(bytes).await.unwrap().hash;
    ContentHash::from_bytes(*hash.as_bytes())
}

/// The same seam the other way, for reading a store back by hand.
fn to_blobs(hash: ContentHash) -> iroh_blobs::Hash {
    iroh_blobs::Hash::from_bytes(*hash.as_bytes())
}

/// A bare endpoint: loopback only, no relay, no address lookup of its own.
async fn endpoint(secret: SecretKey, alpns: Vec<Vec<u8>>) -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .secret_key(secret)
        .alpns(alpns)
        .bind_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .unwrap()
        .bind()
        .await
        .unwrap()
}

/// A node serving `store`: its member id, its address and the router to shut
/// down.
async fn serving(store: &MemStore) -> (MemberId, NodeAddr, Router) {
    serving_at(store, None).await
}

/// [`serving`], every blob paced to `rate` bytes per second if given.
async fn serving_at(store: &MemStore, rate: Option<u64>) -> (MemberId, NodeAddr, Router) {
    let pacer = rate.map(|rate| Arc::new(BytePacer::new(NonZeroU64::new(rate))));
    let (id, addr, router, _served) = serving_with(store, pacer).await;
    (id, addr, router)
}

/// Serves every member everything.
struct Everyone;

impl ServingGate for Everyone {
    async fn may_serve(&self, _requester: MemberId, _hash: ContentHash) -> bool {
        true
    }
}

/// Serves everything but `hash` to `member`.
struct AllBut {
    member: MemberId,
    hash: ContentHash,
}

impl ServingGate for AllBut {
    async fn may_serve(&self, requester: MemberId, hash: ContentHash) -> bool {
        (requester, hash) != (self.member, self.hash)
    }
}

/// [`serving_at`] with [`serving_events`], and what they say is served.
async fn serving_with(
    store: &MemStore,
    pacer: Option<Arc<BytePacer>>,
) -> (MemberId, NodeAddr, Router, mpsc::Receiver<ContentHash>) {
    serving_judged_by(store, pacer, Everyone).await
}

/// [`serving_with`], each request judged by `gate`.
async fn serving_judged_by(
    store: &Store,
    pacer: Option<Arc<BytePacer>>,
    gate: impl ServingGate,
) -> (MemberId, NodeAddr, Router, mpsc::Receiver<ContentHash>) {
    let secret = SecretKey::generate();
    let id = MemberId::from(secret.public());
    let endpoint = endpoint(secret, vec![iroh_blobs::ALPN.to_vec()]).await;
    let (events, served) = serving_events(pacer, gate);
    let router = Router::builder(endpoint.clone())
        .accept(iroh_blobs::ALPN, BlobsProtocol::new(store, Some(events)))
        .spawn();
    let socket = endpoint
        .bound_sockets()
        .into_iter()
        .next()
        .expect("a bound endpoint reports a socket");
    (id, NodeAddr::default().with_direct(socket), router, served)
}

/// `size` bytes that are not all the same, added to `store`.
async fn added_bytes(store: &MemStore, size: u64, seed: u64) -> ContentHash {
    let bytes: Vec<u8> = (0..size).map(|n| ((n + seed) % 251) as u8).collect();
    let hash = store.add_bytes(bytes).await.unwrap().hash;
    ContentHash::from_bytes(*hash.as_bytes())
}

/// A fetcher of what `provider` at `addr` serves, limited to `rate` bytes
/// per second.
async fn limited_fetcher(provider: MemberId, addr: &NodeAddr, rate: u64) -> Blobs {
    let blobs = fetcher(provider, addr).await;
    blobs.download_pacer().set_rate(NonZeroU64::new(rate));
    blobs
}

/// A fetcher of what `provider` at `addr` serves, on an endpoint and store of
/// its own.
async fn fetcher(provider: MemberId, addr: &NodeAddr) -> Blobs {
    fetcher_as(SecretKey::generate(), provider, addr).await
}

/// [`fetcher`], as the member `secret` is.
async fn fetcher_as(secret: SecretKey, provider: MemberId, addr: &NodeAddr) -> Blobs {
    let endpoint = endpoint(secret, Vec::new()).await;
    AddressBook::install(&endpoint)
        .unwrap()
        .learn(provider, addr);
    Blobs::new(&MemStore::new(), &endpoint)
}

/// The least a limited fetch of `bytes` at `rate` may take: its size over the
/// rate, less a margin for the pacer's burst and what the connection buffers.
/// No upper bound is checked beyond a generous one, since a busy machine is
/// slow without the limit being wrong.
fn assert_paced(took: Duration, bytes: u64, rate: u64) {
    let expected = Duration::from_secs_f64(bytes as f64 / rate as f64);
    assert!(
        took >= expected.mul_f64(0.85) && took <= expected * 3,
        "{bytes} bytes at {rate} bytes/s took {took:?}, expected about {expected:?}"
    );
}

/// 5b-2b's acceptance: a download limit holds within a tolerance.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_limited_fetch_takes_its_size_over_the_rate() {
    const RATE: u64 = 1_000_000;
    const SIZE: u64 = 3_000_000;
    let a_store = MemStore::new();
    let (a_id, a_addr, a_router) = serving(&a_store).await;
    let hash = added_bytes(&a_store, SIZE, 0).await;
    let blobs = limited_fetcher(a_id, &a_addr, RATE).await;

    let started = Instant::now();
    blobs.fetch(hash, vec![a_id]).await.unwrap();

    assert_paced(started.elapsed(), SIZE, RATE);
    let _ = a_router.shutdown().await;
}

/// The limit is the node's: two fetches at once share it.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn two_limited_fetches_at_once_share_the_rate() {
    const RATE: u64 = 1_000_000;
    const SIZE: u64 = 1_500_000;
    let a_store = MemStore::new();
    let (a_id, a_addr, a_router) = serving(&a_store).await;
    let first = added_bytes(&a_store, SIZE, 0).await;
    let second = added_bytes(&a_store, SIZE, 1).await;
    let blobs = limited_fetcher(a_id, &a_addr, RATE).await;
    // A clone, the way the pin manager and `library.download` each hold one.
    let clone = blobs.clone();

    let started = Instant::now();
    let (first, second) = tokio::join!(
        blobs.fetch(first, vec![a_id]),
        clone.fetch(second, vec![a_id])
    );
    first.unwrap();
    second.unwrap();

    assert_paced(started.elapsed(), 2 * SIZE, RATE);
    let _ = a_router.shutdown().await;
}

/// 5b-2c's acceptance: a node limited to a rate serves a large file at that
/// rate, to two downloaders at once together.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_limited_provider_serves_two_downloaders_at_its_rate_together() {
    const RATE: u64 = 1_000_000;
    const SIZE: u64 = 1_500_000;
    let a_store = MemStore::new();
    let (a_id, a_addr, a_router) = serving_at(&a_store, Some(RATE)).await;
    let hash = added_bytes(&a_store, SIZE, 0).await;
    let (first, second) = (fetcher(a_id, &a_addr).await, fetcher(a_id, &a_addr).await);

    let started = Instant::now();
    let (from_first, from_second) = tokio::join!(
        first.fetch(hash, vec![a_id]),
        second.fetch(hash, vec![a_id])
    );
    from_first.unwrap();
    from_second.unwrap();

    assert_paced(started.elapsed(), 2 * SIZE, RATE);
    let _ = a_router.shutdown().await;
}

/// More fetches from one member at once than iroh-util 0.6's connection pool
/// queued for a peer (100). That pool then waited on itself, and every
/// download of the node hung for good: a member stopped at a quarter of a
/// 100k catalogue (6g-8g).
#[tokio::test(flavor = "multi_thread")]
async fn a_burst_of_fetches_from_one_member_all_arrive() {
    const FETCHES_AT_ONCE: u64 = 300;
    let store = MemStore::new();
    let (id, addr, _router) = serving(&store).await;
    let mut hashes = Vec::new();
    for seed in 0..FETCHES_AT_ONCE {
        hashes.push(added_bytes(&store, 64, seed).await);
    }
    let blobs = fetcher(id, &addr).await;

    let fetches: Vec<_> = hashes
        .iter()
        .map(|&hash| {
            let blobs = blobs.clone();
            tokio::spawn(async move { blobs.fetch(hash, vec![id]).await })
        })
        .collect();
    let all = tokio::time::timeout(Duration::from_secs(30), async {
        for fetch in fetches {
            fetch.await.unwrap().unwrap();
        }
    })
    .await;
    assert!(all.is_ok(), "{FETCHES_AT_ONCE} fetches at once hung");
    for hash in hashes {
        assert!(blobs.has(hash).await.unwrap());
    }
}

#[tokio::test]
async fn a_media_blob_added_on_one_node_is_fetched_by_another() {
    let a_secret = SecretKey::generate();
    let a_id = MemberId::from(a_secret.public());
    let a_store = MemStore::new();
    let a_endpoint = endpoint(a_secret, vec![iroh_blobs::ALPN.to_vec()]).await;
    let a_router = Router::builder(a_endpoint.clone())
        .accept(iroh_blobs::ALPN, BlobsProtocol::new(&a_store, None))
        .spawn();
    let a_addr = NodeAddr::default().with_direct(
        a_endpoint
            .bound_sockets()
            .into_iter()
            .next()
            .expect("a bound endpoint reports a socket"),
    );

    // A file `library.add` might have hashed and stored, never a document
    // entry's value.
    let hash = added(&a_store, &b"a whole audiobook, or near enough"[..]).await;

    // B serves nothing — fetching is a client role — and is given no
    // address for A anywhere in its configuration.
    let b_store = MemStore::new();
    let b_endpoint = endpoint(SecretKey::generate(), Vec::new()).await;

    // The one place A's address is written down at all: an address book B
    // installs on its own endpoint. `Blobs::fetch` itself is handed only
    // `a_id.endpoint_id()`, and it is iroh's own resolution — the same
    // mechanism `distlib_net::Directory`/`AddressBook` give every other
    // protocol — that turns that bare id into this socket, not anything
    // passed at the call site.
    let book = AddressBook::install(&b_endpoint).unwrap();
    book.learn(a_id, &a_addr);

    let blobs = Blobs::new(&b_store, &b_endpoint);
    blobs.fetch(hash, vec![a_id]).await.unwrap();

    assert_eq!(
        b_store.get_bytes(to_blobs(hash)).await.unwrap().as_ref(),
        b"a whole audiobook, or near enough"
    );

    let _ = a_router.shutdown().await;
}

/// A provider list that names members who do not hold the blob still gets
/// the blob, from the one member who does.
///
/// **This is what `library.download`'s v1 provider selection rests on.**
/// §5.6's availability index is phase 4, so 2b-3 has nothing to ask *who*
/// holds a hash and offers the whole membership instead — which is only
/// implementable if a miss is a provider skipped rather than a fetch failed.
/// Checked rather than assumed, because the two shapes of `library.download`
/// that follow from the answer are entirely different pieces of work.
///
/// Both kinds of miss are in the list, and the holder is last in it so that
/// neither can be stepped over: one member serving `iroh_blobs::ALPN` and
/// answering that it has nothing, and one that cannot be resolved to an
/// address at all — the shapes an expelled member and an offline one take.
#[tokio::test]
async fn a_provider_that_does_not_hold_the_blob_is_skipped_rather_than_fatal() {
    let a_secret = SecretKey::generate();
    let a_id = MemberId::from(a_secret.public());
    let a_store = MemStore::new();
    let a_endpoint = endpoint(a_secret, vec![iroh_blobs::ALPN.to_vec()]).await;
    let a_router = Router::builder(a_endpoint.clone())
        .accept(iroh_blobs::ALPN, BlobsProtocol::new(&a_store, None))
        .spawn();
    let a_addr = NodeAddr::default().with_direct(
        a_endpoint
            .bound_sockets()
            .into_iter()
            .next()
            .expect("a bound endpoint reports a socket"),
    );
    let hash = added(&a_store, &b"the only copy in the group"[..]).await;

    // A member running, reachable, serving blobs — and holding none of this.
    let c_secret = SecretKey::generate();
    let c_id = MemberId::from(c_secret.public());
    let c_store = MemStore::new();
    let c_endpoint = endpoint(c_secret, vec![iroh_blobs::ALPN.to_vec()]).await;
    let c_router = Router::builder(c_endpoint.clone())
        .accept(iroh_blobs::ALPN, BlobsProtocol::new(&c_store, None))
        .spawn();
    let c_addr = NodeAddr::default().with_direct(
        c_endpoint
            .bound_sockets()
            .into_iter()
            .next()
            .expect("a bound endpoint reports a socket"),
    );

    // A member nothing can resolve.
    let stranger = MemberId::from(SecretKey::generate().public());

    let b_store = MemStore::new();
    let b_endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let book = AddressBook::install(&b_endpoint).unwrap();
    book.learn(a_id, &a_addr);
    book.learn(c_id, &c_addr);

    let blobs = Blobs::new(&b_store, &b_endpoint);
    blobs.fetch(hash, vec![c_id, stranger, a_id]).await.unwrap();

    assert_eq!(
        b_store.get_bytes(to_blobs(hash)).await.unwrap().as_ref(),
        b"the only copy in the group"
    );

    let _ = a_router.shutdown().await;
    let _ = c_router.shutdown().await;
}

/// A blob that is here is written out to a file, and the store goes on
/// holding it.
///
/// **The second half is the one worth a test.** `library.download`'s claim
/// that a node which downloads something becomes a provider of it rests
/// entirely on `export` being a copy: the file is the operator's to move or
/// delete, and the store's copy is what keeps answering
/// `iroh_blobs::ALPN` afterwards. `ExportMode::Reference` would hand out a
/// path into the store's own data and make deleting the downloaded file a
/// node quietly ceasing to be a holder, which nothing else here would notice.
///
/// **An `FsStore`, where every other test here uses a `MemStore`**, because
/// the distinction this is about only exists on disk: `ExportMode` is
/// explicitly something "stores are allowed to ignore", and a store that
/// keeps its data in memory has nothing to reference and copies either way.
/// A test that could not fail is worse than no test.
///
/// **A megabyte, not a sentence.** `FsStore` inlines a small blob into its
/// database, where there is no file to reference and the mode cannot make a
/// difference — checked by running the mutation below at both sizes, since a
/// twenty-six-byte version of this test passes whatever mode it is given.
///
/// **Mutation check:** exporting with `ExportMode::TryReference` turns this
/// red on the *last* assertion, with "poisoned storage" — the store moved its
/// only copy out to `target` and then that copy was deleted. The bytes
/// assertion above still passes, which is what says the tail of this test is
/// the part carrying it.
///
/// **And `has` alone does not catch it**, which is why the last assertion
/// reads the bytes back rather than asking again: after a `TryReference`
/// export the store still answers `Complete` for a blob it can no longer
/// produce, because that status is its bookkeeping rather than a stat of the
/// file. Nothing here can reach that state — this crate only ever exports as
/// a copy, and `Catalogue::add_file` only ever imports as one — but it is the
/// difference between the two assertions and worth saying once.
#[tokio::test]
async fn an_exported_blob_is_a_copy_and_the_store_still_holds_it() {
    let dir = tempfile::TempDir::new().unwrap();
    let store = FsStore::load(dir.path().join("blobs")).await.unwrap();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);

    let bytes = vec![b'x'; 1 << 20];
    let hash = store.add_bytes(bytes.clone()).await.unwrap().hash;
    let hash = ContentHash::from_bytes(*hash.as_bytes());
    assert!(blobs.has(hash).await.unwrap(), "just added");

    let target = dir.path().join("chapter-1.mp3");
    blobs.export(hash, &target).await.unwrap();

    assert_eq!(std::fs::read(&target).unwrap(), bytes);
    std::fs::remove_file(&target).unwrap();
    assert!(
        blobs.has(hash).await.unwrap(),
        "the export was a copy, so deleting it must not unmake this node a holder"
    );
    assert_eq!(
        store.get_bytes(to_blobs(hash)).await.unwrap().as_ref(),
        bytes,
        "and the store must still be able to hand those bytes to a peer"
    );

    store.shutdown().await.unwrap();
}

/// What is in `dir`, by name, sorted: what an export must leave as it found,
/// plus its target.
fn names_in(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// A node that died mid-export leaves its staging behind (6d-1). That cannot
/// be told from another export still running, so the next export of the same
/// file stages beside it, installs, and leaves it as it found it.
///
/// The crash itself cannot be staged here; what can be is its residue.
/// **Mutation check:** staging in one fixed `.distlib-export-crashed.partial`
/// directory reuses the residue and fails the last assertion.
#[tokio::test]
async fn an_export_leaves_staging_left_by_a_crash_alone() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let hash = added(&store, b"the whole book").await;
    let dir = tempfile::TempDir::new().unwrap();
    let target = dir.path().join("dune.epub");
    let crashed = dir.path().join(".distlib-export-crashed.partial");
    std::fs::create_dir(&crashed).unwrap();
    std::fs::write(crashed.join("dune.epub"), b"the whole").unwrap();

    blobs.export(hash, &target).await.unwrap();

    assert_eq!(std::fs::read(&target).unwrap(), b"the whole book");
    assert_eq!(
        names_in(dir.path()),
        [".distlib-export-crashed.partial", "dune.epub"]
    );
    assert_eq!(
        std::fs::read(crashed.join("dune.epub")).unwrap(),
        b"the whole"
    );
}

/// A filename as long as the filesystem allows is still exported: staging's
/// own name does not grow with it. On Windows the whole path is past
/// MAX_PATH too, which tempfile's move reaches only from a verbatim path.
///
/// **Mutation check:** naming staging `.<name>.<random>.partial` fails it
/// with "File name too long"; on Windows CI, installing to `target` as given
/// failed it with "The system cannot find the path specified".
#[tokio::test]
async fn a_filename_at_the_length_limit_is_exported() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let hash = added(&store, b"the whole book").await;
    let dir = tempfile::TempDir::new().unwrap();
    let name = format!("{}.epub", "d".repeat(250));
    let target = dir.path().join(&name);

    blobs.export(hash, &target).await.unwrap();

    assert_eq!(names_in(dir.path()), [name]);
}

/// A file that appears at the target after the caller checked it is the
/// operator's (6d-1): the export fails saying so, the file keeps its bytes,
/// and no staging is left.
///
/// **Mutation check:** installing with `persist`, which replaces, fails the
/// first assertion.
#[tokio::test]
async fn a_file_that_appears_at_the_target_is_not_replaced() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let hash = added(&store, b"the whole book").await;
    let dir = tempfile::TempDir::new().unwrap();
    let target = dir.path().join("dune.epub");
    std::fs::write(&target, b"my own notes").unwrap();

    let refused = blobs.export(hash, &target).await.unwrap_err();

    assert!(
        matches!(&refused, NetError::TargetTaken { target: taken } if *taken == target),
        "{refused:?}"
    );
    assert_eq!(std::fs::read(&target).unwrap(), b"my own notes");
    assert_eq!(names_in(dir.path()), ["dune.epub"]);
}

/// **No more than two exports at once (6e-2).** Eight run together, each to
/// its own target; never more than two stage at a time, and every one
/// installs.
#[tokio::test(flavor = "multi_thread")]
async fn no_more_than_two_exports_run_at_once() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let mut hashes = Vec::new();
    for seed in 0..8 {
        hashes.push(added_bytes(&store, 8 << 20, seed).await);
    }
    let dir = tempfile::TempDir::new().unwrap();
    let staging_now = || {
        std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".distlib-export-")
            })
            .count()
    };

    let mut exports = tokio::task::JoinSet::new();
    for (index, hash) in hashes.into_iter().enumerate() {
        let (blobs, target) = (blobs.clone(), dir.path().join(format!("{index}.mkv")));
        exports.spawn(async move { blobs.export(hash, &target).await });
    }
    let mut most_at_once = 0;
    while !exports.is_empty() {
        most_at_once = most_at_once.max(staging_now());
        while let Some(exported) = exports.try_join_next() {
            exported.unwrap().unwrap();
        }
        tokio::task::yield_now().await;
    }

    assert!((1..=2).contains(&most_at_once), "{most_at_once} at once");
    assert_eq!(staging_now(), 0);
}

/// Exports racing to one target (6d-1): each stages on its own, exactly one
/// installs a whole copy of its blob, the rest fail as [`NetError::TargetTaken`],
/// and no staging is left.
///
/// **Mutation check:** installing with `persist`, which replaces, fails it:
/// every racer installs, each over the last.
#[tokio::test(flavor = "multi_thread")]
async fn exports_racing_to_one_target_install_one_whole_copy() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let mut hashes = Vec::new();
    for seed in 0..8 {
        hashes.push(added_bytes(&store, 1 << 20, seed).await);
    }
    let dir = tempfile::TempDir::new().unwrap();
    let target = dir.path().join("dune.epub");

    let mut exports = tokio::task::JoinSet::new();
    for hash in hashes {
        let (blobs, target) = (blobs.clone(), target.clone());
        exports.spawn(async move { (hash, blobs.export(hash, &target).await) });
    }
    let (installed, results): (Vec<_>, Vec<_>) = exports
        .join_all()
        .await
        .into_iter()
        .partition(|(_, result)| result.is_ok());

    let installed: Vec<ContentHash> = installed.into_iter().map(|(hash, _)| hash).collect();
    assert_eq!(installed.len(), 1, "{results:?}");
    assert_eq!(results.len(), 7);
    assert!(
        results
            .iter()
            .all(|(_, result)| matches!(result, Err(NetError::TargetTaken { .. }))),
        "{results:?}"
    );
    let bytes = std::fs::read(&target).unwrap();
    assert_eq!(
        ContentHash::from_bytes(*blake3::hash(&bytes).as_bytes()),
        installed[0]
    );
    assert_eq!(names_in(dir.path()), ["dune.epub"]);
}

/// iroh-blobs exports without reading the store's file against its hash, so
/// a flipped byte would be handed over as the download (#225): the export
/// fails, says the stored copy is damaged, and leaves no file behind.
#[tokio::test]
async fn an_export_of_a_damaged_copy_fails_and_leaves_no_file() {
    let dir = tempfile::TempDir::new().unwrap();
    let store = FsStore::load(dir.path().join("blobs")).await.unwrap();
    let blobs = Blobs::new(&store, &endpoint(SecretKey::generate(), Vec::new()).await);
    // Over 16 KiB, so the bytes are a file and not inline.
    let mut bytes: Vec<u8> = (0..64 * 1024u32).map(|n| (n % 251) as u8).collect();
    let hash = store.add_bytes(bytes.clone()).await.unwrap().hash;
    bytes[40_000] ^= 1;
    let data = dir
        .path()
        .join("blobs/data")
        .join(format!("{}.data", hash.to_hex()));
    std::fs::write(&data, &bytes).unwrap();
    let hash = ContentHash::from_bytes(*hash.as_bytes());

    let target = dir.path().join("dune.epub");
    let refused = blobs.export(hash, &target).await.unwrap_err();

    assert!(
        matches!(refused, NetError::DamagedCopy { hash: damaged } if damaged == hash),
        "{refused:?}"
    );
    assert!(refused.to_string().contains("damaged"), "{refused}");
    assert_eq!(
        names_in(dir.path()),
        ["blobs"],
        "nothing handed over or left beside it"
    );

    store.shutdown().await.unwrap();
}

/// An export whose store file is gone fails as a damaged copy (#310), so the
/// download hands it to repairs; the export's own error said nothing of the
/// copy.
///
/// **Mutation check:** without the look at the file, the export's own error
/// is answered.
#[tokio::test]
async fn an_export_of_a_copy_whose_file_is_gone_fails_as_a_damaged_copy() {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path().join("blobs");
    let store = FsStore::load(&root).await.unwrap();
    let blobs =
        Blobs::new(&store, &endpoint(SecretKey::generate(), Vec::new()).await).with_files_in(&root);
    let hash = store.add_bytes(book()).await.unwrap().hash;
    std::fs::remove_file(root.join("data").join(format!("{}.data", hash.to_hex()))).unwrap();
    let hash = ContentHash::from_bytes(*hash.as_bytes());
    assert!(!blobs.has_its_file(hash).await.unwrap());

    let refused = blobs
        .export(hash, &dir.path().join("dune.epub"))
        .await
        .unwrap_err();

    assert!(
        matches!(refused, NetError::DamagedCopy { hash: damaged } if damaged == hash),
        "{refused:?}"
    );
    store.shutdown().await.unwrap();
}

/// A store file cut short is not the copy's file (#310), though it is there:
/// a look at its size says so without reading it.
#[tokio::test]
async fn a_store_file_cut_short_is_not_its_copys_file() {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path().join("blobs");
    let store = FsStore::load(&root).await.unwrap();
    let blobs =
        Blobs::new(&store, &endpoint(SecretKey::generate(), Vec::new()).await).with_files_in(&root);
    let bytes = book();
    let hash = store.add_bytes(bytes.clone()).await.unwrap().hash;
    let data = root.join("data").join(format!("{}.data", hash.to_hex()));
    let hash = ContentHash::from_bytes(*hash.as_bytes());
    assert!(blobs.has_its_file(hash).await.unwrap());

    std::fs::write(&data, &bytes[..bytes.len() / 2]).unwrap();

    assert!(!blobs.has_its_file(hash).await.unwrap());
    store.shutdown().await.unwrap();
}

/// A hash the store has never seen is `has() == false` rather than an error,
/// and exporting it fails rather than writing an empty file.
///
/// Both halves matter to `library.download`: the first is how it decides
/// whether to go to the network at all, and the second is what stands between
/// a failed fetch and a plausible-looking file of the wrong length.
/// 64 KiB that are not all the same: over 16 KiB, so a file of its own.
fn book() -> Vec<u8> {
    (0..64 * 1024u32).map(|n| (n % 251) as u8).collect()
}

/// An fs store under `dir` holding `bytes`, with one byte of its file
/// flipped and a tail of junk after it: the store, the hash and the store's
/// file.
async fn damaged_store(
    dir: &std::path::Path,
    bytes: &[u8],
) -> (FsStore, ContentHash, std::path::PathBuf) {
    let root = dir.join("blobs");
    let store = FsStore::load(&root).await.unwrap();
    let hash = store.add_bytes(bytes.to_vec()).await.unwrap().hash;
    let data = root.join("data").join(format!("{}.data", hash.to_hex()));
    let mut damaged = bytes.to_vec();
    damaged[40_000] ^= 1;
    damaged.extend_from_slice(b"junk");
    std::fs::write(&data, &damaged).unwrap();
    (store, ContentHash::from_bytes(*hash.as_bytes()), data)
}

/// [`damaged_store`], and a [`Blobs`] on it that knows `providers`.
async fn damaged_copy(
    dir: &std::path::Path,
    bytes: &[u8],
    providers: &[(MemberId, &NodeAddr)],
) -> (Blobs, ContentHash, std::path::PathBuf) {
    let (store, hash, data) = damaged_store(dir, bytes).await;
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let book = AddressBook::install(&endpoint).unwrap();
    for (provider, addr) in providers {
        book.learn(*provider, addr);
    }
    let blobs = Blobs::new(&store, &endpoint).with_files_in(&dir.join("blobs"));
    (blobs, hash, data)
}

/// How many repair staging files are beside `data`.
fn staged(data: &std::path::Path) -> usize {
    std::fs::read_dir(data.parent().unwrap())
        .unwrap()
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".repair")
        })
        .count()
}

/// A damaged copy is put right from the first provider whose copy verifies:
/// one damaged as well is passed over, and the store's file is the blob
/// again, exported as it was added.
#[tokio::test]
async fn a_damaged_copy_is_repaired_from_a_provider_whose_copy_verifies() {
    let bytes = book();
    let bad_dir = tempfile::TempDir::new().unwrap();
    let (bad_store, _, _) = damaged_store(bad_dir.path(), &bytes).await;
    let (bad_id, bad_addr, bad_router, _) = serving_judged_by(&bad_store, None, Everyone).await;
    let good = MemStore::new();
    good.add_bytes(bytes.clone()).await.unwrap();
    let (good_id, good_addr, good_router) = serving(&good).await;

    let dir = tempfile::TempDir::new().unwrap();
    let providers = [(bad_id, &bad_addr), (good_id, &good_addr)];
    let (blobs, hash, data) = damaged_copy(dir.path(), &bytes, &providers).await;
    let target = dir.path().join("dune.epub");
    assert!(matches!(
        blobs.export(hash, &target).await,
        Err(NetError::DamagedCopy { .. })
    ));

    blobs.repair(hash, &[bad_id, good_id]).await.unwrap();

    assert_eq!(std::fs::read(&data).unwrap(), bytes);
    assert_eq!(staged(&data), 0, "nothing left staged");
    blobs.export(hash, &target).await.unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), bytes);
    bad_router.shutdown().await.unwrap();
    good_router.shutdown().await.unwrap();
}

/// No provider serves a copy that verifies: the repair fails, and the damaged
/// copy is left as it was, as it may be the only one there is.
#[tokio::test]
async fn a_repair_nobody_can_serve_fails_and_keeps_the_damaged_copy() {
    let bytes = book();
    let elsewhere = MemStore::new();
    let (other_id, other_addr, other_router) = serving(&elsewhere).await;
    let dir = tempfile::TempDir::new().unwrap();
    let (blobs, hash, data) = damaged_copy(dir.path(), &bytes, &[(other_id, &other_addr)]).await;
    let damaged = std::fs::read(&data).unwrap();

    let failed = blobs.repair(hash, &[other_id]).await.unwrap_err();

    assert!(matches!(failed, NetError::Repair { hash: failing, .. } if failing == hash));
    assert_eq!(std::fs::read(&data).unwrap(), damaged, "the copy is kept");
    assert_eq!(staged(&data), 0, "nothing left staged");
    other_router.shutdown().await.unwrap();
}

/// A repair writes the copy it fetches beside the store's file, and then the
/// file back to its size (#280): that is the room it needs, more when the file
/// is cut short or gone. A blob not here needs none.
#[tokio::test]
async fn a_repair_needs_room_for_its_copy_and_for_what_the_file_is_short_of() {
    let bytes = book();
    let size = bytes.len() as u64;
    let dir = tempfile::TempDir::new().unwrap();
    let (blobs, hash, data) = damaged_copy(dir.path(), &bytes, &[]).await;

    assert_eq!(blobs.room_to_repair(hash).await.unwrap(), size);
    let file = std::fs::OpenOptions::new().write(true).open(&data).unwrap();
    file.set_len(size / 4).unwrap();
    drop(file);
    assert_eq!(
        blobs.room_to_repair(hash).await.unwrap(),
        size + size - size / 4
    );
    std::fs::remove_file(&data).unwrap();
    assert_eq!(blobs.room_to_repair(hash).await.unwrap(), 2 * size);
    let absent = ContentHash::from_bytes([0xcd; 32]);
    assert_eq!(blobs.room_to_repair(absent).await.unwrap(), 0);
}

#[tokio::test]
async fn a_blob_that_is_not_here_is_neither_held_nor_exportable() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let hash = ContentHash::from_bytes([0xcd; 32]);

    assert!(!blobs.has(hash).await.unwrap());

    let dir = tempfile::TempDir::new().unwrap();
    let target = dir.path().join("nothing.epub");
    assert!(blobs.export(hash, &target).await.is_err());
    assert!(
        names_in(dir.path()).is_empty(),
        "a failed export must not leave a file somebody could mistake for the download"
    );
}

/// `Blobs::fetch` carries no deadline of its own — see its doc comment for
/// why — so this pins the other half of that decision: a provider that
/// cannot be reached is a fetch that fails, not one that hangs, and a caller
/// wrapping the call in its own `tokio::time::timeout` is a caller guarding
/// against something that can still happen, not the only thing standing
/// between a bad provider and a request that never returns.
#[tokio::test]
async fn fetching_from_an_unreachable_provider_fails_rather_than_hangs() {
    let stranger = MemberId::from(SecretKey::generate().public());
    let b_store = MemStore::new();
    let b_endpoint = endpoint(SecretKey::generate(), Vec::new()).await;

    // Not `Hash::EMPTY`: every store answers for the empty hash locally, with
    // no network call at all, which would pass this test without exercising
    // the failure path it exists to pin.
    let hash = ContentHash::from_bytes([0xab; 32]);

    // Nothing is ever written to an address book for `stranger`: iroh's own
    // resolution has nothing to go on, the same as a bare id nobody
    // announced.
    let blobs = Blobs::new(&b_store, &b_endpoint);
    let fetched = tokio::time::timeout(Duration::from_secs(10), blobs.fetch(hash, vec![stranger]))
        .await
        .expect("an unresolvable provider should fail quickly, not hang");

    assert!(fetched.is_err(), "nobody offered this content");
}

/// 3a-4's acceptance: a real fetch between two nodes says how far it has got,
/// and the last thing it says is the whole blob.
///
/// Big enough to arrive in more than one piece — a blob that fits in one
/// would report a single offset and prove nothing about progress. With one
/// provider there is no failover, so here the offsets do only climb.
#[tokio::test]
async fn a_fetch_reports_offsets_that_climb_to_the_blobs_size() {
    let a_secret = SecretKey::generate();
    let a_id = MemberId::from(a_secret.public());
    let a_store = MemStore::new();
    let a_endpoint = endpoint(a_secret, vec![iroh_blobs::ALPN.to_vec()]).await;
    let a_router = Router::builder(a_endpoint.clone())
        .accept(iroh_blobs::ALPN, BlobsProtocol::new(&a_store, None))
        .spawn();
    let a_addr = NodeAddr::default().with_direct(
        a_endpoint
            .bound_sockets()
            .into_iter()
            .next()
            .expect("a bound endpoint reports a socket"),
    );
    let size: u64 = 1024 * 1024;
    let bytes: Vec<u8> = (0..size).map(|n| (n % 251) as u8).collect();
    let hash = a_store.add_bytes(bytes).await.unwrap().hash;
    let hash = ContentHash::from_bytes(*hash.as_bytes());

    let b_store = MemStore::new();
    let b_endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    AddressBook::install(&b_endpoint)
        .unwrap()
        .learn(a_id, &a_addr);

    let mut offsets = Vec::new();
    Blobs::new(&b_store, &b_endpoint)
        .fetch_with_progress(hash, size, vec![a_id], |offset| offsets.push(offset))
        .await
        .unwrap();

    assert!(
        offsets.len() > 1,
        "a megabyte arrives in more than one piece; got {offsets:?}"
    );
    assert!(
        offsets.is_sorted(),
        "one provider, so nothing to restart from: {offsets:?}"
    );
    assert_eq!(
        offsets.last(),
        Some(&size),
        "the last offset is the whole blob"
    );

    let _ = a_router.shutdown().await;
}

/// The blob store answers a check while it runs, and once it has shut down
/// does not: what a store that failed for good looks like (6e-0).
#[tokio::test]
async fn a_blob_store_that_has_shut_down_does_not_answer() {
    let store = MemStore::new();
    let blobs = Blobs::new(&store, &endpoint(SecretKey::generate(), Vec::new()).await);
    blobs.check().await.unwrap();

    store.shutdown().await.unwrap();

    assert!(matches!(
        blobs.check().await,
        Err(NetError::NotAnswering { .. })
    ));
}

/// A blob larger than the size its fetch was given is stopped once past it,
/// and is not here whole.
#[tokio::test]
async fn a_fetch_past_the_declared_size_is_stopped() {
    let a_secret = SecretKey::generate();
    let a_id = MemberId::from(a_secret.public());
    let a_store = MemStore::new();
    let a_endpoint = endpoint(a_secret, vec![iroh_blobs::ALPN.to_vec()]).await;
    let a_router = Router::builder(a_endpoint.clone())
        .accept(iroh_blobs::ALPN, BlobsProtocol::new(&a_store, None))
        .spawn();
    let a_addr = NodeAddr::default().with_direct(
        a_endpoint
            .bound_sockets()
            .into_iter()
            .next()
            .expect("a bound endpoint reports a socket"),
    );
    let size: u64 = 1024 * 1024;
    let bytes: Vec<u8> = (0..size).map(|n| (n % 251) as u8).collect();
    let hash = a_store.add_bytes(bytes).await.unwrap().hash;
    let hash = ContentHash::from_bytes(*hash.as_bytes());

    let b_store = MemStore::new();
    let b_endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    AddressBook::install(&b_endpoint)
        .unwrap()
        .learn(a_id, &a_addr);
    let blobs = Blobs::new(&b_store, &b_endpoint);

    let fetched = blobs
        .fetch_with_progress(hash, size / 4, vec![a_id], |_| {})
        .await;

    assert!(
        matches!(fetched, Err(NetError::LargerThanDeclared { declared, .. }) if declared == size / 4),
        "{fetched:?}"
    );
    assert!(!blobs.has(hash).await.unwrap());

    let _ = a_router.shutdown().await;
}

/// The other half of the acceptance: a fetch nobody can serve ends, and ends
/// as a failure — the case where reimplementing the terminal rules could get
/// it wrong by treating "the stream stopped" as "the blob is here".
#[tokio::test]
async fn a_fetch_nobody_can_serve_reports_failure_not_success() {
    let stranger = MemberId::from(SecretKey::generate().public());
    let b_store = MemStore::new();
    let b_endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let hash = ContentHash::from_bytes([0xab; 32]);

    let mut offsets = Vec::new();
    let fetched = tokio::time::timeout(
        Duration::from_secs(10),
        Blobs::new(&b_store, &b_endpoint)
            .fetch_with_progress(hash, 1, vec![stranger], |offset| offsets.push(offset)),
    )
    .await
    .expect("an unresolvable provider should fail quickly, not hang");

    assert!(
        fetched.is_err(),
        "nobody offered this content, so it is not here"
    );
    assert!(offsets.is_empty(), "nothing arrived: {offsets:?}");
}

/// What a reason keeps is listed back from its tags, and a release takes away
/// that reason only.
#[tokio::test]
async fn a_released_reason_is_no_longer_listed_and_the_others_stay() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let item = ItemId::from_bytes([1; 32]);
    let (first, second) = (
        added(&store, b"first").await,
        added(&store, b"second").await,
    );
    for hash in [first, second] {
        blobs.keep(KeepReason::Custody, item, hash).await.unwrap();
    }
    blobs.keep(KeepReason::Cache, item, first).await.unwrap();

    blobs
        .release(KeepReason::Custody, item, first)
        .await
        .unwrap();

    assert_eq!(
        blobs.kept(KeepReason::Custody).await.unwrap(),
        [(item, second)]
    );
    assert_eq!(
        blobs.kept(KeepReason::Cache).await.unwrap(),
        [(item, first)]
    );
}

/// One item's tags are listed apart from another's.
#[tokio::test]
async fn what_is_kept_for_one_item_leaves_the_others_out() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let (one, other) = (ItemId::from_bytes([1; 32]), ItemId::from_bytes([2; 32]));
    let (first, second) = (
        added(&store, b"first").await,
        added(&store, b"second").await,
    );
    blobs.keep(KeepReason::Custody, one, first).await.unwrap();
    blobs
        .keep(KeepReason::Custody, other, second)
        .await
        .unwrap();

    assert_eq!(
        blobs.kept_for(KeepReason::Custody, one).await.unwrap(),
        [first]
    );
}

/// What is kept is counted by blob, under the strongest reason it is kept
/// for, and a blob tagged before any of it arrived counts nothing.
#[tokio::test]
async fn each_kept_blob_counts_once_under_its_strongest_reason() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let (one, other) = (ItemId::from_bytes([1; 32]), ItemId::from_bytes([2; 32]));
    let (first, second, third) = (
        added(&store, b"first").await,
        added(&store, b"second").await,
        added(&store, b"emergency").await,
    );
    let absent = ContentHash::from_bytes([9; 32]);
    blobs.keep(KeepReason::Own, one, first).await.unwrap();
    blobs.keep(KeepReason::Cache, other, first).await.unwrap();
    blobs.keep(KeepReason::Custody, one, second).await.unwrap();
    blobs
        .keep(KeepReason::Custody, other, second)
        .await
        .unwrap();
    blobs.keep(KeepReason::Cache, other, absent).await.unwrap();
    blobs.keep(KeepReason::Emergency, one, third).await.unwrap();
    blobs.keep(KeepReason::Cache, other, third).await.unwrap();

    assert_eq!(
        blobs.kept_blobs().await.unwrap().usage(),
        StorageUse {
            own_bytes: 5,
            custody_bytes: 6,
            emergency_bytes: 9,
            cache_bytes: 0,
        }
    );
}

fn own_bytes(own_bytes: u64) -> StorageUse {
    StorageUse {
        own_bytes,
        ..StorageUse::default()
    }
}

/// What [`Blobs::usage`] counts, once its first count is done.
async fn counted(blobs: &Blobs) -> StorageUse {
    blobs.usage().await.unwrap().expect("counted")
}

/// Nothing is counted until the first count, which takes in what was kept
/// before it. After it, keeps and releases update the count, and a tag set
/// behind `Blobs`' back is not seen.
#[tokio::test]
async fn the_count_follows_keeps_and_releases() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let item = ItemId::from_bytes([1; 32]);
    let (first, second, third) = (
        added(&store, b"first").await,
        added(&store, b"second").await,
        added(&store, b"third!").await,
    );
    blobs.keep(KeepReason::Own, item, first).await.unwrap();
    assert_eq!(blobs.usage().await.unwrap(), None, "not counted yet");

    blobs.count_kept().await.unwrap();
    assert_eq!(counted(&blobs).await, own_bytes(5));

    let behind = KeepReason::Own.tag(item, second);
    store.tags().set(&behind, to_blobs(second)).await.unwrap();
    assert_eq!(counted(&blobs).await, own_bytes(5), "set behind its back");

    blobs.keep(KeepReason::Own, item, third).await.unwrap();
    assert_eq!(counted(&blobs).await, own_bytes(11), "a keep");

    blobs.release(KeepReason::Own, item, first).await.unwrap();
    assert_eq!(counted(&blobs).await, own_bytes(6), "a release");
}

/// Keeps and releases made while the first count walks the store are all
/// in the count it ends with.
#[tokio::test]
async fn what_changes_while_the_first_count_runs_is_counted() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    let blob = added(&store, b"one blob").await;
    let items: Vec<ItemId> = (0..=255)
        .map(|byte| ItemId::from_bytes([byte; 32]))
        .collect();
    for &item in &items {
        blobs.keep(KeepReason::Cache, item, blob).await.unwrap();
    }

    let changing = tokio::spawn({
        let blobs = blobs.clone();
        let items = items.clone();
        async move {
            for &item in &items {
                blobs.keep(KeepReason::Own, item, blob).await.unwrap();
                blobs.release(KeepReason::Cache, item, blob).await.unwrap();
            }
        }
    });
    blobs.count_kept().await.unwrap();
    changing.await.unwrap();

    assert_eq!(counted(&blobs).await, own_bytes(8));
    assert_eq!(
        counted(&blobs).await,
        blobs.kept_blobs().await.unwrap().usage(),
        "as a fresh walk counts it"
    );
}

/// A keep and a release of one tag at once leave the count as the store
/// has it, whichever reached the store last.
#[tokio::test]
async fn a_keep_and_a_release_of_one_tag_at_once_count_as_the_store_has_it() {
    let store = MemStore::new();
    let endpoint = endpoint(SecretKey::generate(), Vec::new()).await;
    let blobs = Blobs::new(&store, &endpoint);
    blobs.count_kept().await.unwrap();
    let blob = added(&store, b"one blob").await;
    let item = ItemId::from_bytes([1; 32]);

    for _ in 0..200 {
        let (kept, released) = tokio::join!(
            tokio::spawn({
                let blobs = blobs.clone();
                async move { blobs.keep(KeepReason::Cache, item, blob).await }
            }),
            tokio::spawn({
                let blobs = blobs.clone();
                async move { blobs.release(KeepReason::Cache, item, blob).await }
            }),
        );
        kept.unwrap().unwrap();
        released.unwrap().unwrap();
        assert_eq!(
            counted(&blobs).await,
            blobs.kept_blobs().await.unwrap().usage()
        );
    }
}

/// A blob kept before its bytes arrived is counted once its fetch ends.
#[tokio::test]
async fn a_fetched_blob_is_counted_once_its_fetch_ends() {
    let store = MemStore::new();
    let hash = added(&store, b"a book on its way").await;
    let (id, addr, router) = serving(&store).await;
    let blobs = fetcher(id, &addr).await;
    blobs.count_kept().await.unwrap();
    let item = ItemId::from_bytes([1; 32]);
    blobs.keep(KeepReason::Own, item, hash).await.unwrap();
    assert_eq!(counted(&blobs).await, own_bytes(0));

    blobs.fetch(hash, vec![id]).await.unwrap();

    assert_eq!(counted(&blobs).await, own_bytes(17));
    let _ = router.shutdown().await;
}

/// A blob being fetched counts at its whole size once the store knows it,
/// before the fetch ends.
#[tokio::test]
async fn a_blob_being_fetched_is_counted_before_its_fetch_ends() {
    const SIZE: u64 = 256 * 1024;
    let store = MemStore::new();
    let hash = added_bytes(&store, SIZE, 0).await;
    let (id, addr, router) = serving(&store).await;
    // Eight seconds at this rate.
    let blobs = limited_fetcher(id, &addr, SIZE / 8).await;
    blobs.count_kept().await.unwrap();
    let item = ItemId::from_bytes([1; 32]);
    blobs.keep(KeepReason::Own, item, hash).await.unwrap();
    assert_eq!(counted(&blobs).await, own_bytes(0));

    let fetching = tokio::spawn({
        let blobs = blobs.clone();
        async move { blobs.fetch(hash, vec![id]).await }
    });
    tokio::time::timeout(Duration::from_secs(4), async {
        while counted(&blobs).await != own_bytes(SIZE) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("counted while it is still being fetched");

    assert!(!fetching.is_finished());
    fetching.abort();
    let _ = router.shutdown().await;
}

/// A fetch given up on still counts what it left in the store: its blob at
/// its whole size, as [`Blobs::kept_blobs`] has it.
#[tokio::test]
async fn a_fetch_given_up_on_is_counted() {
    const SIZE: u64 = 256 * 1024;
    let store = MemStore::new();
    let hash = added_bytes(&store, SIZE, 0).await;
    let (id, addr, router) = serving(&store).await;
    // Eight seconds at this rate.
    let blobs = limited_fetcher(id, &addr, SIZE / 8).await;
    blobs.count_kept().await.unwrap();
    let item = ItemId::from_bytes([1; 32]);
    blobs.keep(KeepReason::Own, item, hash).await.unwrap();

    let fetching = tokio::spawn({
        let blobs = blobs.clone();
        async move { blobs.fetch(hash, vec![id]).await }
    });
    tokio::time::timeout(Duration::from_secs(4), async {
        while blobs.kept_blobs().await.unwrap().usage() != own_bytes(SIZE) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("its size known while it is fetched");
    fetching.abort();
    let _ = fetching.await;

    tokio::time::timeout(Duration::from_secs(4), async {
        while counted(&blobs).await != own_bytes(SIZE) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("counted once given up on");
    let _ = router.shutdown().await;
}

/// A blob this node serves is told, so its items count as used.
#[tokio::test]
async fn a_served_blob_is_told() {
    let store = MemStore::new();
    let hash = added(&store, b"a book someone wants").await;
    let (id, addr, router, mut served) = serving_with(&store, None).await;

    fetcher(id, &addr)
        .await
        .fetch(hash, vec![id])
        .await
        .unwrap();

    assert_eq!(served.recv().await, Some(hash));
    let _ = router.shutdown().await;
}

/// A request the gate refuses is not served, nor told; the same requester is
/// served what the gate allows, and another member what it refused the first.
#[tokio::test]
async fn a_blob_the_gate_refuses_a_member_is_not_served_to_it() {
    let store = MemStore::new();
    let refused = added(&store, b"content for those who pledge").await;
    let allowed = added(&store, b"an entry anyone may read").await;
    let secret = SecretKey::generate();
    let member = MemberId::from(secret.public());
    let gate = AllBut {
        member,
        hash: refused,
    };
    let (id, addr, router, mut served) = serving_judged_by(&store, None, gate).await;

    let blobs = fetcher_as(secret, id, &addr).await;
    assert!(blobs.fetch(refused, vec![id]).await.is_err());
    blobs.fetch(allowed, vec![id]).await.unwrap();
    assert_eq!(
        served.recv().await,
        Some(allowed),
        "only what was served is told"
    );
    fetcher(id, &addr)
        .await
        .fetch(refused, vec![id])
        .await
        .unwrap();
    assert_eq!(served.recv().await, Some(refused));

    let _ = router.shutdown().await;
}

/// A request for many blobs at once is judged like one for each: refused
/// whole if any is refused, so it is no way around the gate.
#[tokio::test]
async fn a_request_for_many_blobs_is_refused_if_the_gate_refuses_one() {
    let store = MemStore::new();
    let refused = added(&store, b"content for those who pledge").await;
    let allowed = added(&store, b"an entry anyone may read").await;
    let secret = SecretKey::generate();
    let member = MemberId::from(secret.public());
    let gate = AllBut {
        member,
        hash: refused,
    };
    let (id, addr, router, _served) = serving_judged_by(&store, None, gate).await;
    let endpoint = endpoint(secret, Vec::new()).await;
    AddressBook::install(&endpoint).unwrap().learn(id, &addr);
    let get_many = async |hashes: &[ContentHash]| {
        let connection = endpoint
            .connect(PublicKey::from(id), iroh_blobs::ALPN)
            .await
            .unwrap();
        let request = hashes
            .iter()
            .fold(GetManyRequest::builder(), |request, hash| {
                request.hash(to_blobs(*hash), ChunkRanges::all())
            })
            .build();
        MemStore::new()
            .remote()
            .execute_get_many(connection, request)
            .await
    };

    assert!(get_many(&[allowed, refused]).await.is_err());
    get_many(&[allowed]).await.unwrap();

    let _ = router.shutdown().await;
}

/// Phase 5's D11: a held blob's chunk passes, one the member does not have
/// fails, and a member nobody can reach is unreachable rather than failed.
#[tokio::test]
async fn a_probe_passes_for_a_held_chunk_and_fails_for_a_missing_one() {
    let a_store = MemStore::new();
    let held = added_bytes(&a_store, 5_000, 1).await;
    let (a_id, a_addr, a_router) = serving(&a_store).await;
    let prober = fetcher(a_id, &a_addr).await;
    let within = Duration::from_secs(10);

    assert_eq!(prober.probe(a_id, held, 4, within).await, Probed::Passed);
    let missing = ContentHash::from_bytes([0xab; 32]);
    assert_eq!(prober.probe(a_id, missing, 0, within).await, Probed::Failed);
    let stranger = MemberId::from(SecretKey::generate().public());
    assert_eq!(
        prober
            .probe(stranger, held, 0, Duration::from_secs(2))
            .await,
        Probed::Unreachable
    );

    a_router.shutdown().await.unwrap();
}

/// A member whose bytes changed underneath its store, which still calls the
/// blob complete: the chunk fails verification, and passes again once the
/// bytes are back. Over 16 KiB, so the bytes are a file and not inline.
#[tokio::test]
async fn a_probe_fails_once_the_bytes_on_disk_are_not_the_blob() {
    let dir = tempfile::TempDir::new().unwrap();
    let a_store = FsStore::load(dir.path().join("blobs")).await.unwrap();
    let bytes: Vec<u8> = (0..64 * 1024u32).map(|n| (n % 251) as u8).collect();
    let hash = a_store.add_bytes(bytes.clone()).await.unwrap().hash;
    let held = ContentHash::from_bytes(*hash.as_bytes());
    let (a_id, a_addr, a_router, _served) = serving_judged_by(&a_store, None, Everyone).await;
    let prober = fetcher(a_id, &a_addr).await;
    let within = Duration::from_secs(10);
    assert_eq!(prober.probe(a_id, held, 10, within).await, Probed::Passed);

    let data = dir
        .path()
        .join("blobs/data")
        .join(format!("{}.data", hash.to_hex()));
    std::fs::write(&data, vec![0; bytes.len()]).unwrap();
    assert_eq!(prober.probe(a_id, held, 10, within).await, Probed::Failed);
    std::fs::write(&data, &bytes).unwrap();
    assert_eq!(prober.probe(a_id, held, 10, within).await, Probed::Passed);

    a_router.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_held_blob_has_its_chunks_counted_and_a_missing_one_none() {
    let store = MemStore::new();
    let blobs = Blobs::new(&store, &endpoint(SecretKey::generate(), Vec::new()).await);
    let one = added_bytes(&store, 1, 1).await;
    let exact = added_bytes(&store, 2048, 2).await;
    let past = added_bytes(&store, 2049, 3).await;
    let empty = added_bytes(&store, 0, 0).await;
    // Still one to probe: a probe has to pick one.
    assert_eq!(blobs.chunks(empty).await.unwrap(), Some(1));
    assert_eq!(blobs.chunks(one).await.unwrap(), Some(1));
    assert_eq!(blobs.chunks(exact).await.unwrap(), Some(2));
    assert_eq!(blobs.chunks(past).await.unwrap(), Some(3));
    let missing = ContentHash::from_bytes([0xab; 32]);
    assert_eq!(blobs.chunks(missing).await.unwrap(), None);
}
