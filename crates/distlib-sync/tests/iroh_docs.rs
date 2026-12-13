//! iroh-docs behaviour the catalogue relies on, pinned so that an upgrade
//! changing it fails here rather than in a live group.

#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

use std::time::Duration;

use iroh_docs::{Author, ContentStatus, InsertError, NamespaceSecret, PeerIdBytes, store::Store};

const PEER: PeerIdBytes = [3; 32];

/// **An older entry from a peer undoes a delete, never a newer value (C58).**
/// iroh-docs 0.101 deletes by writing an empty entry, and before taking a
/// peer's entry asks whether a newer one is already here, reading without
/// empty entries: it misses the delete, and the older entry replaces it. So
/// the catalogue clears an entry by writing a newer value instead.
///
/// The first half pins iroh-docs's bug: once it is fixed, it fails here, and
/// deleting is safe again.
#[tokio::test]
async fn an_older_entry_from_a_peer_undoes_a_delete_but_not_a_newer_value() {
    let mut store = Store::memory();
    let namespace = NamespaceSecret::from_bytes(&[1; 32]);
    let author = Author::from_bytes(&[2; 32]);
    let id = namespace.id();
    store.new_replica(namespace).unwrap();

    for key in [b"deleted".as_slice(), b"cleared"] {
        store
            .open_replica(&id)
            .unwrap()
            .hash_and_insert(key, &author, b"what a peer still has")
            .await
            .unwrap();
    }
    let older = |store: &mut Store, key: &[u8]| {
        store
            .get_exact(id, author.id(), key, false)
            .unwrap()
            .expect("written")
    };
    let (deleted_before, cleared_before) =
        (older(&mut store, b"deleted"), older(&mut store, b"cleared"));
    // Timestamps are in microseconds: the next write is strictly newer.
    tokio::time::sleep(Duration::from_millis(2)).await;

    let mut replica = store.open_replica(&id).unwrap();
    replica.delete_prefix(b"deleted", &author).await.unwrap();
    replica
        .insert_remote_entry(deleted_before.clone(), PEER, ContentStatus::Complete)
        .await
        .expect("iroh-docs takes the older entry over the delete");

    replica
        .hash_and_insert(b"cleared", &author, b"null")
        .await
        .unwrap();
    let refused = replica
        .insert_remote_entry(cleared_before, PEER, ContentStatus::Complete)
        .await;
    assert!(
        matches!(refused, Err(InsertError::NewerEntryExists)),
        "{refused:?}"
    );
    drop(replica);

    assert_eq!(
        store.get_exact(id, author.id(), b"deleted", false).unwrap(),
        Some(deleted_before),
        "the deleted entry is back"
    );
    let cleared = store
        .get_exact(id, author.id(), b"cleared", false)
        .unwrap()
        .unwrap();
    assert_eq!(
        *cleared.content_hash().as_bytes(),
        *blake3::hash(b"null").as_bytes()
    );
}

/// A docs node on loopback: blobs, gossip and docs behind one router, as the
/// catalogue runs them.
#[cfg(feature = "slow-tests")]
struct DocsNode {
    router: iroh::protocol::Router,
    docs: iroh_docs::protocol::Docs,
    _blobs: iroh_blobs::store::mem::MemStore,
}

#[cfg(feature = "slow-tests")]
impl DocsNode {
    async fn spawn() -> Self {
        use iroh::endpoint::{RelayMode, presets};
        let endpoint = iroh::Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .bind_addr(std::net::SocketAddr::from((
                std::net::Ipv4Addr::LOCALHOST,
                0,
            )))
            .unwrap()
            .bind()
            .await
            .unwrap();
        let blobs = iroh_blobs::store::mem::MemStore::new();
        let gossip = iroh_gossip::net::Gossip::builder().spawn(endpoint.clone());
        let docs = iroh_docs::protocol::Docs::memory()
            .spawn(endpoint.clone(), (*blobs).clone(), gossip.clone())
            .await
            .unwrap();
        let router = iroh::protocol::Router::builder(endpoint)
            .accept(
                iroh_blobs::ALPN,
                iroh_blobs::BlobsProtocol::new(&blobs, None),
            )
            .accept(iroh_docs::ALPN, docs.clone())
            .accept(iroh_gossip::ALPN, gossip)
            .spawn();
        Self {
            router,
            docs,
            _blobs: blobs,
        }
    }

    fn addr(&self) -> iroh::EndpointAddr {
        let endpoint = self.router.endpoint();
        iroh::EndpointAddr::new(endpoint.id()).with_addrs(
            endpoint
                .bound_sockets()
                .into_iter()
                .map(iroh::TransportAddr::Ip),
        )
    }
}

/// **A catch-up does not freeze the document store (#282).** iroh-docs 0.101's
/// sync actor hands every inserted entry to the live actor through a queue of
/// 1,024 and waits when it is full; the live actor, the only one draining it,
/// waits on the sync actor whenever it is asked to `start_sync`. A newcomer
/// catching up fills the queue, and the catalogue offers its peers again as it
/// learns them: each waits for the other, and every call to the store, the
/// watchdog's included, waits forever. `vendor/iroh-docs` unbounds the queue.
#[cfg(feature = "slow-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_catch_up_while_peers_are_offered_again_does_not_freeze_the_store() {
    const ENTRIES: usize = 5_000;
    const ANSWER_WITHIN: Duration = Duration::from_secs(10);
    let (old, new) = tokio::join!(DocsNode::spawn(), DocsNode::spawn());
    let namespace = NamespaceSecret::from_bytes(&[7; 32]);

    let author = old.docs.author_create().await.unwrap();
    let full = old
        .docs
        .import_namespace(iroh_docs::Capability::Write(namespace.clone()))
        .await
        .unwrap();
    for i in 0..ENTRIES {
        full.set_bytes(author, format!("key {i}"), format!("value {i}"))
            .await
            .unwrap();
    }
    // Only a document that is syncing accepts a peer's round.
    full.start_sync(Vec::new()).await.unwrap();

    let empty = new
        .docs
        .import_namespace(iroh_docs::Capability::Write(namespace))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        // As the catalogue does when it learns a peer's address.
        tokio::time::timeout(ANSWER_WITHIN, empty.start_sync(vec![old.addr()]))
            .await
            .expect("start_sync waited on a frozen store")
            .unwrap();
        let held = tokio::time::timeout(ANSWER_WITHIN, async {
            let entries = empty
                .get_many(iroh_docs::store::Query::all())
                .await
                .unwrap();
            futures_lite::StreamExt::count(&mut std::pin::pin!(entries)).await
        })
        .await
        .expect("the store stopped answering during the catch-up");
        if held == ENTRIES {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "caught up {held} of {ENTRIES} entries"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    new.router.shutdown().await.unwrap();
    old.router.shutdown().await.unwrap();
}
