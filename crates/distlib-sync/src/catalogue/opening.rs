//! Opening the group's document, once there is a group.

use distlib_consensus::MembershipState;
use distlib_core::{GroupId, MemberId};
use distlib_net::Directory;
use iroh_blobs::api::{Store as BlobStore, downloader::Downloader};
use iroh_docs::{Capability, NamespaceSecret, api::Doc, protocol::Docs};
use tokio::sync::{mpsc, watch};
use tracing::Instrument as _;

use super::{
    fetching::{Fetching, MISSING_QUEUED, fetch_content_nobody_offered},
    peers::{Repairing, offer_peers_as_they_are_learned, sync_again_when_asked, sync_with},
};
use crate::changes::{Asks, Pump};

/// Domain tag for deriving the catalogue's document key, so it cannot collide
/// with a group id, an item id or any other BLAKE3 output in the system.
const CATALOGUE_TAG: &[u8] = b"distlib.catalogue.v1";

/// The document key every member of `group` computes for its catalogue.
///
/// **A wire fact, like the group id derivation it is built on.** Two nodes
/// that compute this differently do not fail: they open different documents,
/// sync nothing, and each sees an empty catalogue with no error anywhere. So
/// it is domain-separated, fixed, and pinned by a golden value in the tests.
pub fn catalogue_key(group: GroupId) -> NamespaceSecret {
    let mut hasher = blake3::Hasher::new();
    hasher.update(CATALOGUE_TAG);
    hasher.update(group.as_bytes());
    NamespaceSecret::from_bytes(hasher.finalize().as_bytes())
}

/// What opening the catalogue needs, gathered rather than passed one by one.
///
/// Seven values, and the two loops the task ends in want overlapping subsets of
/// them — which is the case the house rule on parameter counts names.
pub(super) struct Opening {
    pub(super) docs: Docs,
    pub(super) blobs: BlobStore,
    pub(super) downloader: Downloader,
    pub(super) membership: watch::Receiver<MembershipState>,
    pub(super) me: MemberId,
    pub(super) opened: watch::Sender<Option<Doc>>,
    pub(super) pump: Pump,
    pub(super) directory: Directory,
}

/// Opens the catalogue once the log says which group this node is in, and
/// starts syncing it with the core group.
///
/// The same shape as the gossip task next door: the identity of the thing to
/// join comes from the log, so the task waits for one rather than every
/// caller having to order startup around it.
pub(super) async fn open_when_founded(opening: Opening) {
    let Opening {
        docs,
        blobs,
        downloader,
        mut membership,
        me,
        opened,
        pump,
        directory,
    } = opening;
    let learned = directory.learned();
    let (group, peers) = loop {
        let seen = membership.borrow_and_update().clone();
        if let Some(group) = seen.group_id() {
            break (group, sync_with(&seen, me, &directory));
        }
        if membership.changed().await.is_err() {
            return;
        }
    };

    let doc = match docs
        .import_namespace(Capability::Write(catalogue_key(group)))
        .await
    {
        Ok(doc) => doc,
        Err(error) => {
            tracing::error!(%error, %group, "could not open the catalogue");
            return;
        }
    };
    tracing::info!(%group, document = %doc.id(), "opened the catalogue");

    // Subscribed before syncing starts, so the first neighbours and rounds are
    // seen: iroh-docs reports them once and has no call to ask again. Without
    // it the read model has only what its first replay found, and the swarm's
    // state stays empty — worth saying, not worth stopping the catalogue for.
    let events = match doc.subscribe().await {
        Ok(events) => Some(events),
        Err(error) => {
            tracing::error!(%error, "could not watch the catalogue for changes; the read model will only have what the first replay found");
            None
        }
    };

    // The core group, because those are the members whose addresses the log
    // carries. Everyone else joins through the same gossip swarm iroh-docs
    // runs for the document, which is how a follower reaches another
    // follower without either being told where it is.
    if let Err(error) = doc.start_sync(peers).await {
        tracing::error!(%error, "could not start syncing the catalogue");
        return;
    }

    let _ = opened.send(Some(doc.clone()));

    // The peer set is not a one-off, and finding that out cost a day. A
    // document's peers are handed to gossip once, and **a peer that could not
    // be resolved at that moment is never retried** — iroh-docs has no timer
    // for it. At the moment a node opens its catalogue it knows where the core
    // group is and nowhere else, because a follower's address arrives later, by
    // announcement. So the followers named above were named and dropped.
    //
    // Offering the peer again once its address is learned is what closes that,
    // and `start_sync` is the only way to say it: it skips the open if the
    // document is already syncing and takes whatever peers it is given. What it
    // does *not* do is take only the new ones — it dials every peer in the list,
    // which is why what it is handed is kept narrow.
    //
    // All three arms run until shutdown, which only the re-offering one can
    // see: it holds `opened`, so when its receivers go it returns and the
    // others are dropped with it.
    let (sync_again, asked) = mpsc::unbounded_channel();
    let (missing, missed) = mpsc::channel(MISSING_QUEUED);
    let asks = Asks {
        sync_again,
        missing,
    };
    let news = pump.news();
    // A task of its own, which `Catalogue::shutdown` leaves running: it ends
    // when the document's events do, as the router closes the docs engine,
    // and so the reader's last batch has every change the document had
    // (6g-8b2). Nothing to read leaves the reader the content sweep's news.
    if let Some(events) = events {
        tokio::spawn(async move { pump.run(events, &asks).await }.in_current_span());
    }
    tokio::select! {
        () = offer_peers_as_they_are_learned(
            doc.clone(),
            membership.clone(),
            me,
            learned,
            opened,
            directory.clone(),
        ) => {}
        () = sync_again_when_asked(doc.clone(), asked) => {}
        () = fetch_content_nobody_offered(
            doc,
            Fetching { blobs, downloader, news },
            Repairing { membership, me, directory, missed },
        ) => {}
    }
}
