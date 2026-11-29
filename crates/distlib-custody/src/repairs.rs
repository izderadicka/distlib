//! Damaged copies put right (6b-2, C41, #242's gate 1): a copy this node found
//! damaged is withheld from its heartbeat, so no other member counts it, and
//! repaired from the item's other holders. While none serves a copy that
//! verifies, it is kept and tried again on 5i-4's backoff.

use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex, PoisonError},
};

use distlib_consensus::MembershipState;
use distlib_core::{ContentHash, ItemId, MemberId};
use distlib_net::{Blobs, NetError};
use distlib_store::{Store, StoreError};
use distlib_sync::{Availability, Holdings, availability::ask_order};
use serde::Serialize;
use thiserror::Error;
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
    time::Instant,
};
use tracing::Instrument as _;

use crate::retry::Failures;

/// What repairs are made from.
pub struct RepairSources {
    pub me: MemberId,
    /// Who else to ask, after the item's holders.
    pub membership: watch::Receiver<MembershipState>,
    /// Which items a blob is a file of.
    pub store: Store,
    pub blobs: Blobs,
    /// Who holds each item, and who is online.
    pub availability: Availability,
    /// What this node announces: a damaged copy is withheld from it.
    pub holdings: Holdings,
}

/// Damaged copies, for `node.status`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct RepairCounts {
    /// Found damaged and not put right yet.
    pub damaged: usize,
    /// Put right since this node started.
    pub repaired: u64,
}

/// This node's repairs, made by a background task.
#[derive(Debug, Clone)]
pub struct Repairs {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    found: Arc<Found>,
    /// Which items a damaged blob is a file of, to withhold them at once.
    store: Store,
    holdings: Holdings,
    counts: watch::Receiver<RepairCounts>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(task) = self.task.get_mut().unwrap_or_else(PoisonError::into_inner) {
            task.abort();
        }
    }
}

/// Damaged copies handed over and not tried yet: each once, however often
/// it is found.
#[derive(Debug, Default)]
struct Found {
    hashes: Mutex<BTreeSet<ContentHash>>,
    added: Notify,
}

impl Found {
    fn take(&self) -> BTreeSet<ContentHash> {
        std::mem::take(&mut *self.hashes.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Repairs {
    /// Starts repairing what is handed over.
    pub fn start(sources: RepairSources) -> Self {
        let found = Arc::new(Found::default());
        let (counts_tx, counts) = watch::channel(RepairCounts::default());
        let (store, holdings) = (sources.store.clone(), sources.holdings.clone());
        let task = tokio::spawn(run(sources, Arc::clone(&found), counts_tx).in_current_span());
        Self {
            inner: Arc::new(Inner {
                found,
                store,
                holdings,
                counts,
                task: Mutex::new(Some(task)),
            }),
        }
    }

    /// Hands over this node's copy of `hash`, found damaged: the items it is
    /// a file of are withheld at once, and it is repaired in turn.
    pub async fn damaged(&self, hash: ContentHash) {
        let items = self
            .inner
            .store
            .items_of_file(hash)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(%hash, %error, "could not read which items a damaged file is of; each is withheld once held again");
                Vec::new()
            });
        self.inner.holdings.damaged(hash, &items);
        let found = &self.inner.found;
        found
            .hashes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(hash);
        found.added.notify_one();
    }

    /// The damaged copies, as last counted.
    pub fn counts(&self) -> RepairCounts {
        *self.inner.counts.borrow()
    }

    /// Stops the task. Dropping the last handle does the same.
    pub fn shutdown(&self) {
        let task = self
            .inner
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.abort();
        }
    }
}

/// A damaged copy not put right yet.
struct Waiting {
    failures: Failures,
    retry_at: Instant,
}

/// How one try came out.
enum Tried {
    Repaired,
    /// No longer kept here: nothing to put right.
    Gone,
}

#[derive(Debug, Error)]
enum RepairError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Blobs(#[from] NetError),
}

/// Repairs each copy handed over, one at a time, and each that failed when
/// its retry is due.
async fn run(sources: RepairSources, found: Arc<Found>, counts: watch::Sender<RepairCounts>) {
    let mut waiting: HashMap<ContentHash, Waiting> = HashMap::new();
    let mut repaired = 0;
    loop {
        let next_retry = waiting.values().map(|waiting| waiting.retry_at).min();
        tokio::select! {
            () = found.added.notified() => {}
            () = tokio::time::sleep_until(next_retry.unwrap_or_else(Instant::now)), if next_retry.is_some() => {}
        }
        let now = Instant::now();
        let due: Vec<ContentHash> = waiting
            .iter()
            .filter(|(_, waiting)| waiting.retry_at <= now)
            .map(|(hash, _)| *hash)
            .collect();
        let mut tries: Vec<(ContentHash, Failures)> = due
            .into_iter()
            .filter_map(|hash| {
                waiting
                    .remove(&hash)
                    .map(|waiting| (hash, waiting.failures))
            })
            .collect();
        // One found again while it waits keeps its place on the backoff.
        tries.extend(
            found
                .take()
                .into_iter()
                .filter(|hash| !waiting.contains_key(hash))
                .map(|hash| (hash, Failures::default())),
        );
        for (hash, failures) in tries {
            match try_once(&sources, hash).await {
                Ok(tried) => {
                    if matches!(tried, Tried::Repaired) {
                        repaired += 1;
                        tracing::info!(%hash, "a damaged copy was put right");
                    }
                    sources.holdings.repaired(hash);
                }
                Err(error) => {
                    let (failures, retry_at) = failures.one_more(Instant::now());
                    tracing::warn!(%hash, %error, "could not put a damaged copy right; it is kept, and tried again");
                    waiting.insert(hash, Waiting { failures, retry_at });
                }
            }
        }
        counts.send_replace(RepairCounts {
            damaged: waiting.len(),
            repaired,
        });
    }
}

/// Repairs `hash` from the holders of the items it is a file of first.
async fn try_once(sources: &RepairSources, hash: ContentHash) -> Result<Tried, RepairError> {
    if !sources.blobs.has(hash).await? {
        return Ok(Tried::Gone);
    }
    let items = sources.store.items_of_file(hash).await?;
    sources
        .blobs
        .repair(hash, &providers(sources, &items))
        .await?;
    Ok(Tried::Repaired)
}

/// Every other member, the holders of any of `items` first, in the order to
/// ask them.
fn providers(sources: &RepairSources, items: &[ItemId]) -> Vec<MemberId> {
    let holders: Vec<MemberId> = items
        .iter()
        .flat_map(|item| sources.availability.holders(item))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let online = sources.availability.online().borrow().clone();
    let members: Vec<MemberId> = sources
        .membership
        .borrow()
        .members()
        .map(|record| record.member_id)
        .filter(|member| *member != sources.me)
        .collect();
    ask_order(&holders, &online, members)
}
