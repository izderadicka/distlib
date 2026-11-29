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
    sync::{mpsc, watch},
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
    found: mpsc::Sender<ContentHash>,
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

/// How many damaged copies may wait to be handed over; more are dropped, and
/// found again by the next look at them.
const FOUND_WAITING: usize = 64;

impl Repairs {
    /// Starts repairing what is handed over.
    pub fn start(sources: RepairSources) -> Self {
        let (found, found_rx) = mpsc::channel(FOUND_WAITING);
        let (counts_tx, counts) = watch::channel(RepairCounts::default());
        let task = tokio::spawn(run(sources, found_rx, counts_tx).in_current_span());
        Self {
            inner: Arc::new(Inner {
                found,
                counts,
                task: Mutex::new(Some(task)),
            }),
        }
    }

    /// Hands over this node's copy of `hash`, found damaged.
    pub fn damaged(&self, hash: ContentHash) {
        if self.inner.found.try_send(hash).is_err() {
            tracing::debug!(%hash, "too many damaged copies waiting; this one is left for the next look");
        }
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
    /// Withheld from what this node announces.
    items: Vec<ItemId>,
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

/// Repairs each copy handed over at once, and each that failed when its
/// retry is due.
async fn run(
    sources: RepairSources,
    mut found: mpsc::Receiver<ContentHash>,
    counts: watch::Sender<RepairCounts>,
) {
    let mut waiting: HashMap<ContentHash, Waiting> = HashMap::new();
    let mut repaired = 0;
    loop {
        let next_retry = waiting.values().map(|waiting| waiting.retry_at).min();
        let due = tokio::select! {
            hash = found.recv() => {
                let Some(hash) = hash else { return };
                if waiting.contains_key(&hash) { continue; }
                vec![(hash, Failures::default(), Vec::new())]
            }
            () = tokio::time::sleep_until(next_retry.unwrap_or_else(Instant::now)), if next_retry.is_some() => {
                let now = Instant::now();
                let due: Vec<ContentHash> = waiting
                    .iter()
                    .filter(|(_, waiting)| waiting.retry_at <= now)
                    .map(|(hash, _)| *hash)
                    .collect();
                due.into_iter()
                    .filter_map(|hash| {
                        waiting
                            .remove(&hash)
                            .map(|waiting| (hash, waiting.failures, waiting.items))
                    })
                    .collect()
            }
        };
        for (hash, failures, withheld) in due {
            match try_once(&sources, hash, withheld).await {
                Ok((tried, items)) => {
                    if matches!(tried, Tried::Repaired) {
                        repaired += 1;
                        tracing::info!(%hash, "a damaged copy was put right");
                    }
                    let still_withheld: BTreeSet<ItemId> = waiting
                        .values()
                        .flat_map(|waiting| waiting.items.iter().copied())
                        .collect();
                    let sound: Vec<ItemId> = items
                        .into_iter()
                        .filter(|item| !still_withheld.contains(item))
                        .collect();
                    sources.holdings.announce_again(&sound);
                }
                Err((error, items)) => {
                    let (failures, retry_at) = failures.one_more(Instant::now());
                    tracing::warn!(%hash, %error, "could not put a damaged copy right; it is kept, and tried again");
                    waiting.insert(
                        hash,
                        Waiting {
                            items,
                            failures,
                            retry_at,
                        },
                    );
                }
            }
        }
        counts.send_replace(RepairCounts {
            damaged: waiting.len(),
            repaired,
        });
    }
}

/// Withholds the items `hash` is a file of and repairs it from their holders
/// first: how it came out, with the items withheld for it — `withheld`, those
/// of the try before, until they are read again.
async fn try_once(
    sources: &RepairSources,
    hash: ContentHash,
    withheld: Vec<ItemId>,
) -> Result<(Tried, Vec<ItemId>), (RepairError, Vec<ItemId>)> {
    let kept = match sources.blobs.has(hash).await {
        Ok(kept) => kept,
        Err(error) => return Err((error.into(), withheld)),
    };
    if !kept {
        return Ok((Tried::Gone, withheld));
    }
    let items = match sources.store.items_of_file(hash).await {
        Ok(items) => items,
        Err(error) => return Err((error.into(), withheld)),
    };
    sources.holdings.withhold(&items);
    match sources
        .blobs
        .repair(hash, &providers(sources, &items))
        .await
    {
        Ok(()) => Ok((Tried::Repaired, items)),
        Err(error) => Err((error.into(), items)),
    }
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
