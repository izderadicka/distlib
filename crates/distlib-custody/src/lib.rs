//! This node's custody (phase 5's D1, D4, D9): which items it keeps for the
//! group, recomputed in the background once the membership has settled.
//!
//! Nothing here is stored: custody is a function of the log's members and
//! pledges and the catalogue's items, computed again at every start.

mod checks;
mod coverage;
mod damage;
mod emergency;
mod failed_copies;
mod pins;
mod probes;
mod repairs;
mod retry;
mod service;
mod serving;
mod settling;
mod storage;
mod suspects;
mod view;

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, PoisonError},
};

use distlib_consensus::MembershipState;
use distlib_core::{CustodyGroup, CustodyItem, Event, ItemId, MemberId};
use distlib_store::Store;
use tokio::{
    sync::{broadcast, watch},
    task::JoinHandle,
    time::Instant,
};
use tracing::Instrument as _;

pub use checks::{CheckSources, CheckStatus, Checks};
pub use coverage::{COVERAGE_EVERY, Coverage, CoverageSources, MemberCoverage};
pub use damage::DamageRecord;
pub use pins::{PinCounts, PinManager, PinSources};
pub use probes::{PROBE_WITHIN, ProbeCounts, ProbeError, ProbeSources, Probes};
pub use repairs::{RepairCounts, RepairSources, Repairs, withhold_recorded_damage};
use service::Published;
pub use serving::PledgedOnly;
pub use storage::{FreeSpace, Reservation, Room, Storage, StorageError, StorageSources};
pub use suspects::{RED_FROM_PROBERS, Suspect, evidence_reason, suspects};
pub use view::CustodyStatus;
use view::CustodyView;

/// What custody is computed from.
#[derive(Debug)]
pub struct CustodySources {
    pub membership: watch::Receiver<MembershipState>,
    /// The items, with their creator and size.
    pub store: Store,
    /// Where items added or changed are announced.
    pub events: broadcast::Receiver<Event>,
    /// Changes with each replay of the read model, which announces nothing.
    pub replays: watch::Receiver<()>,
}

/// This node's custody, kept up to date by a background task.
#[derive(Debug, Clone)]
pub struct Custody {
    inner: Arc<Inner>,
}

/// A change to which items this node keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CustodyChange {
    /// A whole pass: read [`Custody::my_items`] again.
    Recomputed,
    /// One item added or changed, and whether this node keeps it.
    Item { item: ItemId, mine: bool },
}

/// How many changes may wait for a slow listener before it has to read every
/// item again.
const CHANGES_WAITING: usize = 1024;

#[derive(Debug)]
struct Inner {
    /// `None` until the first pass after the group is known.
    view: watch::Receiver<Option<CustodyView>>,
    changes: broadcast::Sender<CustodyChange>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(task) = self.task.get_mut().unwrap_or_else(PoisonError::into_inner) {
            task.abort();
        }
    }
}

impl Custody {
    /// Starts following `me`'s custody.
    pub fn start(me: MemberId, sources: CustodySources) -> Self {
        let (view_tx, view) = watch::channel(None);
        let (changes, _) = broadcast::channel(CHANGES_WAITING);
        let published = Published {
            view: view_tx,
            changes: changes.clone(),
        };
        let task = tokio::spawn(service::run(me, sources, published).in_current_span());
        Self {
            inner: Arc::new(Inner {
                view,
                changes,
                task: Mutex::new(Some(task)),
            }),
        }
    }

    /// `item`'s custodians, highest score first, under the settled
    /// membership. `None` until custody has been computed.
    pub fn custodians(&self, item: &CustodyItem) -> Option<Vec<MemberId>> {
        self.inner
            .view
            .borrow()
            .as_ref()
            .map(|view| view.custodians(item))
    }

    /// The items this node keeps. `None` until custody has been computed.
    pub(crate) fn my_items(&self) -> Option<HashSet<ItemId>> {
        self.inner.view.borrow().as_ref().map(CustodyView::my_items)
    }

    /// Whether this node keeps `item`. `false` until custody has been
    /// computed.
    pub(crate) fn keeps(&self, item: ItemId) -> bool {
        self.inner
            .view
            .borrow()
            .as_ref()
            .is_some_and(|view| view.is_mine(item))
    }

    /// The settled group, and each of `items` that custody knows, as it sees
    /// it, with when its custodians were worked out. `None` until custody has
    /// been computed.
    pub(crate) fn assignments(
        &self,
        items: impl IntoIterator<Item = ItemId>,
    ) -> Option<(CustodyGroup, Vec<(CustodyItem, Instant)>)> {
        let view = self.inner.view.borrow();
        let view = view.as_ref()?;
        let assigned = items
            .into_iter()
            .filter_map(|item| view.assigned(item))
            .collect();
        Some((view.group().clone(), assigned))
    }

    /// The settled group. `None` until custody has been computed.
    pub fn group(&self) -> Option<CustodyGroup> {
        self.inner
            .view
            .borrow()
            .as_ref()
            .map(|view| view.group().clone())
    }

    /// Each change to which items this node keeps, from now on.
    pub(crate) fn changes(&self) -> broadcast::Receiver<CustodyChange> {
        self.inner.changes.subscribe()
    }

    /// This node's custody and the group's load. `None` until computed.
    pub fn status(&self) -> Option<CustodyStatus> {
        self.inner.view.borrow().as_ref().map(CustodyView::status)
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

#[cfg(test)]
mod tests {
    use distlib_core::WeightRule;

    use super::*;

    fn member(seed: u8) -> MemberId {
        MemberId::from(iroh::SecretKey::from_bytes(&[seed; 32]).public())
    }

    fn custody_with(view: Option<CustodyView>) -> Custody {
        Custody {
            inner: Arc::new(Inner {
                view: watch::channel(view).1,
                changes: broadcast::channel(1).0,
                task: Mutex::default(),
            }),
        }
    }

    #[test]
    fn this_node_keeps_only_its_own_items_once_custody_is_computed() {
        let (me, other) = (member(1), member(2));
        let rule = WeightRule {
            cap_bytes: 1_000,
            step_bytes: 1,
            min_bytes: 0,
        };
        // Two members: each is custodian of what the other added.
        let group = CustodyGroup::new(3, rule, [(me, 500), (other, 500)]);
        let item = |seed, creator| CustodyItem {
            item: ItemId::from_bytes([seed; 32]),
            creator,
            size_bytes: 10,
        };
        let view = CustodyView::compute(group, me, &[item(1, other), item(2, me)]);
        let (others, mine) = (ItemId::from_bytes([1; 32]), ItemId::from_bytes([2; 32]));
        assert!(
            view.is_mine(others) && !view.is_mine(mine),
            "the group as assumed"
        );

        let custody = custody_with(Some(view));
        assert!(custody.keeps(others));
        assert!(!custody.keeps(mine));
        assert!(
            !custody.keeps(ItemId::from_bytes([3; 32])),
            "not an item it knows"
        );
        assert!(
            !custody_with(None).keeps(others),
            "not before custody is computed"
        );
    }
}
