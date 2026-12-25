//! Whether this node has a Raft, asked when somebody needs one.
//!
//! A node's role changes while it runs, but iroh fixes the protocols a router
//! serves when it is built. So every node serves the consensus protocols, and
//! their handlers ask the seat whether there is a Raft behind them; an empty
//! seat refuses with a close code (P1-22).
//!
//! The seat is not a permission: whether a peer may speak to the Raft is
//! [`crate::raft::network::RaftProtocol`]'s to check.

use std::sync::{Arc, Mutex, MutexGuard};

use distlib_core::lock;
use openraft::Raft;

use crate::raft::types::TypeConfig;

/// The Raft this node votes with, if it votes.
///
/// Cheap to clone, and every clone sees the same seat — the shape
/// [`distlib_net::Connections`] and [`distlib_net::AddressBook`] already use,
/// for the same reason: the protocols are built before the answer is known and
/// must see it change.
#[derive(Clone, Default)]
pub(crate) struct Seat(Arc<Mutex<SeatState>>);

/// Whether a node votes, and why not when it does not.
#[derive(Default)]
enum SeatState {
    /// It does not vote: it never did, or it stood down once the log said so.
    #[default]
    Empty,
    Taken(Raft<TypeConfig>),
    /// It is shutting down. Not a retirement: whatever the log says of it,
    /// this node has not applied it (#208).
    Closed,
}

impl Seat {
    /// An empty seat: this node does not vote.
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    /// A seat already filled, for a node that starts up as a voter.
    pub(crate) fn holding(raft: Raft<TypeConfig>) -> Self {
        Self(Arc::new(Mutex::new(SeatState::Taken(raft))))
    }

    /// The Raft, cloned out: a handle is an `Arc` inside, and callers await on
    /// it, which a guard would not allow.
    pub(crate) fn raft(&self) -> Option<Raft<TypeConfig>> {
        match &*self.lock() {
            SeatState::Taken(raft) => Some(raft.clone()),
            SeatState::Empty | SeatState::Closed => None,
        }
    }

    /// Whether this node votes.
    pub(crate) fn is_taken(&self) -> bool {
        matches!(*self.lock(), SeatState::Taken(_))
    }

    /// Whether this node has stood down as a voter, which a leader may take
    /// as its retirement done: not while it shuts down (#208).
    pub(crate) fn has_retired(&self) -> bool {
        matches!(*self.lock(), SeatState::Empty)
    }

    /// Sits down: this node votes from now on.
    ///
    /// Replaces whatever was there, which is the only sane meaning: a seat is
    /// emptied by [`Self::vacate`] before it is filled again.
    pub(crate) fn take(&self, raft: Raft<TypeConfig>) {
        *self.lock() = SeatState::Taken(raft);
    }

    /// Stands up: this node stops voting, and hands back the Raft for the
    /// caller to shut down.
    ///
    /// Emptied first and shut down second: handlers read the seat per
    /// connection, and a Raft shut down while seated would answer with errors,
    /// which a peer takes for a broken voter rather than none.
    pub(crate) fn vacate(&self) -> Option<Raft<TypeConfig>> {
        self.replace(SeatState::Empty)
    }

    /// Closes the seat for a shutdown, handing back the Raft as
    /// [`Self::vacate`] does; but the node does not count as retired.
    pub(crate) fn close(&self) -> Option<Raft<TypeConfig>> {
        self.replace(SeatState::Closed)
    }

    fn replace(&self, state: SeatState) -> Option<Raft<TypeConfig>> {
        match std::mem::replace(&mut *self.lock(), state) {
            SeatState::Taken(raft) => Some(raft),
            SeatState::Empty | SeatState::Closed => None,
        }
    }

    /// A poison-tolerant lock.
    ///
    /// Nothing here panics while holding it: the guard covers a clone of an
    /// `Arc` and nothing else. A poisoned lock would mean an unrelated panic,
    /// and refusing to answer afterwards would turn that into a node that has
    /// silently stopped taking part in consensus.
    fn lock(&self) -> MutexGuard<'_, SeatState> {
        lock(&self.0)
    }
}

// `Raft` does not implement `Debug`, and `ProtocolHandler` requires it of the
// handlers that hold one of these. Whether the seat is taken is the whole of
// what is worth printing; the rest is Raft's own metrics.
impl std::fmt::Debug for Seat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Seat").field(&self.is_taken()).finish()
    }
}
