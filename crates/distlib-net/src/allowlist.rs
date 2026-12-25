//! Who this node is willing to talk to: configured before there is a group, and
//! from then on derived from the membership log.
//!
//! Behind a [`tokio::sync::watch`] channel, because expelling a member closes
//! the connections they have (§4.4), which takes being told of a change.

use std::collections::HashSet;

use distlib_core::MemberId;
use tokio::sync::watch;

/// The set of members this node will talk to. Every clone sees
/// [`AllowlistWriter`]'s updates at once.
///
/// **Never hold the `borrow()` guard across an `.await`**: it is a read lock on
/// the channel, and would stall a write.
#[derive(Debug, Clone)]
pub struct Allowlist {
    members: watch::Receiver<HashSet<MemberId>>,
    self_id: MemberId,
}

/// The write half. Whoever holds this decides membership.
#[derive(Debug)]
pub struct AllowlistWriter {
    members: watch::Sender<HashSet<MemberId>>,
}

/// Creates an allowlist containing `members`, readable by any number of clones.
///
/// The writer is returned separately so the authority over membership is
/// explicit: a component holding only an [`Allowlist`] can enforce the policy
/// but cannot change it.
pub fn allowlist(
    self_id: MemberId,
    members: impl IntoIterator<Item = MemberId>,
) -> (AllowlistWriter, Allowlist) {
    let (tx, rx) = watch::channel(members.into_iter().collect());
    (
        AllowlistWriter { members: tx },
        Allowlist {
            members: rx,
            self_id,
        },
    )
}

impl Allowlist {
    /// Whether `id` may connect to us, or we to it.
    ///
    /// This node is always allowed, whatever the set says. A node that could
    /// exclude itself would be unable to reach its own services, and during a
    /// phase 1 expulsion the removed node must still be able to observe the log
    /// entry that removed it.
    pub fn is_allowed(&self, id: &MemberId) -> bool {
        *id == self.self_id || self.members.borrow().contains(id)
    }

    /// How many members are listed. Does not count this node.
    pub fn len(&self) -> usize {
        self.members.borrow().len()
    }

    /// Whether no other member is listed.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Waits until the set changes, for closing the connections of whoever left
    /// it (§4.4). An error once the writer is gone: the set cannot change any
    /// more.
    pub async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.members.changed().await
    }
}

impl AllowlistWriter {
    /// Replaces the whole set.
    ///
    /// Wholesale replacement rather than add/remove because phase 1 projects
    /// the set from committed log state: the log is the truth, and applying a
    /// snapshot of it cannot drift the way a sequence of deltas can.
    pub fn replace(&self, members: impl IntoIterator<Item = MemberId>) {
        // `send_replace` rather than `send`: it cannot fail when every reader
        // has gone away, so there is no `Result` to discard. The previous set
        // is returned and dropped.
        self.members.send_replace(members.into_iter().collect());
    }
}
