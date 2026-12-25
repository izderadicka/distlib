//! Proposing: signing an event against the membership as this node has it,
//! and getting it committed, as a voter or through one.

use std::time::Duration;

use distlib_core::{MemberId, RawMemberId};
use iroh::SecretKey;
use openraft::{
    Raft,
    error::{ClientWriteError, RaftError},
};

use super::{
    ELECTION_TIMEOUT_MAX, LEADERSHIP_TIMEOUT, MembershipNode, NodeError, Result, raft_failed,
};
use crate::{
    error::ConsensusError,
    event::{MembershipEvent, Timestamp},
    gossip,
    raft::{
        ProposeError, TypeConfig, core_group,
        follower::{self, SharedSources},
    },
    signed::SignedEvent,
};

impl MembershipNode {
    /// The Raft, or an error naming what this node is instead.
    pub(super) fn as_core(&self) -> Result<Raft<TypeConfig>> {
        self.raft().ok_or(NodeError::NotCore)
    }

    /// Signs `event` and commits it through Raft, by way of the leader if this
    /// node is not it (§4.3). Answers with the log index the entry was applied
    /// at, by which [`pending`](crate::MembershipState::pending) tells whether
    /// it still waits for approvals.
    ///
    /// Returns once the event is committed **and applied here**, so what the
    /// caller reads from [`Self::membership`] next includes it.
    ///
    /// Signed here rather than by the caller: a proposal is made against a
    /// particular membership
    /// ([`changed_at`](crate::MembershipState::changed_at)), and this node knows
    /// which one it has seen.
    pub async fn propose(&self, event: MembershipEvent, secret_key: &SecretKey) -> Result<u64> {
        let index = self.propose_and_retry(&event, secret_key).await?;
        // `changed_at` moves on every applied entry the fold accepts, and a
        // committed proposal is one it accepted, so this cannot wait on an
        // index that will never be reached here.
        self.catch_up_to(index)
            .await
            .map_err(|_| NodeError::NotYetApplied { index })?;
        Ok(index)
    }

    /// [`Self::propose_once`], once more after catching up if it was stale.
    async fn propose_and_retry(
        &self,
        event: &MembershipEvent,
        secret_key: &SecretKey,
    ) -> Result<u64> {
        match self.propose_once(event, secret_key).await {
            // Somebody else changed the membership meanwhile. Catch up first,
            // and then propose against what the group is: signing again with
            // the error's `current` would claim a view this node has not seen.
            Err(NodeError::Event(ConsensusError::StaleProposal { current, .. }))
                if sent_again_when_stale(event) =>
            {
                self.catch_up_to(current).await?;
                self.propose_once(event, secret_key).await
            }
            other => other,
        }
    }

    /// Waits until this node's membership has reached `changed_at`.
    ///
    /// Failing here is not `NoLeader`: a leader demonstrably exists, since one
    /// just refused the proposal for being stale. What failed is this node
    /// keeping up with it.
    async fn catch_up_to(&self, changed_at: u64) -> Result<()> {
        let mut memberships = self.subscribe();
        let behind = || NodeError::BehindTheGroup { changed_at };

        tokio::time::timeout(LEADERSHIP_TIMEOUT, async {
            while memberships.borrow_and_update().changed_at() < changed_at {
                // The state machine is gone — shutdown. Returning `Ok` here
                // would send `propose` into a second attempt that is certain to
                // be stale for exactly the same reason as the first.
                memberships.changed().await.map_err(|_| behind())?;
            }
            Ok(())
        })
        .await
        .map_err(|_| behind())?
    }

    /// One attempt: sign against the membership this node holds, and commit it.
    async fn propose_once(&self, event: &MembershipEvent, secret_key: &SecretKey) -> Result<u64> {
        // Before signing, so an oversized proposal is refused to the caller
        // who can still fix it rather than replicated to everyone who cannot.
        // See [`MembershipEvent::within_limits`].
        event.within_limits()?;

        let signed = SignedEvent::sign(
            secret_key,
            event.clone(),
            Timestamp::now(),
            self.membership().changed_at(),
        )?;

        // Read once, then acted on: a node promoted between these two lines
        // simply commits the next proposal the other way. Cloning the handle
        // out is also what keeps the seat's lock off an await.
        match self.seat.raft() {
            Some(raft) => self.commit_as_core(&raft, event, signed).await,
            None => self.commit_as_follower(&self.sources, signed).await,
        }
    }

    /// A follower's way to commit: hand it to a core node and let them.
    ///
    /// No leader hint to work from — a follower does not run Raft and so has no
    /// `ForwardToLeader` to be told — so it asks the core nodes it knows of,
    /// leader first, until one commits it. A core node that is not the leader
    /// hands it on to the leader it knows of, so any of them will do.
    async fn commit_as_follower(&self, sources: &SharedSources, event: SignedEvent) -> Result<u64> {
        let candidates = follower::read(sources).candidates(self.id);
        if candidates.is_empty() {
            return Err(NodeError::NoLeader);
        }

        let mut unreached = None;
        for (member, addr) in candidates {
            match self.memberlog.propose(member, &addr, event.clone()).await {
                Ok(index) => {
                    // The node that committed it holds it, so the follow loop
                    // has somewhere to fetch it from right now.
                    self.hints.send_replace(gossip::Hint::Reaches(index));
                    return Ok(index);
                }
                // The rules refused it. Every node reaches that verdict
                // identically, so asking somebody else cannot change it.
                Err(ProposeError::Rejected(error)) => return Err(NodeError::Event(error)),
                Err(error) => {
                    tracing::debug!(%member, %error, "a core node did not commit; trying another");
                    unreached = Some((member.into(), error));
                }
            }
        }

        Err(not_committed(unreached))
    }

    /// A voter's way to commit: through its own Raft, forwarding if it is not
    /// the leader.
    async fn commit_as_core(
        &self,
        raft: &Raft<TypeConfig>,
        event: &MembershipEvent,
        signed: SignedEvent,
    ) -> Result<u64> {
        let mut unreached = None;

        for _ in 0..PROPOSE_ATTEMPTS {
            // Each attempt: this node may have become the leader while waiting.
            core_group::raise_waits_for_voters(
                &raft.metrics().borrow(),
                &self.membership(),
                event,
            )?;
            let forward = match raft.client_write(signed.clone()).await {
                // Committed, which is not yet applied: `data` is the rules'
                // verdict, and an event they refuse is skipped (P1-8).
                Ok(written) => {
                    let index = written.log_id.index;
                    return written.data.map(|()| index).map_err(NodeError::Event);
                }
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(forward))) => forward,
                Err(other) => return Err(raft_failed(other)),
            };
            let (Some(leader), Some(addr)) = (forward.leader_id, forward.leader_node) else {
                wait_for_a_leader(raft).await?;
                continue;
            };
            match self
                .memberlog
                .propose_to_leader(leader, &addr, signed.clone())
                .await
            {
                Ok(index) => return Ok(index),
                // Every node reaches the rules' verdict identically, so asking
                // somebody else cannot change it.
                Err(ProposeError::Rejected(error)) => return Err(NodeError::Event(error)),
                // The leader may have lost the term before it was dialled, or
                // be dead.
                Err(error) => {
                    tracing::debug!(%error, "forwarding failed; waiting for the leadership to move");
                    wait_for_another_leader(raft, leader).await;
                    unreached = Some((leader, error));
                }
            }
        }
        Err(not_committed(unreached))
    }
}

/// How many times a proposal re-checks who the leader is before giving up.
///
/// More than one because the answer can change underneath: the leader named in
/// a `ForwardToLeader` may have lost the term by the time we dial it.
const PROPOSE_ATTEMPTS: usize = 3;

/// How long a proposal waits, after a forward failed, for this node to stop
/// naming the leader that did not answer.
///
/// Long enough to tell a dead leader from a live one: this voter's own election
/// timer fires within [`ELECTION_TIMEOUT_MAX`] of the last heartbeat, which
/// ends the wait at once. If it still names the same leader after that and a
/// second's slack, the leader is alive and is asked again.
const LEADER_CHANGE_WAIT: Duration = Duration::from_millis(ELECTION_TIMEOUT_MAX + 1_000);

/// Whether a proposal refused as stale is sent again, unchanged, once caught
/// up.
///
/// Not a core map, which would undo the change that made it stale (#154): its
/// caller reads the group again. Nor a protocol's support, since
/// [`announce_protocol_support`] looks at the caught-up log itself.
fn sent_again_when_stale(event: &MembershipEvent) -> bool {
    !matches!(
        event,
        MembershipEvent::CoreGroupChanged { .. } | MembershipEvent::ProtocolSupported { .. }
    )
}

/// How long [`announce_protocol_support`] waits after a proposal fails before
/// it looks again.
const ANNOUNCE_RETRY: Duration = Duration::from_secs(5);

/// Keeps this node's [`MembershipEvent::ProtocolSupported`] in the log at
/// `max`, the newest protocol its build speaks: proposes it whenever this node
/// is a member whose record says less (5d-7), so once per upgrade. Never below
/// the group's protocol, which the fold refuses (5d-8). Runs until cancelled.
///
/// A refused proposal is still an entry in the log, and every node refuses it
/// alike, so it is looked at again only when the membership changes. A failure
/// to reach the group is retried.
pub async fn announce_protocol_support(node: &MembershipNode, secret_key: &SecretKey, max: u32) {
    let me = MemberId::from(secret_key.public());
    let mut memberships = node.subscribe();
    loop {
        let says_less = {
            let membership = memberships.borrow_and_update();
            max >= membership.protocol()
                && membership
                    .member(&me)
                    .is_some_and(|record| record.protocol_max < max)
        };
        if says_less {
            let event = MembershipEvent::ProtocolSupported { member: me, max };
            match node.propose(event, secret_key).await {
                Ok(_) => continue,
                // Behind the group: catching up changes the membership, and
                // the record is looked at again then.
                Err(NodeError::Event(ConsensusError::StaleProposal { .. })) => {
                    tracing::debug!(
                        max,
                        "proposed against an old membership; looking again once caught up"
                    );
                }
                Err(NodeError::Event(refused)) => {
                    tracing::error!(%refused, max, "the group refused this node's protocol support; not saying it again until the membership changes");
                }
                Err(error) => {
                    tracing::warn!(%error, max, "could not say which protocols this node supports; trying again");
                    tokio::time::sleep(ANNOUNCE_RETRY).await;
                    continue;
                }
            }
        }
        if memberships.changed().await.is_err() {
            tracing::error!(
                "the membership is gone; this node no longer says which protocols it supports"
            );
            return;
        }
    }
}

/// Why no attempt committed a proposal: `unreached`, the last node that could
/// not be got to commit it, or nobody to ask at all.
fn not_committed(unreached: Option<(RawMemberId, ProposeError)>) -> NodeError {
    match unreached {
        Some((leader, source)) => NodeError::Forward { leader, source },
        None => NodeError::NoLeader,
    }
}

/// Waits for an election under way to name a leader.
async fn wait_for_a_leader(raft: &Raft<TypeConfig>) -> Result<()> {
    raft.wait(Some(LEADERSHIP_TIMEOUT))
        .metrics(
            |metrics| metrics.current_leader.is_some(),
            "a leader to emerge",
        )
        .await
        .map_err(raft_failed)?;
    Ok(())
}

/// Waits until this node's Raft no longer names `leader`, which did not
/// answer, or for [`LEADER_CHANGE_WAIT`].
///
/// Not a fixed delay: asked again at once, Raft names the same leader until
/// its replacement is elected, and each attempt against a dead one costs a
/// whole dial timeout.
async fn wait_for_another_leader(raft: &Raft<TypeConfig>, leader: RawMemberId) {
    // Timing out means the leader is alive and was only out of reach for a
    // moment: it is asked again.
    let _ = raft
        .wait(Some(LEADER_CHANGE_WAIT))
        .metrics(
            |metrics| metrics.current_leader != Some(leader),
            "a leader other than the one that did not answer",
        )
        .await;
}

#[cfg(test)]
mod stale_tests {
    use distlib_core::NodeAddr;

    use super::*;

    #[test]
    fn a_stale_core_map_is_not_sent_again_and_other_events_are() {
        let member = MemberId::from(SecretKey::generate().public());
        assert!(!sent_again_when_stale(&MembershipEvent::CoreGroupChanged {
            core: vec![(member, NodeAddr::default())],
        }));
        assert!(sent_again_when_stale(&MembershipEvent::PledgeChanged {
            member,
            pledge_bytes: 1,
        }));
    }
}
