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

    /// Commits a signed event through Raft, forwarding to the leader if needed.
    ///
    /// Only the leader can commit, and most nodes are not it: a member admitted
    /// to the core group later will be a follower, and so will a node that
    /// restarted while somebody else held the term. §4.3 has a member submit a
    /// proposal to *any* core node, so this hands it on rather than failing —
    /// openraft returns `ForwardToLeader` and expects the application to do the
    /// forwarding itself.
    ///
    /// Returns once the event is committed **and applied here**, so whatever
    /// the caller reads from [`Self::membership`] next already includes it.
    /// Committed alone was the leader's view: anywhere else the entry arrived
    /// with the next replication, and a caller asking at once whether its
    /// proposal was still pending found nothing under its index and reported a
    /// waiting expulsion as done (found by hand after phase 3).
    ///
    /// Signing happens here rather than in the caller because a proposal is
    /// made *against a particular membership* — see
    /// [`MembershipState::changed_at`] — and this node is the one that knows
    /// which membership it has seen. A caller handing in a pre-signed event
    /// would be stating a view it had no way to be sure of.
    /// Answers with the log index the entry was applied at.
    ///
    /// Which is what the proposer needs to say anything further about it. A
    /// change that took effect and one now waiting for approvals are both `Ok`
    /// — the entry committed and the fold accepted it either way — and the
    /// difference is a question about [`MembershipState::pending`], keyed by
    /// exactly this index.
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
            // Somebody else changed the membership between reading it and
            // committing this. Catch up to what the group actually is, then
            // propose against that.
            //
            // Deliberately not re-signing with the `current` from the error:
            // that would assert a view of the group this node has not seen,
            // which is the exact thing the check exists to prevent. Waiting
            // until we really hold it costs a replication round and keeps the
            // statement honest.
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
/// **Long enough to tell a dead leader from a live one, and no longer.** This
/// node is a voter, so if the leader is dead its own election timer fires at
/// most [`ELECTION_TIMEOUT_MAX`] after the last heartbeat, and from then on it
/// names nobody or somebody new — which ends the wait at once. Still naming
/// the same leader after that, plus a second's slack for a busy machine,
/// means the leader is alive and was only out of reach for a moment, so the
/// right thing is to ask it again rather than wait any longer.
///
/// The wait never slows down a failover: it only watches for one.
const LEADER_CHANGE_WAIT: Duration = Duration::from_millis(ELECTION_TIMEOUT_MAX + 1_000);

/// Whether a proposal refused as stale is sent again, unchanged, once caught up.
///
/// Not a core map: it is the whole core group as the caller read it before the
/// change that made it stale, so sending it again would undo that change
/// (#154). The caller reads the group again.
///
/// Nor a protocol's support: [`announce_protocol_support`] looks again at what
/// the caught-up log says, which may be that it was written already.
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
/// `max`, the newest protocol its build speaks: proposes it whenever this
/// node is a member whose record says less (5d-7). Runs until cancelled.
///
/// **Once per member per upgrade**, and never on a restart: the record says
/// `max` from then on. Only ever up, since writing less than the record would
/// be a downgrade, and never below the group's protocol, which the fold
/// refuses: a build below it is "upgrade required" (5d-8).
///
/// **A refused proposal is still an entry in the log**, so a refusal is not
/// retried on a timer — every node reaches the same verdict, and retrying
/// would add an entry every few seconds. It is looked at again when the
/// membership next changes. Only a failure to reach the group is retried.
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
