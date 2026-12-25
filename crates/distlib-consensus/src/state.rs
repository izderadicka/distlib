//! The projection: committed events folded into who the group currently is.
//!
//! A pure function of the log, which knows nothing of Raft, storage or the
//! network. What a node enforces, the allowlist, the pledges and the Raft
//! voters, is derived from it.
//!
//! Ordered collections throughout, since iteration order is part of what nodes
//! snapshot and compare.

use std::collections::{BTreeMap, BTreeSet};

use distlib_core::{GroupId, GroupSettings, MemberId, NodeAddr};
use serde::{Deserialize, Serialize};

use crate::{
    error::{ConsensusError, Result},
    event::{MemberProfile, MembershipEvent, check_founders, check_settings},
    signed::SignedEvent,
};

/// The group protocol every group is founded at, and what a member supports
/// until it says otherwise: every build speaks it (5d-7).
pub const FIRST_PROTOCOL: u32 = 1;

/// The newest group protocol this build speaks (5d-7).
pub const PROTOCOL_MAX: u32 = 1;

/// What is known about one member: who they are, and what they pledge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberRecord {
    /// The member's identity, and the key their connections are authenticated by.
    pub member_id: MemberId,

    /// Display name. Metadata, not identity — two members may share one.
    pub display_name: String,

    /// Storage this member commits to providing, 0 until it pledges.
    ///
    /// Lives in the log rather than in gossip because custodian assignment
    /// (§5.5) requires every peer to agree on identical weights; a value that
    /// drifted between peers would give them different custodians for the same
    /// item.
    pub pledge_bytes: u64,

    /// The newest group protocol this member's build speaks, as it last said
    /// in [`MembershipEvent::ProtocolSupported`]; [`FIRST_PROTOCOL`] until
    /// then.
    pub protocol_max: u32,
}

impl MemberRecord {
    /// `profile`'s record, pledging `pledge_bytes` and supporting protocols up
    /// to `protocol_max`.
    fn of(profile: &MemberProfile, pledge_bytes: u64, protocol_max: u32) -> Self {
        Self {
            member_id: profile.member_id,
            display_name: profile.display_name.clone(),
            pledge_bytes,
            protocol_max,
        }
    }
}

/// Who the group is, as of the events applied so far.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipState {
    group: Option<GroupId>,
    members: BTreeMap<MemberId, MemberRecord>,
    /// The Raft voters, each with the address the group records for it.
    ///
    /// A map rather than a set because the address belongs *to* the voter and
    /// nothing else in the log carries it. Keeping the two apart would be two
    /// values that have to agree, and the one thing this projection exists to
    /// prevent is two answers to the same question.
    core: BTreeMap<MemberId, NodeAddr>,
    /// Proposals waiting for approvals, by the log index they were made at.
    ///
    /// §4.4 step 1 lets any member submit a change and step 2 gives the
    /// decision to a quorum of core nodes. This is the gap between the two.
    /// Keyed by log index because that is what [`MembershipEvent::Approved`]
    /// names, and because it is already unique and already monotonic.
    pending: BTreeMap<u64, Proposal>,
    /// Log index of the last entry that changed this state.
    ///
    /// The log's own index rather than a counter of our own: one monotonic
    /// number, and one that means something to a reader. Only successful
    /// applies move it — not Raft's blank entries, and not refused proposals —
    /// so a leader election does not invalidate proposals in flight.
    changed_at: u64,
    /// What the group decided at founding; the defaults until then.
    ///
    /// Its `pending_expiry` is counted in log entries rather than in time
    /// because nothing verifies an entry's timestamp (P1-3): one member whose
    /// clock is a year fast would otherwise sweep every pending proposal.
    settings: GroupSettings,
    /// The group protocol: [`FIRST_PROTOCOL`] from founding, then whatever
    /// [`MembershipEvent::ProtocolRaised`] last made it; 0 before founding.
    protocol: u32,
}

/// A submitted change that has not yet collected the approvals it needs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal {
    event: MembershipEvent,
    proposer: MemberId,
    /// Who has approved so far, the proposer included when they were core.
    ///
    /// Not every one of these necessarily counts: the threshold is measured
    /// against the core group as it stands when an approval lands, and so are
    /// the approvals themselves — see `MembershipState::decided`.
    approvals: BTreeSet<MemberId>,
}

impl Proposal {
    /// What was proposed.
    pub fn event(&self) -> &MembershipEvent {
        &self.event
    }

    /// The member who submitted it.
    pub fn proposer(&self) -> MemberId {
        self.proposer
    }

    /// Who has approved it so far — everyone who ever did.
    ///
    /// Not all of these necessarily count: see
    /// [`MembershipState::approvals_counting`] for the ones that decide it.
    pub fn approvals(&self) -> impl Iterator<Item = MemberId> + '_ {
        self.approvals.iter().copied()
    }
}

/// The member an event is *about*, where their own approval must not count.
///
/// Expulsion only. Removing somebody is the one decision where the person
/// concerned is on the other side of it; a demotion they vote for is a
/// resignation, and an admission is not a vote about anyone already inside.
fn target(event: &MembershipEvent) -> Option<MemberId> {
    match event {
        MembershipEvent::MemberExpelled { member, .. } => Some(*member),
        _ => None,
    }
}

/// What an event is about, for deciding which pending proposals conflict with
/// it and which a change has made stale. Wider than [`target`]: an admission is
/// about somebody too, and the core group is a subject of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Subject {
    Member(MemberId),
    CoreGroup,
    Protocol,
}

fn subject(event: &MembershipEvent) -> Option<Subject> {
    match event {
        MembershipEvent::MemberAdded { member } => Some(Subject::Member(member.member_id)),
        MembershipEvent::MemberExpelled { member, .. } => Some(Subject::Member(*member)),
        MembershipEvent::CoreGroupChanged { .. } => Some(Subject::CoreGroup),
        MembershipEvent::ProtocolRaised { .. } => Some(Subject::Protocol),
        // A pledge or a protocol's support needs no approvals and so never
        // waits; founding, approvals and withdrawals are not proposals at all.
        _ => None,
    }
}

/// Whether the core group just enacted leaves `proposed` unsafe to approve.
///
/// A pending `CoreGroupChanged` carries the whole core group it wants (P1-23),
/// so approving it writes all of it. It is stale if it names a member the
/// change moved, at anything other than where the change put them: approving it
/// would revert the change.
///
/// A member it does not name is one it demotes, wherever they are now, so an
/// omission never makes it stale.
fn superseded_by(
    proposed: &[(MemberId, NodeAddr)],
    before: &BTreeMap<MemberId, NodeAddr>,
    now: &BTreeMap<MemberId, NodeAddr>,
) -> bool {
    let proposed: BTreeMap<_, _> = proposed.iter().map(|(id, addr)| (id, addr)).collect();
    before.keys().chain(now.keys()).any(|member| {
        before.get(member) != now.get(member)
            && proposed
                .get(member)
                .is_some_and(|wants| Some(*wants) != now.get(member))
    })
}

impl MembershipState {
    /// An empty state, before any event has been applied.
    pub fn new() -> Self {
        Self::default()
    }

    /// Verifies `signed` and folds it in, as the entry at `index`.
    ///
    /// Every rule is checked here and nowhere else, since this runs the same on
    /// every node: a check elsewhere could make two nodes disagree about
    /// whether an entry applied. All are checked before anything changes, so on
    /// error the state is as it was.
    pub fn apply(&mut self, index: u64, signed: &SignedEvent) -> Result<()> {
        // Reaching the event verifies it; there is no accessor that does not.
        let event = signed.event()?;
        let proposer = signed.proposer();

        // The membership this was proposed against must still be the current
        // one. This is what stops a node acting on a view of the group that has
        // moved on — a follower behind on the log finds out here, rather than
        // silently proposing against a group that no longer exists.
        if signed.changed_at() != self.changed_at {
            return Err(ConsensusError::StaleProposal {
                seen: signed.changed_at(),
                current: self.changed_at,
            });
        }

        match event {
            MembershipEvent::GroupFounded {
                group_id,
                founders,
                settings,
            } => {
                self.found(*group_id, founders, settings, proposer)?;
            }

            event => {
                // Everything other than founding requires an established group
                // and a proposer who is currently inside it. This is what keeps
                // the log closed: only members change the membership.
                let group_exists = self.group.is_some();
                if !group_exists {
                    return Err(ConsensusError::NotFounded);
                }
                if !self.members.contains_key(&proposer) {
                    return Err(ConsensusError::ProposerNotAMember { proposer });
                }
                self.authorise(proposer, event)?;
                match event {
                    MembershipEvent::Approved { proposal } => {
                        self.approve(index, *proposal, proposer)?
                    }
                    MembershipEvent::Withdrawn { proposal } => {
                        self.withdraw(*proposal, proposer)?
                    }
                    event => self.submit(index, proposer, event)?,
                }
            }
        }

        // Only a successful apply moves it, which is what makes it a usable
        // comparand for the next proposal.
        self.changed_at = index;

        // Then drop whatever the log has now left behind. After the dispatch
        // above rather than before it, so a refused entry changes nothing; the
        // consequence is that the last index at which a proposal can still be
        // approved is exactly `proposal + pending_expiry` — an approval landing
        // there is dispatched, and only then is the proposal swept.
        let expiry = self.settings.pending_expiry.get();
        self.pending
            .retain(|proposal, _| index.saturating_sub(*proposal) < expiry);
        Ok(())
    }

    /// Whether this proposer may submit this event.
    ///
    /// Any member may submit an admission or an expulsion (§4.4); how many
    /// approvals it takes is [`Self::approvals_needed`]'s. Others may not:
    ///
    /// * a pledge and a protocol support are their member's own; a pledge is
    ///   never below the group's minimum (D8), a support never below the
    ///   group's protocol;
    /// * a core group change comes from a core member: anybody else could
    ///   remove every voter but themselves;
    /// * only a core member approves;
    /// * a raise goes one step up, and only while the whole core supports it
    ///   (5d-7). Checked again on every approval, since a core member may have
    ///   been added meanwhile.
    fn authorise(&self, proposer: MemberId, event: &MembershipEvent) -> Result<()> {
        match event {
            MembershipEvent::PledgeChanged { member, .. } if *member != proposer => {
                Err(ConsensusError::PledgeNotOwn {
                    proposer,
                    member: *member,
                })
            }
            MembershipEvent::PledgeChanged { pledge_bytes, .. } => self.check_pledge(*pledge_bytes),
            MembershipEvent::CoreGroupChanged { .. } if !self.core.contains_key(&proposer) => {
                Err(ConsensusError::NotCoreMember { proposer })
            }
            MembershipEvent::Approved { .. } if !self.core.contains_key(&proposer) => {
                Err(ConsensusError::ApproverNotCore { approver: proposer })
            }
            MembershipEvent::ProtocolSupported { member, .. } if *member != proposer => {
                Err(ConsensusError::ProtocolSupportNotOwn {
                    proposer,
                    member: *member,
                })
            }
            MembershipEvent::ProtocolSupported { max, .. } if *max < self.protocol => {
                Err(ConsensusError::ProtocolSupportBelowGroup {
                    max: *max,
                    protocol: self.protocol,
                })
            }
            MembershipEvent::ProtocolRaised { to } if *to != self.protocol + 1 => {
                Err(ConsensusError::ProtocolNotNext {
                    to: *to,
                    protocol: self.protocol,
                })
            }
            MembershipEvent::ProtocolRaised { to } => self.core_supports(self.core.keys(), *to),
            _ => Ok(()),
        }
    }

    /// Refuses if any of `core` does not support `protocol`.
    fn core_supports<'a>(
        &self,
        mut core: impl Iterator<Item = &'a MemberId>,
        protocol: u32,
    ) -> Result<()> {
        match core.find(|member| !self.speaks(member, protocol)) {
            Some(member) => Err(ConsensusError::CoreLacksProtocol {
                member: *member,
                protocol,
            }),
            None => Ok(()),
        }
    }

    /// How many core approvals `event` needs before it takes effect: a majority
    /// of the voters to change who votes, one for everything else.
    ///
    /// Computed rather than configured: every node has to reach the same number
    /// from the log. Measured against the core group as it is now, not as it
    /// was when the proposal was made.
    pub fn approvals_needed(&self, event: &MembershipEvent) -> usize {
        match event {
            // A pledge is the member's own (P1-20). Nobody else has standing to
            // agree to it, so requiring an approval would mean requiring one
            // from a bystander.
            MembershipEvent::PledgeChanged { .. } => 0,
            // The same, for what the member's own build speaks.
            MembershipEvent::ProtocolSupported { .. } => 0,
            // What every node will speak from here on: as weighty as who votes.
            MembershipEvent::ProtocolRaised { .. } => self.core.len() / 2 + 1,
            event if self.changes_the_voters(event) => self.core.len() / 2 + 1,
            _ => 1,
        }
    }

    /// Whether `approvals` are enough for `event` to take effect, the only
    /// place this is decided.
    ///
    /// Measured against the core group as it is now, both how many are needed
    /// and which of those given count: an approval from somebody since demoted
    /// or expelled is not a voter's.
    fn decided(&self, event: &MembershipEvent, approvals: &BTreeSet<MemberId>) -> bool {
        self.counting(approvals).count() >= self.approvals_needed(event)
    }

    /// The approvals on `proposal` that count toward its threshold, as
    /// `decided` measures them: what an operator is shown has to be the
    /// same number. Always fewer than [`Self::approvals_needed`] while it is
    /// pending.
    pub fn approvals_counting<'a>(
        &'a self,
        proposal: &'a Proposal,
    ) -> impl Iterator<Item = MemberId> + 'a {
        self.counting(&proposal.approvals)
    }

    /// Those of `approvals` given by members who are core *now*.
    fn counting<'a>(
        &'a self,
        approvals: &'a BTreeSet<MemberId>,
    ) -> impl Iterator<Item = MemberId> + 'a {
        approvals
            .iter()
            .copied()
            .filter(move |member| self.is_core(member))
    }

    /// Whether `event` would move the set of Raft voters — as opposed to their
    /// addresses, or the membership around them.
    ///
    /// Symmetric: a core group that differs from the current one in *either*
    /// direction changes the voters.
    fn changes_the_voters(&self, event: &MembershipEvent) -> bool {
        match event {
            MembershipEvent::MemberExpelled { member, .. } => self.is_core(member),
            MembershipEvent::CoreGroupChanged { core } => {
                core.len() != self.core.len()
                    || core.iter().any(|(id, _)| !self.core.contains_key(id))
            }
            _ => false,
        }
    }

    /// Records a submitted change, and applies it at once if it arrives with
    /// every approval it needs.
    ///
    /// It arrives with at most one, its proposer's, which counts when they are
    /// a core member: so a core member's `distlib admit` is a single step.
    /// Anything that needs more waits in [`Self::pending`].
    fn submit(&mut self, index: u64, proposer: MemberId, event: &MembershipEvent) -> Result<()> {
        let mut approvals = BTreeSet::new();
        if self.is_core(&proposer) && target(event) != Some(proposer) {
            approvals.insert(proposer);
        }

        if self.decided(event, &approvals) {
            return self.enact(event);
        }

        // One waiting proposal per subject: two would split the approvals they
        // need, and neither might reach its threshold.
        //
        // Refused rather than superseded, since anybody could otherwise discard
        // the approvals a proposal has by proposing again. Its proposer clears
        // the slot with `Withdrawn`, or `pending_expiry` does.
        if let Some(proposed_about) = subject(event)
            && let Some((waiting, _)) = self.pending.iter().find(|(waiting, pending)| {
                !self.expired(**waiting, index) && subject(&pending.event) == Some(proposed_about)
            })
        {
            return Err(ConsensusError::AlreadyPending { proposal: *waiting });
        }

        self.pending.insert(
            index,
            Proposal {
                event: event.clone(),
                proposer,
                approvals,
            },
        );
        Ok(())
    }

    /// Records `approver`'s agreement, applying the proposal if that was the
    /// last approval it needed.
    fn approve(&mut self, index: u64, proposal: u64, approver: MemberId) -> Result<()> {
        // Taken out for the duration. Every path either applies it — in which
        // case it stops being pending — or puts it back exactly as it was,
        // which is what keeps [`Self::apply`]'s promise that a refused entry
        // changes nothing.
        let Some(mut entry) = self.pending.remove(&proposal) else {
            return Err(ConsensusError::UnknownProposal { proposal });
        };

        if let Err(error) = self.still_allowed(index, proposal, &entry, approver) {
            self.pending.insert(proposal, entry);
            return Err(error);
        }

        // Built beside the stored set, so the error path below puts back what
        // it took.
        //
        // A repeated approval is accepted: a shrinking core group lowers the
        // threshold under a waiting proposal, and only another approval has it
        // examined again.
        let mut approvals = entry.approvals.clone();
        approvals.insert(approver);

        if !self.decided(&entry.event, &approvals) {
            entry.approvals = approvals;
            self.pending.insert(proposal, entry);
            return Ok(());
        }

        match self.enact(&entry.event) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.pending.insert(proposal, entry);
                Err(error)
            }
        }
    }

    /// Takes back a proposal, for the member who made it.
    ///
    /// Authorised here rather than in [`Self::authorise`], which sees only the
    /// event: whose proposal it is needs the pending map.
    fn withdraw(&mut self, proposal: u64, member: MemberId) -> Result<()> {
        let Some(entry) = self.pending.get(&proposal) else {
            return Err(ConsensusError::UnknownProposal { proposal });
        };
        if entry.proposer != member {
            return Err(ConsensusError::NotTheProposer { member, proposal });
        }
        self.pending.remove(&proposal);
        Ok(())
    }

    /// Whether the proposal made at `proposal` is past its deadline at `index`.
    ///
    /// The sweep in [`Self::apply`] keeps the same deadline, but only a
    /// successful entry sweeps, so refused entries in between would otherwise
    /// leave an expired proposal in force.
    fn expired(&self, proposal: u64, index: u64) -> bool {
        index.saturating_sub(proposal) > self.settings.pending_expiry.get()
    }

    /// Whether the rules still allow `approver` to approve `entry`: the group
    /// may have moved since it was proposed. Its proposer must still be a
    /// member and still allowed to propose it, and it must not have
    /// [expired](Self::expired).
    fn still_allowed(
        &self,
        index: u64,
        proposal: u64,
        entry: &Proposal,
        approver: MemberId,
    ) -> Result<()> {
        if self.expired(proposal, index) {
            return Err(ConsensusError::ProposalExpired { proposal, index });
        }
        if target(&entry.event) == Some(approver) {
            return Err(ConsensusError::SelfApproval { member: approver });
        }
        if !self.members.contains_key(&entry.proposer) {
            return Err(ConsensusError::ProposerNotAMember {
                proposer: entry.proposer,
            });
        }
        self.authorise(entry.proposer, &entry.event)
    }

    /// Puts a decided change into the state, and drops the pending proposals it
    /// has made stale: those about a member whose membership just changed, and
    /// those for a core group that would revert this change, by
    /// [`superseded_by`].
    fn enact(&mut self, event: &MembershipEvent) -> Result<()> {
        // Kept across the change: what superseded a pending core map is the
        // difference between these two, not either one alone.
        let before = self.core.clone();
        self.apply_to_founded_group(event)?;

        let about = subject(event);
        let (core, mut dropped) = (&self.core, Vec::new());
        self.pending.retain(|index, pending| {
            let keep = match &pending.event {
                MembershipEvent::CoreGroupChanged { core: proposed } => {
                    !superseded_by(proposed, &before, core)
                }
                // Same subject: answering a question that has moved.
                other => subject(other) != about,
            };
            if !keep {
                dropped.push((*index, pending.proposer));
            }
            keep
        });
        for (proposal, proposer) in dropped {
            tracing::info!(
                proposal,
                %proposer,
                "the change just made supersedes a pending proposal; dropping it"
            );
        }
        Ok(())
    }

    /// The members this node will talk to — the derived allowlist.
    ///
    /// Shaped to feed `distlib_net::allowlist` directly.
    pub fn allowlist(&self) -> impl Iterator<Item = MemberId> + '_ {
        self.members.keys().copied()
    }

    /// The group's identity, once founded.
    pub fn group_id(&self) -> Option<GroupId> {
        self.group
    }

    /// What the group decided at founding; the defaults before it is founded.
    pub fn settings(&self) -> &GroupSettings {
        &self.settings
    }

    /// The current Raft voters, each with the address the group records for it.
    pub fn core(&self) -> &BTreeMap<MemberId, NodeAddr> {
        &self.core
    }

    /// Whether `member` is currently a Raft voter.
    pub fn is_core(&self, member: &MemberId) -> bool {
        self.core.contains_key(member)
    }

    /// How many further changes the proposal at `proposal` will still be
    /// waiting after.
    ///
    /// Zero means the next entry sweeps it. Deliberately a count of *changes*
    /// rather than of anything time-like: it only moves when the group commits
    /// something, so a proposal can sit at the same number for a month and then
    /// go in an afternoon. Anything displaying it should say so.
    pub fn expires_after(&self, proposal: u64) -> u64 {
        self.settings
            .pending_expiry
            .get()
            .saturating_sub(self.changed_at.saturating_sub(proposal) + 1)
    }

    /// Changes waiting for approvals, each with the log index that
    /// [`MembershipEvent::Approved`] names it by. Ordered by index, so the
    /// oldest is first.
    pub fn pending(&self) -> impl Iterator<Item = (u64, &Proposal)> + '_ {
        self.pending.iter().map(|(index, entry)| (*index, entry))
    }

    /// The log index this membership last changed at.
    ///
    /// What a proposal is made against: a proposer states the value they saw,
    /// and [`Self::apply`] refuses anything proposed against a superseded one.
    pub fn changed_at(&self) -> u64 {
        self.changed_at
    }

    /// The group protocol: what every node speaks, and what decides which
    /// rules the fold applies once a later one exists (5d-7). 0 before
    /// founding.
    pub fn protocol(&self) -> u32 {
        self.protocol
    }

    /// Refuses a pledge below the group's minimum (phase 5's D8): the fold's
    /// rule, for a caller to check before proposing too.
    pub fn check_pledge(&self, pledge_bytes: u64) -> Result<()> {
        let min_pledge_bytes = self.settings.min_pledge_bytes;
        if pledge_bytes < min_pledge_bytes {
            return Err(ConsensusError::PledgeBelowMinimum {
                pledge_bytes,
                min_pledge_bytes,
            });
        }
        Ok(())
    }

    /// Whether `member` is one whose build speaks group protocol `protocol`,
    /// as it last said in the log (5d-7).
    pub fn speaks(&self, member: &MemberId, protocol: u32) -> bool {
        self.members
            .get(member)
            .is_some_and(|record| record.protocol_max >= protocol)
    }

    /// The core members whose build does not speak `protocol` yet: what a
    /// raise to it waits for (5d-7).
    pub fn core_not_speaking(&self, protocol: u32) -> impl Iterator<Item = MemberId> + '_ {
        self.core
            .keys()
            .filter(move |member| !self.speaks(member, protocol))
            .copied()
    }

    /// Whether `member` currently belongs to the group.
    pub fn is_member(&self, member: &MemberId) -> bool {
        self.members.contains_key(member)
    }

    /// What is known about one member.
    pub fn member(&self, member: &MemberId) -> Option<&MemberRecord> {
        self.members.get(member)
    }

    /// Whether `member` is one and pledges at least the group's minimum: what
    /// it takes to download, and to be sent an item's content (phase 5's
    /// 5b-5b).
    pub fn pledges_the_minimum(&self, member: &MemberId) -> bool {
        self.member(member)
            .is_some_and(|record| record.pledge_bytes >= self.settings.min_pledge_bytes)
    }

    /// Every member, ordered by id.
    pub fn members(&self) -> impl Iterator<Item = &MemberRecord> + '_ {
        self.members.values()
    }

    /// How many members there are.
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Whether the group has no members — true only before founding.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    fn found(
        &mut self,
        group_id: GroupId,
        founders: &[(MemberProfile, NodeAddr)],
        settings: &GroupSettings,
        proposer: MemberId,
    ) -> Result<()> {
        if self.group.is_some() {
            return Err(ConsensusError::AlreadyFounded);
        }
        // Non-empty and duplicate-free, and settings that agree with each other.
        // Re-checked here rather than trusted from the constructor, because this
        // event may have arrived from another node.
        check_founders(founders)?;
        check_settings(settings)?;
        // A founder who is not in their own founding set would create a group
        // they are not a member of, and could never propose anything to it.
        if !founders
            .iter()
            .any(|(founder, _)| founder.member_id == proposer)
        {
            return Err(ConsensusError::FounderNotIncluded { proposer });
        }

        self.group = Some(group_id);
        self.settings = settings.clone();
        self.protocol = FIRST_PROTOCOL;
        self.members = founders
            .iter()
            .map(|(founder, _)| {
                (
                    founder.member_id,
                    MemberRecord::of(founder, 0, FIRST_PROTOCOL),
                )
            })
            .collect();
        // Founders are the initial voters, at the addresses they founded with;
        // `CoreGroupChanged` moves it from here.
        self.core = founders
            .iter()
            .map(|(founder, addr)| (founder.member_id, addr.clone()))
            .collect();
        Ok(())
    }

    fn apply_to_founded_group(&mut self, event: &MembershipEvent) -> Result<()> {
        match event {
            MembershipEvent::GroupFounded { .. } => Err(ConsensusError::AlreadyFounded),

            MembershipEvent::MemberAdded { member } => {
                // Inserted rather than refused when present: this is also how
                // an expelled member is admitted again, and how a name is
                // corrected.
                //
                // A present member keeps their pledge and protocol support,
                // which only they may set. One admitted again has no record,
                // and starts at zero and at the first protocol.
                let (pledge_bytes, protocol_max) = self
                    .members
                    .get(&member.member_id)
                    .map_or((0, FIRST_PROTOCOL), |had| {
                        (had.pledge_bytes, had.protocol_max)
                    });
                self.members.insert(
                    member.member_id,
                    MemberRecord::of(member, pledge_bytes, protocol_max),
                );
                Ok(())
            }

            MembershipEvent::MemberExpelled { member, .. } => {
                if self.members.remove(member).is_none() {
                    return Err(ConsensusError::UnknownMember { member: *member });
                }
                // A non-member cannot be a voter. Leaving them in `core` would
                // leave Raft expecting a vote from someone no longer allowed to
                // connect.
                self.core.remove(member);
                Ok(())
            }

            MembershipEvent::PledgeChanged {
                member,
                pledge_bytes,
            } => {
                let record = self
                    .members
                    .get_mut(member)
                    .ok_or(ConsensusError::UnknownMember { member: *member })?;
                record.pledge_bytes = *pledge_bytes;
                Ok(())
            }

            MembershipEvent::CoreGroupChanged { core } => {
                // Non-empty, and everybody named is a member. A group with no
                // voters can never commit anything again — including the event
                // that would restore its voters — and a voter who is not a
                // member is a vote Raft waits for and can never collect.
                if core.is_empty() || !core.iter().all(|(id, _)| self.members.contains_key(id)) {
                    return Err(ConsensusError::InvalidCoreGroup);
                }
                // A member named twice with two addresses has no single answer,
                // and folding into a map would silently pick one of them.
                let folded: BTreeMap<MemberId, NodeAddr> = core.iter().cloned().collect();
                if folded.len() != core.len() {
                    return Err(ConsensusError::InvalidCoreGroup);
                }
                // Nobody is made core who cannot speak what the group speaks:
                // a voter below the protocol could not follow the log it
                // votes on (5d-7). Until a raise, every member supports it.
                self.core_supports(folded.keys(), self.protocol)?;
                // Additions too: [`crate::raft::core_group`] adds a new voter
                // as a learner first, and promotes it once it has caught up.
                self.core = folded;
                Ok(())
            }

            MembershipEvent::ProtocolSupported { member, max } => {
                let record = self
                    .members
                    .get_mut(member)
                    .ok_or(ConsensusError::UnknownMember { member: *member })?;
                record.protocol_max = *max;
                Ok(())
            }

            MembershipEvent::ProtocolRaised { to } => {
                self.protocol = *to;
                Ok(())
            }

            // Unreachable: `apply` dispatches both, and neither ever becomes a
            // pending proposal, so neither reaches here. Spelled out rather than
            // caught by a wildcard so that adding an event to the enum stays a
            // compile error.
            MembershipEvent::Approved { .. } | MembershipEvent::Withdrawn { .. } => {
                Err(ConsensusError::NotAMembershipChange)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::golden::{
        ADDR, DEFAULT_SETTINGS, GROUP_9, MEMBER_1, MEMBER_2, addr, assert_golden, member, profile,
    };

    /// The projection as a snapshot and the applied state store it, with every
    /// field filled: a member, a core seat and a pending proposal.
    #[test]
    fn the_membership_state_encoding_is_fixed() {
        let state = MembershipState {
            group: Some(GroupId::from_bytes([9; 32])),
            members: BTreeMap::from([(member(1), MemberRecord::of(&profile(1), 1_000, 2))]),
            core: BTreeMap::from([(member(1), addr())]),
            pending: BTreeMap::from([(
                4,
                Proposal {
                    event: MembershipEvent::MemberAdded { member: profile(2) },
                    proposer: member(1),
                    approvals: BTreeSet::from([member(1)]),
                },
            )]),
            changed_at: 4,
            settings: GroupSettings::default(),
            protocol: 2,
        };
        assert_golden(
            &state,
            &format!(
                "01{GROUP_9}\
                 01{MEMBER_1}{MEMBER_1}03616e6ee80702\
                 01{MEMBER_1}{ADDR}\
                 0104\
                 01{MEMBER_2}03616e6e{MEMBER_1}01{MEMBER_1}\
                 04{DEFAULT_SETTINGS}02"
            ),
        );
    }
}
