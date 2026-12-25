//! What the `group.*` methods answer with.

use distlib_core::{ContentHash, GroupId, ItemId, MemberId, PledgeStanding};
use distlib_custody::MemberCoverage;
use distlib_net::blobs::Probed;
use serde::{Deserialize, Serialize};

/// `group.members`: the membership as this node has it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Members {
    pub group: Option<GroupId>,
    pub changed_at: u64,
    pub members: Vec<Member>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Member {
    pub member: MemberId,
    pub name: String,
    pub pledge_bytes: u64,
    /// What the member should pledge for what it added (D8).
    pub required_pledge_bytes: u64,
    pub core: bool,
    /// `None` while it is not judged: offline, or what it holds not known
    /// yet.
    pub coverage: Option<MemberCoverage>,
    /// Failed probes by at least two probers within the window (D12).
    pub red: bool,
}

/// Where a proposal stands: applied, or waiting for core approvals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposalOutcome {
    /// The view the next proposal will be checked against.
    pub changed_at: u64,
    /// The proposal's own log index.
    pub proposal: u64,
    /// Whether it is in effect: a committed proposal may still be waiting.
    pub applied: bool,
    /// `None` once applied.
    pub waiting: Option<Approvals>,
}

/// How many approvals a proposal has, of how many it needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approvals {
    pub approvals: usize,
    pub needed: usize,
}

/// `group.approve`: where the approved proposal stands, not the approval.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approved {
    #[serde(flatten)]
    pub outcome: ProposalOutcome,
    /// This member had approved it before.
    pub already_approved: bool,
}

/// `group.raise_protocol`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtocolRaise {
    #[serde(flatten)]
    pub outcome: ProposalOutcome,
    /// The protocol it raises the group to.
    pub to: u32,
}

/// `group.propose_expel`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Expulsion {
    #[serde(flatten)]
    pub outcome: ProposalOutcome,
    /// The reason as recorded, the evidence included.
    pub reason: String,
}

/// `group.pledge_set`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PledgeChange {
    #[serde(flatten)]
    pub outcome: ProposalOutcome,
    pub under_pledged: Option<UnderPledged>,
    /// What the pledge weighs when custodians are chosen.
    pub weight_bytes: u64,
}

/// The warning that a pledge is less than what its member added requires
/// (D8).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnderPledged {
    pub pledge_bytes: u64,
    pub required_pledge_bytes: u64,
    /// Adds that would require more than this are refused.
    pub refused_above_bytes: u64,
}

impl UnderPledged {
    /// `None` when the pledge is enough.
    pub(crate) fn of(pledge_bytes: u64, required_pledge_bytes: u64) -> Option<Self> {
        match PledgeStanding::of(pledge_bytes, required_pledge_bytes) {
            PledgeStanding::Enough => None,
            PledgeStanding::Under | PledgeStanding::FarUnder => Some(Self {
                pledge_bytes,
                required_pledge_bytes,
                refused_above_bytes: PledgeStanding::refused_above(pledge_bytes),
            }),
        }
    }
}

/// `group.withdraw`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Withdrawal {
    pub changed_at: u64,
    pub proposal: u64,
    /// Always true: a withdrawn proposal is not "applied".
    pub withdrawn: bool,
}

/// `group.pending`: the changes waiting for approvals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub changed_at: u64,
    pub pending: Vec<PendingProposal>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingProposal {
    pub proposal: u64,
    pub proposer: MemberId,
    /// What it would change, in words.
    pub what: String,
    /// Whether this node's member has approved it.
    pub approved_by_you: bool,
    /// Those from members who still vote.
    pub approvals: Vec<MemberId>,
    pub needed: usize,
    /// How many more changes to the group it outlives: a count, not a time.
    pub expires_after_changes: u64,
}

/// `group.ticket`: directions to the group, not a credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketIssued {
    pub ticket: String,
    pub group: GroupId,
}

/// `group.suspects`: the members with probe failures that count (D12).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Suspects {
    pub suspects: Vec<SuspectMember>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuspectMember {
    pub member: MemberId,
    /// `None` for one that is not a member any more, as for a prober.
    pub name: Option<String>,
    pub red: bool,
    /// The latest failure of each prober.
    pub failures: Vec<FailedProbe>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedProbe {
    pub prober: MemberId,
    pub prober_name: Option<String>,
    pub item: ItemId,
    pub title: Option<String>,
    pub blob: ContentHash,
    pub chunk: u64,
    pub in_a_row: u32,
    /// When the prober wrote it, in microseconds since the epoch.
    pub written: u64,
}

/// `group.check`: how one probe of a member went.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checked {
    /// `None` when it holds nothing to probe.
    pub outcome: Option<Probed>,
}
