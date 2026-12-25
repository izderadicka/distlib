//! The vocabulary of the membership log.
//!
//! Every change to who belongs to the group is one of these events. They are
//! the only Raft state in the system (§4.2); the catalogue and everything else
//! sync by other means.

use distlib_core::{GroupId, GroupSettings, MemberId, NodeAddr};
use serde::{Deserialize, Serialize};

use crate::error::{ConsensusError, Result};

/// Domain tag for deriving a group id, so it cannot collide with an item id or
/// any other BLAKE3 output in the system.
const GROUP_ID_TAG: &[u8] = b"distlib.group.v1";

/// Milliseconds since the Unix epoch.
///
/// **Informational only.** This is the proposing member's clock, which nothing
/// verifies and nothing keeps in step. The order of the log is authoritative
/// for anything that needs ordering — never compare timestamps to decide what
/// happened first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Timestamp(u64);

impl Timestamp {
    /// Wraps a count of milliseconds since the Unix epoch.
    pub const fn from_millis(millis: u64) -> Self {
        Self(millis)
    }

    /// Milliseconds since the Unix epoch.
    pub const fn as_millis(self) -> u64 {
        self.0
    }

    /// Reads the local clock.
    ///
    /// Saturates at the epoch if the clock is set before 1970, rather than
    /// panicking: a nonsensical clock should not take a node down, and this
    /// value carries no authority anyway.
    pub fn now() -> Self {
        let millis = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| {
                elapsed.as_millis().min(u64::MAX as u128) as u64
            });
        Self(millis)
    }
}

/// Who a member is, as founding or admission states it. No pledge: only its
/// owner sets one (D8), and somebody else signs these events, so every member
/// joins at 0. The endpoint's id is the member's (P0-2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberProfile {
    /// The member's identity, and the key their connections are authenticated by.
    pub member_id: MemberId,

    /// Display name. Metadata, not identity — two members may share one.
    pub display_name: String,
}

/// A change to the group's membership.
///
/// Note what is *not* here: neither `MemberAdded` nor `MemberExpelled` carries
/// the member who proposed it. §4.2 sketched `invited_by` and `proposed_by`
/// fields, but the signing envelope ([`crate::SignedEvent`]) already carries an
/// authenticated `proposer`. Keeping both would let them disagree, with no rule
/// for which one wins — and only the signed one means anything.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MembershipEvent {
    /// The first entry in every log: the group and its founders, who are its
    /// first members and its first core group.
    ///
    /// Each founder comes with an address, since a node with no log yet has to
    /// dial the core group to get one. Every other member's address comes from
    /// gossip (P1-39).
    GroupFounded {
        group_id: GroupId,
        founders: Vec<(MemberProfile, NodeAddr)>,
        /// What the group decided once, for good: replicas, custody weights,
        /// how long proposals wait (phase 5's D2). Boxed, so the one entry
        /// that carries it does not make every other event as large.
        settings: Box<GroupSettings>,
    },

    /// A new member joins.
    ///
    /// Also the way a previously expelled member is re-admitted; the latest
    /// event wins, and the log keeps the whole history either way.
    MemberAdded { member: MemberProfile },

    /// A member is removed. Every peer drops them from the allowlist and closes
    /// connections already open to them (§4.4).
    MemberExpelled { member: MemberId, reason: String },

    /// A member revises their storage commitment.
    PledgeChanged { member: MemberId, pledge_bytes: u64 },

    /// The set of Raft voters changes, or one of them moves.
    ///
    /// The whole desired core group, addresses included — not a delta. A core
    /// node that changes IP or port is submitted the same way one is added or
    /// removed, because it is the same map either way, and machines get
    /// renumbered far more often than founders get replaced (P1-23).
    CoreGroupChanged { core: Vec<(MemberId, NodeAddr)> },

    /// A core member agrees to a proposal that is waiting for approvals (§4.4).
    ///
    /// `proposal` is the log index it was made at, so two about the same person
    /// stay apart.
    Approved { proposal: u64 },

    /// The member who made a proposal takes it back. Its proposer alone may: a
    /// core member who could would have a veto over the majority.
    ///
    /// **New variants go here, at the end.** postcard encodes a variant by its
    /// position, so one inserted above would change what every stored entry
    /// after it means, and what its signature covers.
    Withdrawn { proposal: u64 },

    /// A member's build speaks every group protocol up to `max` (5d-7).
    ///
    /// Its own, like a pledge, and written by the node itself when its build
    /// speaks more than the log says — see
    /// [`crate::node::announce_protocol_support`]. In the log so that a raise
    /// is decided by the fold, the same on every node.
    ProtocolSupported { member: MemberId, max: u32 },

    /// The group moves to protocol `to`, one above the one it is at (5d-7).
    ///
    /// A majority of the core decides, and only while every core member
    /// supports `to`: the core runs consensus, so it upgrades first.
    ProtocolRaised { to: u32 },
}

/// The longest a member's display name may be, in bytes.
///
/// Generous for a name and small enough that a member list stays a thing you
/// can print. UTF-8 bytes rather than characters because bytes are what the
/// log carries and what every node counts identically.
pub const MAX_DISPLAY_NAME: usize = 64;

/// The longest the reason on an expulsion may be, in bytes.
///
/// Roomier than a name because it is meant to be a sentence somebody reads
/// later, and it is written once per expulsion rather than once per member.
pub const MAX_REASON: usize = 512;

fn within(field: &'static str, text: &str, limit: usize) -> Result<()> {
    if text.len() > limit {
        return Err(ConsensusError::TooLong {
            field: field.to_owned(),
            length: text.len(),
            limit,
        });
    }
    Ok(())
}

impl MembershipEvent {
    /// Checks the free text this event carries against the limits above.
    ///
    /// **Checked before an entry is proposed, not when it is folded**: by then
    /// every node stores it already. So it is checked where a proposal enters
    /// the log, in
    /// [`crate::MembershipNode::propose`] and, for one a follower forwards, in
    /// [`crate::raft::memberlog::MemberlogProtocol`]. It guards against mistakes: an
    /// oversized entry a core node committed all the same would be folded.
    pub fn within_limits(&self) -> Result<()> {
        match self {
            Self::GroupFounded { founders, .. } => founders.iter().try_for_each(|(member, _)| {
                within("display_name", &member.display_name, MAX_DISPLAY_NAME)
            }),
            Self::MemberAdded { member } => {
                within("display_name", &member.display_name, MAX_DISPLAY_NAME)
            }
            Self::MemberExpelled { reason, .. } => within("reason", reason, MAX_REASON),
            // Nothing free-text: ids, addresses, numbers and log indexes.
            Self::PledgeChanged { .. }
            | Self::CoreGroupChanged { .. }
            | Self::Approved { .. }
            | Self::Withdrawn { .. }
            | Self::ProtocolSupported { .. }
            | Self::ProtocolRaised { .. } => Ok(()),
        }
    }

    /// Builds the founding event, deriving the group id from the founders:
    /// `BLAKE3(tag || n || sorted[ member_id ] || at)`. Sorted, so the order
    /// they are listed in does not matter; `at` separates two groups of the
    /// same founders.
    ///
    /// Refuses a repeated founder: the state folds founders into a map, so the
    /// id would come from more of them than the group has.
    pub fn found(
        founders: Vec<(MemberProfile, NodeAddr)>,
        settings: GroupSettings,
        at: Timestamp,
    ) -> Result<Self> {
        // Checking and sorting are the same pass, and this needs both.
        let ids = checked_ids(&founders)?;
        check_settings(&settings)?;

        let mut hasher = blake3::Hasher::new();
        hasher.update(GROUP_ID_TAG);
        hasher.update(&(ids.len() as u64).to_le_bytes());
        for id in &ids {
            // Ids only. An address is not identity: a group re-founded on a
            // different port is the same group, and hashing the address in
            // would say otherwise.
            hasher.update(id.as_bytes());
        }
        hasher.update(&at.as_millis().to_le_bytes());

        Ok(Self::GroupFounded {
            group_id: GroupId::from_bytes(*hasher.finalize().as_bytes()),
            founders,
            settings: Box::new(settings),
        })
    }
}

/// Refuses settings that contradict each other.
pub(crate) fn check_settings(settings: &GroupSettings) -> Result<()> {
    settings
        .check()
        .map_err(|reason| ConsensusError::InvalidSettings {
            reason: reason.to_owned(),
        })
}

/// The founders' ids, sorted, if there are any and no member is there twice.
/// [`MembershipEvent::found`] hashes them in this order, so the order is part of
/// the group id.
fn checked_ids(founders: &[(MemberProfile, NodeAddr)]) -> Result<Vec<MemberId>> {
    if founders.is_empty() {
        return Err(ConsensusError::NoFounders);
    }

    let mut ids: Vec<MemberId> = founders
        .iter()
        .map(|(record, _)| record.member_id)
        .collect();
    ids.sort_unstable();
    if let Some(pair) = ids.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(ConsensusError::DuplicateFounder { member: pair[0] });
    }
    Ok(ids)
}

/// The rule a founder set must satisfy, for the caller that wants only the
/// verdict.
///
/// Checked in two places on purpose — [`MembershipEvent::found`] so a locally
/// built event cannot be malformed, and again on apply, because an event
/// arriving from another node is not ours to trust.
pub(crate) fn check_founders(founders: &[(MemberProfile, NodeAddr)]) -> Result<()> {
    checked_ids(founders).map(|_| ())
}
