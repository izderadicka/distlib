//! `node.status`'s answer.

use std::{collections::BTreeSet, num::NonZeroU64};

use distlib_consensus::{MembershipState, PROTOCOL_MAX, ServerState, UpgradeRequired};
use distlib_core::{GroupId, GroupSettings, MemberId, micros_since_epoch};
use distlib_custody::{CheckStatus, CustodyStatus, PinCounts, RepairCounts};
use distlib_store::ReadModelStatus;
use distlib_sync::SyncState;
use serde::{Deserialize, Serialize};

/// `node.status`: who this node is and where it stands in its group. Times
/// are in microseconds since the epoch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub member: MemberId,
    pub group: Option<GroupId>,
    /// Whether this node votes, by the log rather than its configuration.
    pub core: bool,
    pub members: usize,
    pub core_group: Vec<MemberId>,
    /// The log index the membership last changed at, which the next proposal
    /// is checked against.
    pub changed_at: u64,
    /// `None` on a node that does not vote, which has no Raft.
    pub raft: Option<ServerState>,
    pub leader: Option<MemberId>,
    /// How far a follower has read the log; `None` on a voter, which gets the
    /// log pushed to it.
    pub followed_upto: Option<u64>,
    /// How many proposals wait for approvals; `group.pending` lists them.
    pub pending: usize,
    /// Fixed at founding, so `None` until there is a group.
    pub settings: Option<GroupSettings>,
    /// `None` until there is a group.
    pub protocol: Option<ProtocolStatus>,
    /// Why this node stopped following the log; `None` while it follows it
    /// (5d-8).
    pub upgrade_required: Option<UpgradeRequired>,
    /// `None` until custody has been computed.
    pub custody: Option<CustodyStatus>,
    pub pins: PinCounts,
    pub repairs: RepairCounts,
    pub checks: ChecksStatus,
    pub storage: StorageStatus,
    pub sync: SyncStatus,
    pub beats_dropped: u64,
    pub read_model: ReadModelStatus,
}

/// The group protocol (5d-7).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtocolStatus {
    pub group: u32,
    /// The newest this node's build speaks.
    pub supported: u32,
    /// The core members `group.raise_protocol` waits for: those not speaking
    /// the next protocol yet.
    pub core_not_speaking_next: Vec<MemberId>,
}

impl ProtocolStatus {
    pub(crate) fn of(membership: &MembershipState) -> Self {
        let group = membership.protocol();
        Self {
            group,
            supported: PROTOCOL_MAX,
            core_not_speaking_next: membership.core_not_speaking(group + 1).collect(),
        }
    }
}

/// How far the checks of kept copies have got.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChecksStatus {
    /// When the pass under way began.
    pub pass_started_at: Option<u64>,
    /// When the last whole pass ended.
    pub last_pass_finished_at: Option<u64>,
}

impl From<CheckStatus> for ChecksStatus {
    fn from(status: CheckStatus) -> Self {
        Self {
            pass_started_at: status.pass_started.map(micros_since_epoch),
            last_pass_finished_at: status.last_pass_finished.map(micros_since_epoch),
        }
    }
}

/// The bytes this node keeps, by reason, against its storage limit. The bytes
/// are `None` until the node's first count of them is done (6g-8b1).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageStatus {
    pub limit_bytes: Option<NonZeroU64>,
    pub own_bytes: Option<u64>,
    pub custody_bytes: Option<u64>,
    pub emergency_bytes: Option<u64>,
    pub cache_bytes: Option<u64>,
    /// What is not cache is over the limit on its own: nothing left to evict.
    pub mandatory_over_limit: bool,
    /// When the last garbage collection pass began.
    pub last_collection_at: Option<u64>,
    /// Own items the catalogue lacks, whose files are kept; `None` until the
    /// catalogue has been checked for them (6g-8f).
    pub unpublished_own_items: Option<usize>,
}

/// The catalogue's swarm (C14).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncStatus {
    /// The members this node is a gossip neighbour of.
    pub neighbours: BTreeSet<MemberId>,
    pub last_sync: Vec<PeerSync>,
}

/// How the last sync round with one peer ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerSync {
    pub member: MemberId,
    pub finished: u64,
    pub ok: bool,
}

impl From<&SyncState> for SyncStatus {
    fn from(sync: &SyncState) -> Self {
        Self {
            neighbours: sync.neighbours.clone(),
            last_sync: sync
                .last_sync
                .iter()
                .map(|(member, last)| PeerSync {
                    member: *member,
                    finished: micros_since_epoch(last.finished),
                    ok: last.ok,
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use super::*;

    #[test]
    fn the_checks_status_has_its_golden_encoding() {
        let at = |micros| SystemTime::UNIX_EPOCH + Duration::from_micros(micros);
        let encoded = |status| {
            serde_json::to_value(ChecksStatus::from(status))
                .expect("it encodes")
                .to_string()
        };
        let status = CheckStatus {
            pass_started: Some(at(1_700_000_000_000_000)),
            last_pass_finished: None,
        };
        assert_eq!(
            encoded(status),
            r#"{"last_pass_finished_at":null,"pass_started_at":1700000000000000}"#
        );
        let status = CheckStatus {
            last_pass_finished: Some(at(1_600_000_000_000_000)),
            ..status
        };
        assert_eq!(
            encoded(status),
            r#"{"last_pass_finished_at":1600000000000000,"pass_started_at":1700000000000000}"#
        );
    }
}
