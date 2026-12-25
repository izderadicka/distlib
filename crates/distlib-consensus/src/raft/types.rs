//! How openraft is parameterised for the membership log.

// `declare_raft_types!` expands its default `SnapshotData = Cursor<Vec<u8>>`
// unqualified, so the type has to be in scope here even though we never name it.
use std::io::Cursor;

use distlib_core::{NodeAddr, RawMemberId};

use crate::{error::ConsensusError, signed::SignedEvent};

openraft::declare_raft_types!(
    /// The membership log's Raft configuration.
    ///
    /// `D` is one signed membership event. `R` is the state machine's verdict:
    /// a committed event whose rules do not hold is skipped (P1-8), so a
    /// successful write says only that the entry is in the log.
    ///
    /// `NodeId` is [`RawMemberId`] because openraft requires `Default`. `Entry`
    /// and `SnapshotData` stay at their defaults: a snapshot is the whole
    /// membership, and fits in memory (§4.5).
    pub TypeConfig:
        D = SignedEvent,
        R = Result<(), ConsensusError>,
        NodeId = RawMemberId,
        Node = NodeAddr,
);
