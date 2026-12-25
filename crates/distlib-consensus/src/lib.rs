//! The membership log: the only replicated state that consensus decides.
//!
//! A group is an append-only log of signed events. Every node folds it into a
//! [`MembershipState`], a pure function of the log, and derives what it enforces
//! from that: the allowlist, the pledges and the set of Raft voters. The rest
//! of the crate gets the log agreed on, with openraft, and to every member.

pub mod error;
pub mod event;
#[cfg(test)]
mod golden;
pub mod gossip;
pub mod node;
pub mod raft;
pub mod signed;
pub mod state;

pub use error::{ConsensusError, Result};
pub use event::{MAX_DISPLAY_NAME, MAX_REASON, MemberProfile, MembershipEvent, Timestamp};
/// What part a voter plays in its Raft just now.
pub use openraft::ServerState;

pub use node::{MembershipNode, RAFT_DB, RaftStopped, alpns, announce_protocol_support};
pub use raft::follower::UpgradeRequired;
pub use raft::{
    BYTES_PER_FETCH, EVENTS_PER_FETCH, Failure, FetchFailed, Fetched, LogPage, LogStore,
    MemberlogClient, MemberlogProtocol, ProposeError, ProposeOutcome, RaftClient,
    RaftNetworkFactoryImpl, RaftProtocol, Source, StateMachineStore, TypeConfig,
};
pub use signed::SignedEvent;
pub use state::{FIRST_PROTOCOL, MemberRecord, MembershipState, PROTOCOL_MAX, Proposal};
