//! What each method answers with: written by the node, read by the CLI.
//!
//! A field that can be `None` is `null` in the answer, never left out.

mod node;

pub use node::{ChecksStatus, NodeStatus, PeerSync, ProtocolStatus, StorageStatus, SyncStatus};
