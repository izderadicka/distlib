//! What the parts of custody share of the node they run on.

use distlib_consensus::MembershipState;
use distlib_core::MemberId;
use distlib_net::Blobs;
use distlib_store::Store;
use distlib_sync::{Availability, Holdings};
use tokio::sync::watch;

/// Handles to the node's stores and to what it knows of the group. Cloned for
/// each part: every clone reads the same node.
#[derive(Clone)]
pub struct NodeHandles {
    /// This node.
    pub me: MemberId,
    /// The members, their pledges and the group's settings.
    pub membership: watch::Receiver<MembershipState>,
    /// The read model: each item, its files, and when it was last used.
    pub store: Store,
    pub blobs: Blobs,
    /// Who is online, and what they hold.
    pub availability: Availability,
    /// What this node holds, and so announces.
    pub holdings: Holdings,
}
