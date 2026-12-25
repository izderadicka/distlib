//! The endpoint and the gossip over it, made once per process and shared by
//! every subsystem that speaks: a second gossip would not see the topics the
//! first had joined.

use distlib_core::GOSSIP_MAX_MESSAGE;
use iroh::Endpoint;
use iroh_gossip::net::Gossip;

use crate::{Directory, error::Result};

/// Spawns the gossip a process speaks on, with the frame every node agrees on.
///
/// **The one way the workspace builds a `Gossip`**, tests included, because
/// the limit is a wire-compatibility setting: a node on iroh-gossip's 4 KiB
/// default drops the connection to one sending a 16 KiB heartbeat, on every
/// topic at once — a failure that looks like a network fault (phase 4,
/// ground truth 3). See [`GOSSIP_MAX_MESSAGE`].
pub fn spawn_gossip(endpoint: &Endpoint) -> Gossip {
    Gossip::builder()
        .max_message_size(GOSSIP_MAX_MESSAGE)
        .spawn(endpoint.clone())
}

/// The endpoint a node answers on, and the gossip over it.
///
/// Cheap to clone: both halves are handles to something spawned once, and
/// cloning is how a second subsystem comes to speak on the same transport
/// rather than starting its own.
#[derive(Debug, Clone)]
pub struct Transport {
    /// What this node answers and dials on.
    ///
    /// Its ALPNs must be everything the router will be given — see
    /// [`crate::serve`].
    pub endpoint: Endpoint,
    /// The swarm this node's topics are joined on.
    ///
    /// Spawned by the caller rather than by whoever subscribes first, because
    /// a topic joined on one instance is invisible to another.
    pub gossip: Gossip,
    /// Where members have said they can be reached. Consensus fills it from the
    /// group's topic, and `distlib-sync` waits on it to offer a document's
    /// peers again, since one that could not be resolved is not retried.
    pub directory: Directory,
}

impl Transport {
    /// Assembles a transport over an endpoint that is already bound.
    ///
    /// Installs the directory on the way, so that no caller can assemble one
    /// whose directory is not the one the endpoint resolves against — which
    /// would fail by silently resolving nothing.
    pub fn new(endpoint: Endpoint, gossip: Gossip) -> Result<Self> {
        let directory = Directory::install(&endpoint)?;
        Ok(Self {
            endpoint,
            gossip,
            directory,
        })
    }
}
