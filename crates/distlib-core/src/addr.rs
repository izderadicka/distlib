//! Where to reach a member: for every protocol that dials one, and the shape of
//! `[consensus] core` in the configuration.
//!
//! [`signed_addr`] has a member's own signed statement of it, for an address that
//! is heard rather than configured or committed.

pub mod signed_addr;

use std::{collections::BTreeSet, net::SocketAddr};

use iroh::{EndpointAddr, RelayUrl};
use serde::{Deserialize, Serialize};

pub use signed_addr::SignedAddress;

use crate::id::MemberId;

/// Where to reach a member.
///
/// Empty by default, which is a meaningful value rather than a placeholder: it
/// means "dial by member id alone and let iroh's address lookup find them",
/// which is what works when relays are enabled. The explicit addresses matter
/// for the cases where lookup is unavailable — a LAN, or `relay_mode =
/// "disabled"`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeAddr {
    /// Relay to reach this node through, as a URL.
    ///
    /// A `String` rather than an `iroh::RelayUrl` because this is persisted —
    /// in the Raft log, and in the config file — and sent over the wire: it
    /// should deserialise into something inspectable even if it no longer
    /// parses, rather than failing the whole entry. Parsing happens where it is
    /// dialled, which is why [`BadRelayUrl`] exists.
    pub relay: Option<String>,

    /// Socket addresses to try directly.
    ///
    /// A set: these are compared across nodes through openraft's `Node`, and
    /// the same addresses in another order must not look like a change. iroh
    /// races them, so the order would mean nothing.
    pub direct: BTreeSet<SocketAddr>,
}

impl NodeAddr {
    /// A node reachable only through address lookup.
    pub fn lookup_only() -> Self {
        Self::default()
    }

    /// Adds a relay URL.
    pub fn with_relay(mut self, relay: impl Into<String>) -> Self {
        self.relay = Some(relay.into());
        self
    }

    /// Adds a directly dialable socket address.
    pub fn with_direct(mut self, addr: SocketAddr) -> Self {
        self.direct.insert(addr);
        self
    }

    /// Whether this carries no addressing at all.
    pub fn is_empty(&self) -> bool {
        self.relay.is_none() && self.direct.is_empty()
    }

    /// This address as something iroh can dial, for `member`. An empty
    /// [`NodeAddr`] gives one with only the member's id, for an address lookup
    /// to find.
    pub fn to_endpoint_addr(&self, member: MemberId) -> Result<EndpointAddr, BadRelayUrl> {
        let mut addr = EndpointAddr::new(member.endpoint_id());
        for socket in &self.direct {
            addr = addr.with_ip_addr(*socket);
        }
        if let Some(url) = &self.relay {
            let relay: RelayUrl = url.parse().map_err(|_| BadRelayUrl {
                member,
                url: url.clone(),
            })?;
            addr = addr.with_relay_url(relay);
        }
        Ok(addr)
    }
}

/// The inverse of [`NodeAddr::to_endpoint_addr`], losing the member id.
///
/// **Only the first relay url survives**: an [`EndpointAddr`] may carry
/// several, where a configuration entry, a ticket and a log entry each name
/// one.
impl From<&EndpointAddr> for NodeAddr {
    fn from(addr: &EndpointAddr) -> Self {
        Self {
            relay: addr.relay_urls().next().map(ToString::to_string),
            direct: addr.ip_addrs().copied().collect(),
        }
    }
}

/// A [`NodeAddr`] whose relay URL no longer parses.
///
/// Its own error because the URL is stored as a `String` — a log entry or a
/// config file must stay readable even when one field in it has stopped making
/// sense — so the parse happens at dial time and can fail there.
#[derive(Debug, thiserror::Error)]
#[error("member {member} lists an unparseable relay url: {url}")]
pub struct BadRelayUrl {
    pub member: MemberId,
    pub url: String,
}
