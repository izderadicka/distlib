//! Where the core group can be reached, for iroh to resolve a member's id by.
//!
//! Our own protocols dial with an address, but others, such as iroh-gossip,
//! dial bare ids, and with `relay_mode = "disabled"` nothing else resolves one.
//! So every address this node learns, from `[consensus] core`, a ticket, Raft's
//! membership or a core node serving the log, is written here;
//! [`AddressBook::install`] hands it to the endpoint, and iroh reads it.
//!
//! It holds core nodes only, whose addresses the log records: enough for a
//! first contact. Where the other members are is [`crate::Directory`]'s
//! (P2-14).
//!
//! Not a security boundary: [`crate::hooks::AllowlistHooks`] refuses a peer
//! that is not a member, however it was reached.

use distlib_core::{MemberId, NodeAddr};
use iroh::{Endpoint, address_lookup::memory::MemoryLookup};

use crate::error::{NetError, Result};

/// The addresses this node knows, as iroh will resolve them.
///
/// Cheap to clone, and every clone writes to the same set — the same shape as
/// [`crate::Allowlist`], for the same reason: several tasks learn addresses and
/// they must all land in the one place the endpoint reads.
#[derive(Debug, Clone, Default)]
pub struct AddressBook(MemoryLookup);

impl AddressBook {
    /// Installs an address book on an endpoint that is already bound.
    ///
    /// After the fact rather than through the builder so that whoever *learns*
    /// addresses can own the book, without every caller that builds an endpoint
    /// having to thread one through. iroh allows it: the lookup services take
    /// `&self` and publish anything already known to a service added later.
    pub fn install(endpoint: &Endpoint) -> Result<Self> {
        let book = Self::default();
        endpoint
            .address_lookup()
            .map_err(|_| NetError::EndpointClosed)?
            .add(book.0.clone());
        Ok(book)
    }

    /// Records where `member` can be reached.
    ///
    /// An address with nothing in it is skipped rather than stored: it means
    /// "find them some other way", which is what happens anyway when nothing
    /// here matches.
    pub fn learn(&self, member: MemberId, addr: &NodeAddr) {
        if addr.relay.is_none() && addr.direct.is_empty() {
            return;
        }
        match addr.to_endpoint_addr(member) {
            Ok(addr) => self.0.add_endpoint_info(addr),
            // The address came from a peer or a config file, so this is data
            // rather than a bug — but it means somebody is unreachable, and
            // silence would make that look like a network problem.
            Err(error) => {
                tracing::warn!(%member, %error, "ignoring an address that will not parse")
            }
        }
    }

    /// Records where each of `members` can be reached.
    pub fn learn_all<'a>(&self, members: impl IntoIterator<Item = (MemberId, &'a NodeAddr)>) {
        for (member, addr) in members {
            self.learn(member, addr);
        }
    }
}
