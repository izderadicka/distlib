//! Where the rest of the group can be reached, as each member said on the
//! group's gossip topic: a follower's address is recorded nowhere (P2-14). iroh
//! reads it, as it does [`crate::AddressBook`], to dial a bare id.
//!
//! Apart from the book, which holds what the log committed: a member's latest
//! statement **replaces** the one before, where the book merges. A laptop that
//! changes networks would otherwise leave every address it had to be tried on
//! each dial.
//!
//! Not a security boundary either: [`crate::hooks::AllowlistHooks`] refuses
//! whoever is not a member.

use std::{
    collections::BTreeMap,
    sync::{Arc, PoisonError, RwLock},
};

use tokio::sync::watch;

use distlib_core::{MemberId, NodeAddr, SignedAddress};
use iroh::{Endpoint, address_lookup::memory::MemoryLookup};

use crate::error::{NetError, Result};

/// The addresses members have announced for themselves.
///
/// Cheap to clone, and every clone shares one set — the same shape as
/// [`crate::AddressBook`] and [`crate::Allowlist`], for the same reason:
/// several tasks learn addresses and they must all land where the endpoint
/// reads.
#[derive(Debug, Clone)]
pub struct Directory {
    lookup: MemoryLookup,
    /// The latest statement held for each member, replaced in place.
    ///
    /// Whole, signature included: a core node hands them on
    /// ([`Self::everything`], 2a-5), and whoever asked checks each for itself
    /// rather than trust the core node.
    signed_addresses: Arc<RwLock<BTreeMap<MemberId, SignedAddress>>>,
    /// Bumped whenever an answer here changes, never when one is repeated: the
    /// signal to offer a document's peers again, since iroh-docs does not retry
    /// one it could not resolve, and to say where this node is to whoever is
    /// new.
    ///
    /// Both reach every neighbour, so a repeated address must not set them off:
    /// each announcement would provoke others, and the group would never fall
    /// silent.
    learned: Arc<watch::Sender<u64>>,
}

impl Default for Directory {
    fn default() -> Self {
        Self {
            lookup: MemoryLookup::default(),
            signed_addresses: Arc::default(),
            learned: Arc::new(watch::channel(0).0),
        }
    }
}

impl Directory {
    /// Installs a directory on an endpoint that is already bound.
    ///
    /// After the fact for the reason [`crate::AddressBook::install`] is: iroh's
    /// lookup services take `&self` and publish anything already known to a
    /// service added later, so whoever *learns* addresses can own this without
    /// every caller that builds an endpoint threading one through.
    pub fn install(endpoint: &Endpoint) -> Result<Self> {
        let directory = Self::default();
        endpoint
            .address_lookup()
            .map_err(|_| NetError::EndpointClosed)?
            .add(directory.lookup.clone());
        Ok(directory)
    }

    /// Records what `announced` says, if it is not older than what is held, and
    /// answers whether that changed anything: a member repeating a held address
    /// is accepted, and is no news. One arriving out of order is no error
    /// either, on a best-effort broadcast.
    ///
    /// **Verified here**, the only way in: [`SignedAddress::addr`] checks the
    /// signature, and gossip passes these on through other members.
    pub fn learn(&self, announced: &SignedAddress) -> Result<bool> {
        let member = announced.member();
        let addr = announced
            .addr()
            .map_err(|source| NetError::BadAddress { member, source })?;

        // An address with nothing in it means "find them some other way",
        // which is what happens anyway when nothing here matches — but it must
        // not silently retire a good address we already hold.
        if addr.relay.is_none() && addr.direct.is_empty() {
            return Ok(false);
        }
        // A relay url that will not parse came from a peer, so it is data
        // rather than a bug — the same judgement `AddressBook::learn` makes.
        // It does mean somebody is unreachable, and silence would make that
        // look like a network problem.
        let endpoint_addr = match addr.to_endpoint_addr(member) {
            Ok(endpoint_addr) => endpoint_addr,
            Err(error) => {
                tracing::warn!(%member, %error, "ignoring an announced address that will not parse");
                return Ok(false);
            }
        };

        // Held across the write, so two announcements arriving at once cannot
        // interleave into "the older one wins".
        let mut signed_addresses = self
            .signed_addresses
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if signed_addresses
            .get(&member)
            .is_some_and(|held| announced.applied() < held.applied())
        {
            return Ok(false);
        }

        // Is this news? Compared as `EndpointAddr`s, the form iroh resolves,
        // since a relay url may be normalised on the way in, and read back out
        // of the lookup, since that is what iroh would answer.
        let held = self
            .lookup
            .get_endpoint_info(member.endpoint_id())
            .map(iroh::EndpointAddr::from);
        if held.as_ref() == Some(&endpoint_addr) {
            // The position still advances: it is what supersession is judged on,
            // and letting it go stale would make a later statement from this
            // member look older than it is.
            signed_addresses.insert(member, announced.clone());
            return Ok(false);
        }

        // Replace rather than add. See the module docs: `add_endpoint_info`
        // merges, and a member that moves would otherwise keep every address it
        // has ever had.
        tracing::debug!(%member, addr = ?endpoint_addr, "learned where a member is");
        self.lookup.remove_endpoint_info(member.endpoint_id());
        self.lookup.add_endpoint_info(endpoint_addr);
        signed_addresses.insert(member, announced.clone());
        // `send_modify` rather than `send`: there may be no subscriber, and a
        // directory that refused to record anything because nobody was
        // listening would be a strange thing indeed.
        self.learned
            .send_modify(|learned| *learned = learned.wrapping_add(1));
        Ok(true)
    }

    /// Fires whenever this node learns where somebody is.
    ///
    /// Carries a count rather than what was learned, because the only question
    /// a subscriber asks is "is there anything new to try" — and a subscriber
    /// that was busy while three announcements landed should wake once.
    pub fn learned(&self) -> watch::Receiver<u64> {
        self.learned.subscribe()
    }

    /// The log position of what is held for `member`, if anything.
    pub fn position_of(&self, member: MemberId) -> Option<u64> {
        self.signed_addresses
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&member)
            .map(SignedAddress::applied)
    }

    /// Every statement this node holds, for relaying to somebody who has none:
    /// they verify each signature themselves. Unfiltered; the caller leaves out
    /// who is no longer a member.
    pub fn everything(&self) -> Vec<SignedAddress> {
        self.signed_addresses
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    /// Where `member` was last heard to be, **read back out of the lookup**, so
    /// it is what iroh would dial.
    pub fn address_of(&self, member: MemberId) -> Option<NodeAddr> {
        let held = iroh::EndpointAddr::from(self.lookup.get_endpoint_info(member.endpoint_id())?);
        Some(NodeAddr::from(&held))
    }
}
