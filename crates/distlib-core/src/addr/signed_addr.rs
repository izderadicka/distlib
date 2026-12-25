//! A [`NodeAddr`] that was heard, over gossip, rather than configured or
//! committed, so it carries the member's own signature.
//!
//! `Announcement::Applied`, on the same topic, is not signed: a lie about it
//! costs one wasted fetch. An address is what other nodes dial, and
//! `Message::delivered_from` names the neighbour that passed a message on, not
//! its author. Being signed, it can be relayed any number of times, and a core
//! node that serves addresses to others cannot forge one.

use iroh::{SecretKey, Signature};
use serde::{Deserialize, Serialize};

use super::NodeAddr;
use crate::{
    error::{CoreError, Result},
    id::MemberId,
};

/// Domain separation for address signatures.
///
/// Versioned for the same reason [`crate::id::ItemId`]'s tag is: a change to
/// the pre-image below is a new tag rather than a silent change of meaning.
/// Without a bump, a statement signed by an older build would fail as a bad
/// signature — indistinguishable from tampering — rather than as the version
/// mismatch it is.
const SIGNING_DOMAIN: &[u8] = b"distlib.address.v1";

/// Where a member says it is, signed by that member.
///
/// **Two statements of the same fact have to be the same bytes**, as they are
/// with a deterministic signature over these fields. A timestamp, a nonce or a
/// counter would make every repeat a new message to gossip, which each
/// neighbour forwards, and the group would never fall silent.
///
/// [`Self::applied`] does move, but only when the log does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedAddress {
    member: MemberId,
    addr: NodeAddr,
    applied: u64,
    signature: Signature,
}

impl SignedAddress {
    /// Signs `addr` as the holder of `secret_key`, as of log position
    /// `applied`: see
    /// [`Self::applied`].
    pub fn sign(secret_key: &SecretKey, addr: NodeAddr, applied: u64) -> Result<Self> {
        let member = MemberId::from(secret_key.public());
        let payload = signing_payload(&member, &addr, applied)?;
        Ok(Self {
            signature: secret_key.sign(&payload),
            member,
            addr,
            applied,
        })
    }

    /// Checks the signature against the member it names.
    ///
    /// Worth having on its own at a transport boundary, where a statement is
    /// worth rejecting before anything is done with it.
    pub fn verify(&self) -> Result<()> {
        let payload = signing_payload(&self.member, &self.addr, self.applied)?;
        self.member
            .as_public_key()
            .verify(&payload, &self.signature)
            .map_err(|_| CoreError::BadAddressSignature {
                member: self.member,
            })
    }

    /// The address, once its signature checks out.
    ///
    /// The only way to reach it, so there is no path that reads one without
    /// verifying first — a caller cannot forget. The same arrangement
    /// `SignedEvent::event` uses, for the same reason.
    pub fn addr(&self) -> Result<&NodeAddr> {
        self.verify()?;
        Ok(&self.addr)
    }

    /// Who this is about. Only meaningful once verified.
    pub fn member(&self) -> MemberId {
        self.member
    }

    /// The announcer's applied log position when it said this, which decides
    /// which of its statements is the latest: one is replaced only by another
    /// of the same member's with an `applied` not lower.
    ///
    /// Not a clock, which can run backwards, after a VM is restored or a time
    /// correction: a node's newest statement would then look older than the one
    /// its peers hold, and be dropped. The applied position only advances,
    /// across restarts too.
    ///
    /// While the membership does not change, statements tie and the later
    /// arrival wins, so an old one replayed can slip in until the next
    /// announcement.
    pub fn applied(&self) -> u64 {
        self.applied
    }
}

/// The exact bytes a signature covers.
///
/// The domain tag first, then a postcard encoding of everything the signature
/// must bind. postcard is canonical for a given type, so signing and verifying
/// agree without a separate normalisation step.
fn signing_payload(member: &MemberId, addr: &NodeAddr, applied: u64) -> Result<Vec<u8>> {
    let payload = SIGNING_DOMAIN.to_vec();
    Ok(postcard::to_extend(&(member, addr, applied), payload)?)
}
