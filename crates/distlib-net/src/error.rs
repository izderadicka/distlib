//! The error type for everything in `distlib-net`.

use std::time::Duration;

use distlib_core::{ContentHash, MemberId};
use iroh::endpoint::{
    BindError, ClosedStream, ConnectError, ConnectWithOptsError, ConnectionError, ReadError,
    ReadToEndError, WriteError,
};
use thiserror::Error;

use crate::hooks::close_code;

/// The result of any fallible operation in this crate.
pub type Result<T> = std::result::Result<T, NetError>;

/// Errors from binding, dialling or talking to another member.
#[derive(Debug, Error)]
pub enum NetError {
    /// The local endpoint could not be bound.
    #[error("could not bind the endpoint")]
    Bind(#[from] Box<BindError>),

    /// Talking to a member failed.
    ///
    /// Deliberately not split by which call failed — connecting, opening a
    /// stream and reading a reply are all "we could not complete an exchange
    /// with this peer", and no caller can act differently on the distinction.
    /// The one that matters, [`Self::Rejected`], is separate. The underlying
    /// cause stays reachable through [`std::error::Error::source`].
    #[error("communication with {peer} failed")]
    Peer {
        peer: MemberId,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Refused by an allowlist — ours or the peer's.
    ///
    /// A remote refusal may signal expulsion. A local refusal may instead be
    /// a lagging allowlist observer after a newly followed admission; callers
    /// must not interpret that as the remote rejecting this node.
    #[error("{peer} is not a member, or does not consider us one")]
    Rejected {
        peer: MemberId,
        /// False when our own outgoing hook refused to dial. That says
        /// nothing about whether the remote still admits us.
        by_remote: bool,
    },

    /// The peer did not answer in time.
    #[error("{peer} did not answer within {timeout:?}")]
    Timeout { peer: MemberId, timeout: Duration },

    /// The peer answered, but not with something this protocol recognises.
    #[error("{peer} sent a reply this protocol does not recognise")]
    MalformedReply { peer: MemberId },

    /// The caller asked to send more than the protocol permits.
    #[error("payload is {len} bytes; the maximum is {max}")]
    PayloadTooLarge { len: usize, max: usize },

    /// The endpoint was closed before it could be set up.
    #[error("the endpoint is closed")]
    EndpointClosed,

    /// A relay URL in the configuration could not be parsed.
    #[error("invalid relay url {url}")]
    InvalidRelayUrl { url: String },

    /// A member's announced address is not signed by that member.
    ///
    /// Separate from the transport failures above because it is a statement
    /// about the *group*, not about reaching anyone: these arrive over gossip
    /// relayed by whoever carried them, so one that does not verify says
    /// somebody is announcing addresses they have no business announcing.
    #[error("an address announced for {member} did not verify")]
    BadAddress {
        member: MemberId,
        #[source]
        source: distlib_core::CoreError,
    },

    /// `relay_mode = "custom"` was set with no relays listed.
    #[error("relay_mode is \"custom\" but relay_urls is empty")]
    NoCustomRelays,

    /// A blob could not be fetched from any provider offered.
    ///
    /// Covers both a provider answering "I do not have this" and none
    /// answering in time — [`crate::blobs::Blobs::fetch`] does not
    /// distinguish them, for the same reason [`Self::Peer`] does not split by
    /// which call failed: a caller cannot act differently either way, and the
    /// underlying cause stays reachable through `source`.
    #[error("could not fetch {hash} from any of the offered providers")]
    Fetch {
        hash: ContentHash,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The local blob store could not be asked about a hash.
    ///
    /// Not "the blob is not here" — that is an answer, and
    /// [`crate::blobs::Blobs::has`] returns it as `false`. This is the store
    /// itself failing to answer.
    #[error("could not ask the blob store about {hash}")]
    Blob {
        hash: ContentHash,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A blob could not be tagged, so nothing keeps it from the next garbage
    /// collection.
    #[error("could not tag {hash} as {tag}")]
    Keep {
        hash: ContentHash,
        tag: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A tag could not be deleted, so the blob is still kept for that reason.
    #[error("could not delete the tag {tag}")]
    Release {
        tag: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The blob store did not answer a read of its tags.
    #[error("the blob store did not answer")]
    NotAnswering {
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The tags for one reason could not be listed.
    #[error("could not list the tags under {prefix}")]
    ListKept {
        prefix: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A blob could not be written out to a file.
    ///
    /// Carries the target as well as the hash because every likely cause is
    /// about the target rather than the blob — a directory that does not
    /// exist, a path that is not writable — and an error naming only the hash
    /// would send whoever reads it to the wrong half of the operation.
    #[error("could not write {hash} to {}", target.display())]
    Export {
        hash: ContentHash,
        target: std::path::PathBuf,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A file appeared at the target while the blob was being written out;
    /// it was left as it is, and the copy was not installed.
    #[error("{} appeared while this file was being written; it was left as it is", target.display())]
    TargetTaken { target: std::path::PathBuf },

    /// A fetch went past the size the catalogue gives its blob, so it was
    /// stopped before it could write more than was made room for.
    #[error(
        "{hash} is larger than the {declared} bytes the catalogue gives it; its fetch was stopped"
    )]
    LargerThanDeclared { hash: ContentHash, declared: u64 },

    /// What the store wrote out does not hash to the blob: its copy is
    /// damaged, and nothing was left at the target.
    #[error("this node's stored copy of {hash} is damaged: its bytes do not match their hash")]
    DamagedCopy { hash: ContentHash },

    /// A damaged copy could not be put right: no provider served a copy that
    /// verifies, or it could not be written over the store's.
    #[error("could not repair this node's copy of {hash}")]
    Repair {
        hash: ContentHash,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

// `BindError` is large enough that returning it unboxed would bloat every
// Result in the crate; clippy's `result_large_err` agrees. A manual `From`
// keeps `?` working at the call sites.
impl From<BindError> for NetError {
    fn from(source: BindError) -> Self {
        Self::Bind(Box::new(source))
    }
}

impl NetError {
    /// Classifies a failure from talking to `peer`.
    ///
    /// The single point where a transport error becomes a `NetError`, so the
    /// "was this a policy refusal?" question is asked once rather than at every
    /// call site.
    pub fn peer<E>(peer: MemberId, source: E) -> Self
    where
        E: IsRejection + std::error::Error + Send + Sync + 'static,
    {
        if source.is_rejection() {
            Self::Rejected {
                peer,
                by_remote: source.is_remote_rejection(),
            }
        } else {
            Self::Peer {
                peer,
                source: Box::new(source),
            }
        }
    }
}

/// Whether a transport failure means "refused by an allowlist".
///
/// Two shapes mean that, and which one surfaces is not fixed. Our own
/// `before_connect` hook refuses to dial before a packet leaves the machine; a
/// remote's `after_handshake` hook closes the connection *after* it looks
/// established, so the initiator may well see `connect` succeed and fail on its
/// first stream operation instead. `is_rejection` covers both; callers deciding
/// whether the remote expelled them must use `is_remote_rejection` instead.
///
/// Implemented per concrete error type rather than by downcasting an
/// `Error` chain, so that a change in iroh's error shape breaks the build
/// instead of silently ceasing to recognise rejections — a failure that would
/// leave enforcement working while its reporting quietly degraded.
pub trait IsRejection {
    fn is_rejection(&self) -> bool;

    /// Whether the refusal came from the remote endpoint, rather than our
    /// own outgoing allowlist. Only a remote refusal can imply expulsion.
    fn is_remote_rejection(&self) -> bool {
        self.is_rejection()
    }
}

/// The base case: every other implementation eventually delegates here.
impl IsRejection for ConnectionError {
    fn is_rejection(&self) -> bool {
        matches!(self, Self::ApplicationClosed(close) if close.error_code == close_code::NOT_A_MEMBER)
    }
}

impl IsRejection for ConnectError {
    fn is_rejection(&self) -> bool {
        match self {
            Self::Connect { source, .. } => source.is_rejection(),
            Self::Connection { source, .. } => source.is_rejection(),
            // `#[non_exhaustive]`, so a catch-all is unavoidable here.
            _ => false,
        }
    }

    /// Only an established connection can carry the remote's close: a
    /// refused dial is our own allowlist's.
    fn is_remote_rejection(&self) -> bool {
        match self {
            Self::Connection { source, .. } => source.is_remote_rejection(),
            _ => false,
        }
    }
}

impl IsRejection for ConnectWithOptsError {
    fn is_rejection(&self) -> bool {
        // Our own hook declined to dial a non-member.
        matches!(self, Self::LocallyRejected { .. })
    }

    fn is_remote_rejection(&self) -> bool {
        false
    }
}

impl IsRejection for WriteError {
    fn is_rejection(&self) -> bool {
        match self {
            Self::ConnectionLost(source) => source.is_rejection(),
            Self::Stopped(_) | Self::ClosedStream | Self::ZeroRttRejected => false,
        }
    }
}

impl IsRejection for ReadToEndError {
    fn is_rejection(&self) -> bool {
        match self {
            Self::Read(source) => source.is_rejection(),
            Self::TooLong => false,
        }
    }
}

impl IsRejection for ReadError {
    fn is_rejection(&self) -> bool {
        match self {
            Self::ConnectionLost(source) => source.is_rejection(),
            Self::Reset(_) | Self::ClosedStream | Self::ZeroRttRejected => false,
        }
    }
}

impl IsRejection for ClosedStream {
    fn is_rejection(&self) -> bool {
        // Finishing a stream that is already closed says nothing about why.
        false
    }
}

#[cfg(test)]
mod tests {
    use iroh::endpoint::ApplicationClose;

    use super::*;

    fn closed_with(error_code: iroh::endpoint::VarInt) -> ConnectionError {
        ConnectionError::ApplicationClosed(ApplicationClose {
            error_code,
            reason: b"closed".to_vec().into(),
        })
    }

    #[test]
    fn only_a_close_as_not_a_member_is_the_remotes_rejection() {
        assert!(closed_with(close_code::NOT_A_MEMBER).is_remote_rejection());
        assert!(!closed_with(close_code::NOT_A_VOTER).is_remote_rejection());
        assert!(!ConnectionError::TimedOut.is_remote_rejection());
    }

    #[test]
    fn a_connection_closed_as_not_a_member_is_the_remotes_rejection() {
        let rejected = ConnectError::from(closed_with(close_code::NOT_A_MEMBER));
        assert!(rejected.is_rejection() && rejected.is_remote_rejection());
        assert!(!ConnectError::from(ConnectionError::TimedOut).is_remote_rejection());
    }
}
