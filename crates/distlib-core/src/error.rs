//! The error type shared by everything in `distlib-core`.

use std::path::PathBuf;

use thiserror::Error;

/// The result of any fallible operation in this crate.
pub type Result<T> = std::result::Result<T, CoreError>;

/// Errors produced while loading identity, configuration or paths.
#[derive(Debug, Error)]
pub enum CoreError {
    /// A filesystem operation failed. `action` reads as a verb phrase so the
    /// message says what was being attempted, not merely that I/O failed.
    #[error("could not {action} {path}")]
    Io {
        action: &'static str,
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    /// A string did not parse as the identifier it claimed to be.
    #[error("invalid {kind}: {value}")]
    InvalidId { kind: &'static str, value: String },

    /// Configuration could not be read or did not match the schema.
    #[error("invalid configuration")]
    Config(#[source] Box<figment::Error>),

    /// The data directory is chosen before the config file is read, so it
    /// cannot also be set inside it.
    #[error(
        "`data_dir` cannot be set in the config file {path}; \
         use --data-dir or the DISTLIB_DATA_DIR environment variable"
    )]
    DataDirInConfig { path: PathBuf },

    /// No platform data directory could be determined and none was given.
    #[error("could not determine a default data directory; pass --data-dir")]
    NoDataDir,

    /// The data directory was written by a newer build.
    #[error(
        "the data directory {path} is in format {found}, written by a newer distlib; \
         this build reads format {supported} at most, and downgrades are not supported: \
         run the newer build"
    )]
    DataDirTooNew {
        path: PathBuf,
        found: u32,
        supported: u32,
    },

    /// The data directory's format file holds no format this build knows.
    #[error("{path} holds {text:?}, which is not a data format")]
    BadDataFormat { path: PathBuf, text: String },

    /// A string that was meant to be a join ticket is not one.
    #[error("that is not a valid join ticket: {reason}")]
    MalformedTicket { reason: String },

    /// The API token file exists but holds nothing.
    #[error("api token {path} is empty; delete it and restart to generate a new one")]
    EmptyToken { path: PathBuf },

    /// The operating system would not provide randomness.
    #[error("could not generate a random token: {message}")]
    Random { message: String },

    /// A file that must be private is readable by other users.
    #[error("{path} is accessible to other users (mode {mode:04o}); expected 0600")]
    NotPrivate { path: PathBuf, mode: u32 },

    /// The secret key file is not a bare 32-byte ed25519 key.
    #[error("secret key {path} is {len} bytes; expected 32")]
    MalformedKey { path: PathBuf, len: usize },

    /// A secret key file already exists and overwriting was not requested.
    #[error("secret key {path} already exists; pass --force to replace it")]
    KeyExists { path: PathBuf },

    /// A member's announced address is not signed by the member it names.
    ///
    /// Data rather than a bug: these arrive over gossip, relayed by whoever
    /// happened to carry them, so a bad one says something about the group
    /// rather than about this node.
    #[error("the address announced for {member} is not signed by them")]
    BadAddressSignature { member: crate::id::MemberId },

    /// An address statement could not be encoded for signing or checking.
    #[error("could not encode an address statement")]
    AddressEncoding(#[from] postcard::Error),

    /// A heartbeat is not signed by the member whose address it carries, or
    /// not for this group.
    ///
    /// Data rather than a bug, like [`Self::BadAddressSignature`]: heartbeats
    /// arrive relayed over gossip.
    #[error("the heartbeat from {member} is not signed by them for this group")]
    BadHeartbeatSignature { member: crate::id::MemberId },

    /// A heartbeat is bigger than a gossip frame can safely carry.
    #[error("a heartbeat of {size} bytes is over the {max}-byte limit")]
    HeartbeatTooLarge { size: usize, max: usize },

    /// A heartbeat could not be encoded, or what arrived is not one.
    #[error("could not encode or decode a heartbeat")]
    HeartbeatEncoding(#[source] postcard::Error),

    /// A member's published list of held items cannot be read.
    #[error("a base list cannot be read: {reason}")]
    BadBaseList { reason: &'static str },

    /// A command that must not invent an identity was pointed at a data
    /// directory that holds none.
    #[error(
        "no identity in {path}; run `distlib init` first \
         (`distlib whoami` also creates one)"
    )]
    NoIdentity { path: PathBuf },

    /// A rating is one to five.
    #[error("a rating is from 1 to 5, not {value}")]
    InvalidRating { value: u8 },

    /// A text a member wrote — a review, a note — is over its limit.
    #[error("a {what} of {len} bytes is over the {max}-byte limit")]
    TextTooLong {
        what: &'static str,
        len: usize,
        max: usize,
    },
}

/// `error` and what caused it, each after the one it caused, as `anyhow`
/// prints a chain: most messages here do not name their cause.
pub fn with_causes(error: &dyn std::error::Error) -> String {
    std::iter::successors(Some(error), |error| error.source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}

impl CoreError {
    /// Attaches the path and the attempted action to an [`std::io::Error`].
    ///
    /// `std::io::Error` carries no path, so bare `?` propagation would produce
    /// "permission denied" with nothing to act on.
    pub(crate) fn io(
        action: &'static str,
        path: impl Into<PathBuf>,
    ) -> impl FnOnce(std::io::Error) -> Self {
        move |source| Self::Io {
            action,
            path: path.into(),
            source,
        }
    }
}

// `figment::Error` is large enough to bloat every Result in the crate, so it is
// boxed. A manual `From` keeps `?` working at the call sites.
impl From<figment::Error> for CoreError {
    fn from(source: figment::Error) -> Self {
        Self::Config(Box::new(source))
    }
}
