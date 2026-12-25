//! Transport layer: the iroh endpoint, the gossip over it, the ALPN registry
//! and the protocols spoken between members.
//!
//! [`Transport`] is the endpoint and gossip every subsystem speaks on, and
//! [`serve`] brings their handlers together on one router.
//!
//! Membership is enforced in one place, [`hooks::AllowlistHooks`] on the
//! endpoint itself, so it covers the protocols of other crates too.

pub mod addresses;
pub mod allowlist;
pub mod alpn;
pub mod blobs;
pub mod connections;
pub mod directory;
pub mod endpoint;
pub mod error;
pub mod hooks;
pub mod node;
pub mod pacer;
pub mod ping;
pub mod router;
pub mod transport;

pub use addresses::AddressBook;
pub use allowlist::{Allowlist, AllowlistWriter, allowlist};
pub use blobs::Blobs;
pub use connections::Connections;
pub use directory::Directory;
pub use endpoint::build_endpoint;
pub use error::{IsRejection, NetError, Result};
pub use hooks::{AllowlistHooks, NOT_A_VOTER_REASON, close_code};
pub use node::Node;
pub use pacer::BytePacer;
pub use router::{Protocols, serve};
pub use transport::{Transport, spawn_gossip};
