//! The group's catalogue, and the only crate that knows how it is replicated.
//!
//! §5.1's rule, and the reason this crate exists: iroh-docs and iroh-blobs are
//! wrapped, not exposed. iroh-blobs says of itself that it is not production
//! quality yet, and the version that is cannot be reached from iroh 1.0 — so
//! the mitigation is containment. Everything above this sees typed records and
//! hashes, and if either crate has to be replaced, one layer is replaced.

pub mod availability;
pub mod catalogue;
pub mod changes;
pub mod error;
pub mod protection;

pub use availability::{Availability, Holdings, Sources};
pub use catalogue::{
    Catalogue, CatalogueStorage, ImportedFile, ItemBookmarks, ReadBookmark, ReadItem, ReadWish,
    RecordedFailure, alpns, catalogue_key,
};
pub use changes::{Batch, Changes, LastSync, SyncState};
pub use error::{Result, SyncError};
pub use protection::{COLLECTION_STOPPED_AFTER_INTERVALS, CatalogueProtection};
