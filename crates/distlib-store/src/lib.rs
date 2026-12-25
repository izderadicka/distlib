//! The read model of §5.4: the catalogue, projected into SQLite and a search
//! index.
//!
//! The document keeps the last write per key, which merges well and queries
//! badly, so this is an index derived from it, and rebuilt from it at need.
//!
//! **The projection re-reads, it does not apply deltas.** A change says which
//! item to look at, and that whole item is read and written over its rows, so
//! neither repeating changes nor their order matters (§10).
//!
//! **What is here is a pure function of what the document holds now.** While a
//! newer title's bytes are still on their way, the item reads with no title,
//! and so it is projected. Keeping the old one would make the rows depend on
//! what this node happened to see, and two nodes could differ for good.

pub mod error;
pub mod index;
pub mod projection;
pub mod schema;
pub mod store;
mod waiting;

pub use error::{Result, StoreError};
pub use index::SearchIndex;
pub use projection::{Projection, ProjectionHandle, ReadModelStatus, ReindexRequest, Reindexed};
pub use store::{
    BookmarkFilter, ListedBookmark, Page, Store, StoredBookmark, StoredItem, StoredMember,
    StoredWish, Upserted,
};
