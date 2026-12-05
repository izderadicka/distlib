//! What keeps the catalogue's values through a garbage collection pass.
//!
//! A pass asks the documents which values their entries reference, then lists
//! tags and temporary tags, then deletes every other blob. iroh-docs writes an
//! entry by importing its value under a temporary tag, inserting the entry and
//! dropping the tag: a write between the documents' answer and the tag listing
//! is in neither, and loses its value (5f-7c, `tests/collection.rs`). So each
//! of this node's writes keeps its value's temporary tag until the next pass
//! begins: its entry is in by then, and the documents' answer has it.
//!
//! **Once collection has stopped, nothing is held.** iroh-blobs stops
//! collecting after a pass fails (C42), no pass begins to let go of what is
//! held, and with nothing deleted nothing needs keeping.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use iroh_blobs::{api::TempTag, store::ProtectCb};
use iroh_docs::engine::ProtectCallbackHandler;
use tokio::time::Instant;

/// Collection counts as stopped once no pass has begun for this many
/// collection intervals.
pub const COLLECTION_STOPPED_AFTER_INTERVALS: u32 = 2;

/// The catalogue's half of a blob store's protect callback: the documents'
/// handler, and the values of this node's writes since the last pass began.
#[derive(Debug)]
pub struct CatalogueProtection {
    pub(crate) documents: ProtectCallbackHandler,
    pub(crate) writes: WritesSinceTheLastPass,
}

impl CatalogueProtection {
    /// The protection, and the callback for the blob store's `GcConfig`,
    /// whose pass runs every `gc_interval`.
    pub fn new(gc_interval: Duration) -> (Self, ProtectCb) {
        let (documents, referenced_by_documents) = ProtectCallbackHandler::new();
        let writes = WritesSinceTheLastPass::new(gc_interval * COLLECTION_STOPPED_AFTER_INTERVALS);
        let unseen = writes.clone();
        let protected: ProtectCb = Arc::new(move |live| {
            // Each of these entries is in already, so the documents' answer,
            // asked after, has its value.
            unseen.release();
            referenced_by_documents(live)
        });
        (Self { documents, writes }, protected)
    }
}

/// The temporary tags of the values this node wrote since the last pass
/// began.
#[derive(Debug, Clone)]
pub(crate) struct WritesSinceTheLastPass {
    held: Arc<Mutex<HeldWrites>>,
    collection_stopped_after: Duration,
}

#[derive(Debug)]
struct HeldWrites {
    values: Vec<TempTag>,
    /// When the last pass began, or when this was made, before the first.
    last_pass_began: Instant,
}

impl WritesSinceTheLastPass {
    fn new(collection_stopped_after: Duration) -> Self {
        let held = HeldWrites {
            values: Vec::new(),
            last_pass_began: Instant::now(),
        };
        Self {
            held: Arc::new(Mutex::new(held)),
            collection_stopped_after,
        }
    }

    /// Keeps `value` until the next pass begins, unless collection has
    /// stopped: then it lets go of `value` and of every value kept so far.
    pub(crate) fn hold(&self, value: TempTag) {
        let mut held = self.lock();
        if held.last_pass_began.elapsed() < self.collection_stopped_after {
            held.values.push(value);
            return;
        }
        let released = std::mem::take(&mut held.values);
        drop(held);
        drop((released, value));
    }

    /// Lets go of every value kept so far, as a pass begins.
    fn release(&self) {
        let mut held = self.lock();
        held.last_pass_began = Instant::now();
        let released = std::mem::take(&mut held.values);
        drop(held);
        drop(released);
    }

    fn lock(&self) -> MutexGuard<'_, HeldWrites> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use iroh_blobs::store::mem::MemStore;

    use super::*;

    const GC_INTERVAL: Duration = Duration::from_secs(600);

    async fn a_value(blobs: &MemStore) -> TempTag {
        blobs
            .add_bytes(b"Dune".as_slice())
            .temp_tag()
            .await
            .expect("a memory store takes bytes")
    }

    fn held(protection: &CatalogueProtection) -> usize {
        protection.writes.lock().values.len()
    }

    #[tokio::test]
    async fn the_values_held_are_let_go_when_a_pass_begins() {
        let blobs = MemStore::new();
        let (protection, protected) = CatalogueProtection::new(GC_INTERVAL);
        protection.writes.hold(a_value(&blobs).await);

        // Let go as the pass asks, before the documents answer.
        drop(protected(&mut HashSet::new()));

        assert_eq!(held(&protection), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_held_while_collection_has_stopped() {
        let blobs = MemStore::new();
        let (protection, protected) = CatalogueProtection::new(GC_INTERVAL);
        protection.writes.hold(a_value(&blobs).await);
        assert_eq!(held(&protection), 1);

        tokio::time::sleep(GC_INTERVAL * COLLECTION_STOPPED_AFTER_INTERVALS).await;
        protection.writes.hold(a_value(&blobs).await);
        assert_eq!(held(&protection), 0);

        // A pass that begins after all, a slow one, holds again.
        drop(protected(&mut HashSet::new()));
        protection.writes.hold(a_value(&blobs).await);
        assert_eq!(held(&protection), 1);
    }
}
