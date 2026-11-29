//! Who is online, and which items this node holds — what its heartbeat says
//! (phase 4's D4 and D6).
//!
//! The heartbeat is [`Availability`]; the rest of this file is the set its
//! holdings are read from.
//!
//! **A set this node keeps, not a question asked per row.** Whether an item is
//! held changes only when its files do — a download lands, its file list
//! arrives — and each of those passes through something
//! that can say so: the projection, which reads every item the document
//! changes, and `library.download`, which knows when a fetch is done. Asking
//! the blob store on every read instead would be one lookup per file per row
//! of every listing.
//!
//! In memory only, like everything about availability (§5.6): the projection's
//! replay at every start fills it again.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use distlib_core::{Item, ItemId, KeepReason};
use futures_lite::stream::StreamExt as _;
use iroh_blobs::{Hash, api::Store as BlobStore, api::proto::BlobStatus};
use tokio::{sync::watch, time::Instant};

use crate::error::{Result, SyncError};

mod ask_order;
mod heartbeat;
mod holders;
mod online;
mod rejoin;
mod statement;

pub use ask_order::ask_order;
pub use heartbeat::{Availability, Sources, topic_for};
pub use holders::SoleHolder;

/// The items every one of whose files is complete in this node's store, and
/// whether each is announced.
///
/// Cheap to clone; every clone is the same set.
#[derive(Debug, Clone)]
pub struct Holdings {
    blobs: BlobStore,
    held: Arc<Mutex<HashMap<ItemId, Copy>>>,
    /// When the set last changed — what the heartbeat waits on to say so,
    /// and how long it has been quiet (D5).
    changed: Arc<watch::Sender<Instant>>,
}

/// Whether a held item's copy is announced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Copy {
    Announced,
    /// Damaged and being repaired (6b-2): still held and kept here, but not
    /// announced, so no other member counts it.
    Withheld,
}

impl Holdings {
    /// An empty set, for the items whose content is in `blobs`.
    ///
    /// The catalogue makes the one a node uses; public for tests that need a
    /// set without one.
    pub fn new(blobs: BlobStore) -> Self {
        Self {
            blobs,
            held: Arc::default(),
            changed: Arc::new(watch::Sender::new(Instant::now())),
        }
    }

    /// Works out again whether `item` is held, and records the answer.
    ///
    /// Held means **every one of its files is complete here and kept for
    /// the item**.
    ///
    /// **Kept, not only here**: a file whose tags are released, an evicted
    /// item's, stays complete until the next collection deletes it, and is
    /// not held meanwhile. A file kept only by another item's tag counts as
    /// not held either, which under-claims rather than over-claims.
    pub async fn recheck(&self, item: &Item) -> Result<bool> {
        // Collected first: an iterator of closures held across the await
        // below would make this future not `Send`.
        let files: Vec<Hash> = item
            .files
            .keys()
            .map(|hash| Hash::from_bytes(*hash.as_bytes()))
            .collect();
        let kept = self.kept_for(item.id).await?;
        let mut held = files.iter().all(|hash| kept.contains(hash));
        for hash in files.into_iter().take_while(|_| held) {
            let status = self
                .blobs
                .blobs()
                .status(hash)
                .await
                .map_err(SyncError::content("asked whether an item's file is here"))?;
            if !matches!(status, BlobStatus::Complete { .. }) {
                held = false;
                break;
            }
        }

        // One insert or remove: a panic elsewhere cannot leave this half done.
        let mut set = self.lock();
        let changed = if held {
            let new = !set.contains_key(&item.id);
            set.entry(item.id).or_insert(Copy::Announced);
            new
        } else {
            set.remove(&item.id).is_some()
        };
        drop(set);
        if changed {
            tracing::debug!(item = %item.id, held, "holdings changed");
            self.changed.send_replace(Instant::now());
        }
        Ok(held)
    }

    /// The blobs some tag keeps for `item`, whatever the reason.
    async fn kept_for(&self, item: ItemId) -> Result<HashSet<Hash>> {
        const DOING: &str = "listed what is kept for an item";
        let mut kept = HashSet::new();
        for reason in KeepReason::ALL {
            let mut tags = self
                .blobs
                .tags()
                .list_prefix(reason.item_prefix(item))
                .await
                .map_err(SyncError::content(DOING))?;
            while let Some(tag) = tags.next().await {
                kept.insert(tag.map_err(SyncError::content(DOING))?.hash);
            }
        }
        Ok(kept)
    }

    /// Records that `item` is no longer held: its blobs are let go of, and
    /// go at the next collection.
    pub fn forget(&self, item: ItemId) {
        let removed = self.lock().remove(&item).is_some();
        if removed {
            self.changed.send_replace(Instant::now());
        }
    }

    /// Stops announcing each of `items` held here, as its copy is damaged
    /// (6b-2); it is still held, and kept.
    pub fn withhold(&self, items: &[ItemId]) {
        self.set_copies(items, Copy::Withheld);
    }

    /// Announces each of `items` held here again, its copy put right.
    pub fn announce_again(&self, items: &[ItemId]) {
        self.set_copies(items, Copy::Announced);
    }

    /// Sets each of `items` held here to `copy`, telling a change once.
    fn set_copies(&self, items: &[ItemId], copy: Copy) {
        let mut set = self.lock();
        let changed = items.iter().fold(false, |changed, item| {
            let replaced = set
                .get_mut(item)
                .is_some_and(|held| std::mem::replace(held, copy) != copy);
            changed | replaced
        });
        drop(set);
        if changed {
            self.changed.send_replace(Instant::now());
        }
    }

    /// Whether this node holds `item`, as last worked out.
    pub fn holds(&self, item: ItemId) -> bool {
        self.lock().contains_key(&item)
    }

    /// Every item held, as last worked out.
    pub fn held(&self) -> HashSet<ItemId> {
        self.lock().keys().copied().collect()
    }

    /// Every item held whose copy is announced: what the heartbeat says.
    pub fn announced(&self) -> HashSet<ItemId> {
        self.lock()
            .iter()
            .filter(|(_, copy)| **copy == Copy::Announced)
            .map(|(item, _)| *item)
            .collect()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<ItemId, Copy>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// When the set last changed; wakes whoever waits on it at each change,
    /// and only at a change — a recheck that finds what was known is none.
    pub fn changes(&self) -> watch::Receiver<Instant> {
        self.changed.subscribe()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

    use distlib_core::{ContentHash, FileRecord};
    use iroh_blobs::store::mem::MemStore;

    use super::*;

    /// The heartbeat beats on a change, so a recheck that finds what was
    /// known — every item of a replay — must not look like one. Held is
    /// complete and kept.
    #[tokio::test]
    async fn only_a_change_to_the_set_is_signalled() {
        let store = MemStore::new();
        let holdings = Holdings::new((*store).clone());
        let mut changes = holdings.changes();
        let content = store.add_bytes(b"dune".to_vec()).await.unwrap().hash;
        let hash = ContentHash::from_bytes(*content.as_bytes());
        let mut item = Item::new(ItemId::from_content_hashes(&[*hash.as_bytes()]));
        item.files.insert(hash, file_record("dune.epub"));

        assert!(
            !holdings.recheck(&item).await.unwrap(),
            "complete, but kept by nothing"
        );
        assert!(!changes.has_changed().unwrap(), "not held, as before: none");
        let tag = KeepReason::Cache.tag(item.id, *item.files.keys().next().unwrap());
        store.tags().set(tag, content).await.unwrap();

        assert!(holdings.recheck(&item).await.unwrap());
        assert!(changes.has_changed().unwrap(), "held: a change");
        changes.borrow_and_update();
        assert!(holdings.recheck(&item).await.unwrap());
        assert!(!changes.has_changed().unwrap(), "held still: none");
        assert_eq!(holdings.held(), HashSet::from([item.id]));

        // Forgotten while its bytes are still here, as an eviction leaves it.
        holdings.forget(item.id);
        assert!(!holdings.holds(item.id));
        assert!(changes.has_changed().unwrap(), "forgotten: a change");
        changes.borrow_and_update();
        holdings.forget(item.id);
        assert!(!changes.has_changed().unwrap(), "forgotten again: none");
    }

    /// A damaged copy is withheld from what is announced, and held still;
    /// put right, it is announced again. Each is one change, and an item not
    /// held is neither.
    #[tokio::test]
    async fn a_withheld_copy_is_held_but_not_announced_until_announced_again() {
        let store = MemStore::new();
        let holdings = Holdings::new((*store).clone());
        let content = store.add_bytes(b"dune".to_vec()).await.unwrap().hash;
        let hash = ContentHash::from_bytes(*content.as_bytes());
        let mut item = Item::new(ItemId::from_content_hashes(&[*hash.as_bytes()]));
        item.files.insert(hash, file_record("dune.epub"));
        let tag = KeepReason::Cache.tag(item.id, hash);
        store.tags().set(tag, content).await.unwrap();
        assert!(holdings.recheck(&item).await.unwrap());
        let mut changes = holdings.changes();
        let stranger = ItemId::from_bytes([9; 32]);

        holdings.withhold(&[item.id, stranger]);
        assert!(changes.has_changed().unwrap(), "withheld: a change");
        changes.borrow_and_update();
        assert!(holdings.holds(item.id));
        assert!(holdings.announced().is_empty());
        holdings.withhold(&[item.id]);
        assert!(!changes.has_changed().unwrap(), "withheld again: none");
        assert!(holdings.recheck(&item).await.unwrap());
        assert!(
            holdings.announced().is_empty(),
            "a recheck keeps it withheld"
        );

        holdings.announce_again(&[item.id]);
        assert!(changes.has_changed().unwrap(), "announced again: a change");
        assert_eq!(holdings.announced(), HashSet::from([item.id]));
        assert!(!holdings.holds(stranger), "an item not held stays so");
    }

    fn file_record(filename: &str) -> FileRecord {
        FileRecord {
            format: "epub".to_owned(),
            size: 4,
            filename: filename.to_owned(),
            seq: None,
            disc: None,
            title: None,
            duration: None,
        }
    }
}
