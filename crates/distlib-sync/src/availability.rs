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
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use distlib_core::{ContentHash, Item, ItemId, KeepReason};
use futures_lite::stream::StreamExt as _;
use iroh_blobs::{Hash, api::Store as BlobStore, api::proto::BlobStatus};
use tokio::{sync::watch, time::Instant};

use crate::error::{Result, SyncError};

mod ask_order;
mod beat_rate;
mod heartbeat;
mod holders;
mod online;
mod rejoin;
mod statement;

pub use ask_order::ask_order;
pub use heartbeat::{Availability, Sources, topic_for};
pub use holders::SoleHolder;

/// The items every one of whose files is complete in this node's store, and
/// which of them are announced.
///
/// Cheap to clone; every clone is the same set.
#[derive(Debug, Clone)]
pub struct Holdings {
    blobs: BlobStore,
    state: Arc<Mutex<State>>,
    /// When the set last changed — what the heartbeat waits on to say so,
    /// and how long it has been quiet (D5).
    changed: Arc<watch::Sender<Instant>>,
}

#[derive(Debug, Default)]
struct State {
    held: HashSet<ItemId>,
    /// Blobs found damaged and not put right yet (6b-2), with the items they
    /// are files of: those are held and kept here still, but not announced,
    /// so no other member counts them.
    damaged: HashMap<ContentHash, HashSet<ItemId>>,
}

impl State {
    fn withheld(&self) -> HashSet<ItemId> {
        self.damaged.values().flatten().copied().collect()
    }
}

impl Holdings {
    /// An empty set, for the items whose content is in `blobs`.
    ///
    /// The catalogue makes the one a node uses; public for tests that need a
    /// set without one.
    pub fn new(blobs: BlobStore) -> Self {
        Self {
            blobs,
            state: Arc::default(),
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
        let blobs = item.blobs();
        let files: Vec<Hash> = blobs
            .iter()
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
        let mut state = self.lock();
        let changed = if held {
            // A file found damaged before stays so, whatever happened to the
            // item since.
            for (blob, items) in &mut state.damaged {
                if blobs.contains(blob) {
                    items.insert(item.id);
                }
            }
            state.held.insert(item.id)
        } else {
            state.held.remove(&item.id)
        };
        drop(state);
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

    /// Whether every one of `files`, each a file of an item, is still kept
    /// for that item by a tag that points at it: what a clean stop left held,
    /// against a blob store that may have been lost, or put back from an
    /// older copy, since (#310). One listing of the tags.
    pub async fn all_files_still_kept(
        &self,
        files: &BTreeSet<(ItemId, ContentHash)>,
    ) -> Result<bool> {
        const DOING: &str = "listed what is kept";
        let mut kept = HashSet::new();
        for reason in KeepReason::ALL {
            let mut tags = self
                .blobs
                .tags()
                .list_prefix(reason.prefix())
                .await
                .map_err(SyncError::content(DOING))?;
            while let Some(tag) = tags.next().await {
                let tag = tag.map_err(SyncError::content(DOING))?;
                let named = std::str::from_utf8(tag.name.as_ref())
                    .ok()
                    .and_then(|name| reason.parse(name));
                if let Some((item, blob)) = named
                    && blob.as_bytes() == tag.hash.as_bytes()
                {
                    kept.insert((item, blob));
                }
            }
        }
        Ok(files.iter().all(|file| kept.contains(file)))
    }

    /// Takes `items` as held without checking them: what a clean stop left
    /// held, with nothing changed in the store since (6g-8b2).
    pub fn restore(&self, items: impl IntoIterator<Item = ItemId>) {
        self.lock().held.extend(items);
        self.changed.send_replace(Instant::now());
    }

    /// Records that `item` is no longer held: its blobs are let go of, and
    /// go at the next collection.
    pub fn forget(&self, item: ItemId) {
        let removed = self.lock().held.remove(&item);
        if removed {
            self.changed.send_replace(Instant::now());
        }
    }

    /// Records `blob`, a file of `items`, as damaged (6b-2): until
    /// [`Self::repaired`], none of them is announced, though each is still
    /// held, and kept.
    pub fn damaged(&self, blob: ContentHash, items: &[ItemId]) {
        self.lock()
            .damaged
            .entry(blob)
            .or_default()
            .extend(items.iter().copied());
        self.changed.send_replace(Instant::now());
    }

    /// Records `blob` as put right, or no longer here: its items are announced
    /// again, unless another of their files is damaged.
    pub fn repaired(&self, blob: ContentHash) {
        if self.lock().damaged.remove(&blob).is_some() {
            self.changed.send_replace(Instant::now());
        }
    }

    /// How many blobs are recorded damaged and not put right yet.
    pub fn damaged_blobs(&self) -> usize {
        self.lock().damaged.len()
    }

    /// Whether this node holds `item`, as last worked out.
    pub fn holds(&self, item: ItemId) -> bool {
        self.lock().held.contains(&item)
    }

    /// Every item held, as last worked out.
    pub fn held(&self) -> HashSet<ItemId> {
        self.lock().held.clone()
    }

    /// Every item held and announced: what the heartbeat says.
    pub fn announced(&self) -> HashSet<ItemId> {
        let state = self.lock();
        let withheld = state.withheld();
        state.held.difference(&withheld).copied().collect()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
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
        item.files.insert("dune.epub".to_owned(), file_record(hash));

        assert!(
            !holdings.recheck(&item).await.unwrap(),
            "complete, but kept by nothing"
        );
        assert!(!changes.has_changed().unwrap(), "not held, as before: none");
        let tag = KeepReason::Cache.tag(item.id, item.files.values().next().unwrap().blob);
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

    /// A clean stop's holdings are still kept only file by file (#310): a
    /// file kept for another item does not count, nor does a tag whose name
    /// says one file and points at another.
    #[tokio::test]
    async fn every_file_still_kept_is_each_file_kept_for_its_item() {
        let store = MemStore::new();
        let holdings = Holdings::new((*store).clone());
        let [one, two, other] = [b"one".as_slice(), b"two", b"other"];
        let mut hashes = Vec::new();
        for content in [one, two, other] {
            hashes.push(store.add_bytes(content.to_vec()).await.unwrap().hash);
        }
        let [one, two, other] = hashes[..] else {
            unreachable!("three blobs")
        };
        let file = |hash: Hash| ContentHash::from_bytes(*hash.as_bytes());
        let (item, elsewhere) = (ItemId::from_bytes([1; 32]), ItemId::from_bytes([2; 32]));
        let files = BTreeSet::from([(item, file(one)), (item, file(two))]);
        let tags = store.tags();
        tags.set(KeepReason::Cache.tag(item, file(one)), one)
            .await
            .unwrap();
        tags.set(KeepReason::Own.tag(elsewhere, file(two)), two)
            .await
            .unwrap();
        assert!(
            !holdings.all_files_still_kept(&files).await.unwrap(),
            "two is kept for another item"
        );

        tags.set(KeepReason::Custody.tag(item, file(two)), other)
            .await
            .unwrap();
        assert!(
            !holdings.all_files_still_kept(&files).await.unwrap(),
            "the tag points elsewhere"
        );

        tags.set(KeepReason::Custody.tag(item, file(two)), two)
            .await
            .unwrap();
        assert!(holdings.all_files_still_kept(&files).await.unwrap());
    }

    /// An item with a file found damaged is held but not announced until
    /// every damaged file of it is put right, and stays so through being
    /// forgotten and held again (6b-2b).
    #[tokio::test]
    async fn an_item_with_a_damaged_file_is_held_but_not_announced_until_each_is_repaired() {
        let store = MemStore::new();
        let holdings = Holdings::new((*store).clone());
        let mut item = Item::new(ItemId::from_bytes([1; 32]));
        let mut files = Vec::new();
        for (name, content) in [
            ("dune.epub", b"dune".as_slice()),
            ("dune.mp3", b"dune, read aloud"),
        ] {
            let added = store.add_bytes(content.to_vec()).await.unwrap().hash;
            let hash = ContentHash::from_bytes(*added.as_bytes());
            item.files.insert(name.to_owned(), file_record(hash));
            store
                .tags()
                .set(KeepReason::Cache.tag(item.id, hash), added)
                .await
                .unwrap();
            files.push(hash);
        }
        let [text, audio] = files[..] else {
            unreachable!("two files")
        };
        assert!(holdings.recheck(&item).await.unwrap());
        let mut changes = holdings.changes();

        holdings.damaged(text, &[item.id]);
        holdings.damaged(audio, &[item.id]);
        assert!(changes.has_changed().unwrap(), "damaged: a change");
        assert_eq!(holdings.damaged_blobs(), 2);
        assert!(holdings.holds(item.id), "held and kept still");
        assert!(holdings.announced().is_empty());

        holdings.forget(item.id);
        assert!(holdings.recheck(&item).await.unwrap());
        holdings.repaired(text);
        assert!(
            holdings.announced().is_empty(),
            "held again, and its other file still damaged"
        );

        changes.borrow_and_update();
        holdings.repaired(audio);
        assert!(changes.has_changed().unwrap(), "repaired: a change");
        assert_eq!(holdings.announced(), HashSet::from([item.id]));
        changes.borrow_and_update();
        holdings.repaired(audio);
        assert!(!changes.has_changed().unwrap(), "repaired again: none");
    }

    /// A file found damaged before its item is held keeps that item from
    /// being announced once it is.
    #[tokio::test]
    async fn an_item_held_after_its_file_was_found_damaged_is_not_announced() {
        let store = MemStore::new();
        let holdings = Holdings::new((*store).clone());
        let added = store.add_bytes(b"dune".to_vec()).await.unwrap().hash;
        let hash = ContentHash::from_bytes(*added.as_bytes());
        let mut item = Item::new(ItemId::from_bytes([1; 32]));
        item.files.insert("dune.epub".to_owned(), file_record(hash));
        holdings.damaged(hash, &[]);
        store
            .tags()
            .set(KeepReason::Cache.tag(item.id, hash), added)
            .await
            .unwrap();

        assert!(holdings.recheck(&item).await.unwrap());

        assert!(holdings.announced().is_empty());
    }

    fn file_record(blob: ContentHash) -> FileRecord {
        FileRecord {
            blob,
            format: "epub".to_owned(),
            size: 4,
            seq: None,
            disc: None,
            title: None,
            duration: None,
        }
    }
}
