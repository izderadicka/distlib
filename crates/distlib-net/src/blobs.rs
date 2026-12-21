//! Fetching a media blob from a set of providers we choose, and writing one
//! back out to a file.
//!
//! **Not iroh-docs' own downloader.** `distlib-sync::Catalogue` builds and
//! drives one of those already, for the reasons its own module doc gives: an
//! entry's value is a blob, and the engine fetches it as part of
//! reconciliation, with `distlib-sync`'s own repair sweep driving the same
//! downloader for entries the engine gave up on. This is the independent path
//! §5.6 and `library.download` want instead, for a blob that was never a
//! document entry's value in the first place — a media file `library.add`
//! hashed and stored directly, fetched here by the exact hash the catalogue's
//! item record names for it.
//!
//! **`BlobsProtocol`'s registration on the router stays where 2a-2 put it** —
//! `distlib_sync::Catalogue::protocols()`. The two need the very same `Store`
//! a document entry's content might already be sitting in, and a router
//! keeps only the last handler registered for one ALPN, silently — so moving
//! that registration here as well, to serve the *same* store, would be two
//! owners of one thing rather than one. What was missing was only the fetch
//! half: asking a chosen set of members for a hash, independent of whatever
//! iroh-docs itself is doing.
//!
//! **[`serving_events`] is the one piece of serving here** (5b-2c, 5b-3b): the
//! provider events `Catalogue` hands the `BlobsProtocol` it registers, which
//! tell which blobs are served and pace them the way [`BytePacer`] paces its
//! fetches.
//!
//! **2b-3 widened this from fetching to fetching and exporting**, which is a
//! charter worth stating rather than leaving to be inferred from the method
//! list. `library.download` is fetch-then-write-to-a-file, and splitting the
//! two halves across two crates — the fetch here, the export on
//! `distlib_sync::Catalogue` beside its `add_file` — would put two crates on
//! iroh-blobs' file-transfer API for one operation. The division that holds
//! instead is by *what the store is being used as*: `distlib-sync` owns it as
//! the thing iroh-docs keeps entry values in, and imports a local file into
//! it for that reason; this crate owns it as the thing media moves in and out
//! of, in either direction.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use bao_tree::{ChunkNum, io::BaoContentItem};
use distlib_core::{ContentHash, ItemId, KeepReason, KeptBlobs, MemberId, StorageUse};
use futures_lite::StreamExt as _;
use iroh::Endpoint;
use iroh_blobs::{
    Hash, HashAndFormat,
    api::{
        Store,
        blobs::BlobStatus,
        downloader::{DownloadProgressItem, Downloader},
    },
    get::request::{GetBlobItem, get_blob, get_chunk_probe},
    provider::events::{
        AbortReason, ConnectMode, EventMask, EventResult, EventSender, ProviderMessage,
        RequestMode, ThrottleMode,
    },
    store::fs::options::{InlineOptions, PathOptions},
};
use tokio::{
    io::AsyncWriteExt as _,
    sync::{MappedMutexGuard, MutexGuard, Semaphore, mpsc},
};

use crate::{
    error::{NetError, Result},
    pacer::BytePacer,
};

/// A handle for moving media in and out of a local blob store: fetching what
/// is not here from members who have it, and writing what is here to a file.
///
/// Cheap to clone: both halves are handles to an actor spawned once. Built
/// once and kept, per [`Store::downloader`]'s own advice — a fresh one per
/// fetch would be a fresh pool of connections every time.
#[derive(Debug, Clone)]
pub struct Blobs {
    store: Store,
    endpoint: Endpoint,
    downloader: Downloader,
    /// Every fetch through any clone of this paces here, so the limit is
    /// this node's, not each fetch's.
    download_pacer: Arc<BytePacer>,
    /// Where an fs store keeps its files, for [`Self::repair`]; `None` for a
    /// store in memory.
    files: Option<PathBuf>,
    /// [`EXPORTS_AT_ONCE`] places, shared by every clone, one held through
    /// each export's copy and hash.
    exports: Arc<Semaphore>,
    /// What [`Self::usage`] counts from, shared by every clone.
    count: Arc<KeptCount>,
}

/// What this node keeps, counted once and then kept up to date (6g-8b1), so
/// that [`Blobs::usage`] never walks the store.
///
/// Every tag goes through [`Blobs::keep`] and [`Blobs::release`], and a kept
/// blob's bytes arrive through [`Blobs::fetch_with_progress`], so those are
/// what update it.
#[derive(Debug, Default)]
struct KeptCount {
    /// Held through each update, with the tag write and the store read it
    /// makes, so two cannot interleave.
    kept: tokio::sync::Mutex<Counting>,
    /// The blobs being fetched, each with how many fetches of it run. Their
    /// size can appear at any moment, so it is read again at each count.
    fetching: Mutex<HashMap<ContentHash, usize>>,
}

#[derive(Debug)]
enum Counting {
    /// Before [`Blobs::count_kept`] is done: what changed meanwhile, which
    /// its walk may have missed, read again once it is.
    NotYet {
        tags: HashSet<(KeepReason, ItemId, ContentHash)>,
        fetched: HashSet<ContentHash>,
    },
    Counted(KeptBlobs),
}

impl Default for Counting {
    fn default() -> Self {
        Self::NotYet {
            tags: HashSet::new(),
            fetched: HashSet::new(),
        }
    }
}

/// Marks a blob as being fetched until [`Self::end`], or until dropped, which
/// is how a fetch given up on ends.
struct Fetching {
    blobs: Option<Blobs>,
    hash: ContentHash,
}

impl Fetching {
    fn start(blobs: &Blobs, hash: ContentHash) -> Self {
        *blobs
            .count
            .fetching
            .lock()
            .expect("no count panics while holding it")
            .entry(hash)
            .or_default() += 1;
        Self {
            blobs: Some(blobs.clone()),
            hash,
        }
    }

    /// Waits for the end to be counted. In a task of its own, so that a
    /// caller giving up meanwhile does not leave the blob marked.
    async fn end(mut self) {
        if let Some(ending) = self.spawn_end() {
            let _ = ending.await;
        }
    }

    fn spawn_end(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        let blobs = self.blobs.take()?;
        let hash = self.hash;
        Some(tokio::spawn(async move { blobs.fetch_ended(hash).await }))
    }
}

impl Drop for Fetching {
    fn drop(&mut self) {
        self.spawn_end();
    }
}

/// How many exports run at once on a node, each copying and hashing a whole
/// file; the rest wait their turn (6e-2).
const EXPORTS_AT_ONCE: usize = 2;

impl Blobs {
    /// Wraps `store`, fetching over `endpoint`.
    pub fn new(store: &Store, endpoint: &Endpoint) -> Self {
        Self {
            store: store.clone(),
            endpoint: endpoint.clone(),
            downloader: store.downloader(endpoint),
            download_pacer: Arc::new(BytePacer::new(None)),
            files: None,
            exports: Arc::new(Semaphore::new(EXPORTS_AT_ONCE)),
            count: Arc::default(),
        }
    }

    /// The store is an fs store rooted at `root`, so a damaged copy in it can
    /// be repaired.
    pub fn with_files_in(mut self, root: &Path) -> Self {
        self.files = Some(root.to_owned());
        self
    }

    /// What every fetch paces through, all of them together: its rate is
    /// this node's download limit.
    pub fn download_pacer(&self) -> &Arc<BytePacer> {
        &self.download_pacer
    }

    /// Whether this store already holds all of `hash`.
    ///
    /// **`Complete`, not merely present.** A half-downloaded blob is in the
    /// store's own listing, and treating it as held is the exact bug the
    /// phase doc records against collapsing `distlib-sync`'s repair sweep
    /// onto `blobs.list()`: a caller that believed it would never ask for the
    /// rest of the bytes.
    ///
    /// Still the store's own bookkeeping rather than a stat of anything: a
    /// blob the store holds only as a reference to a file outside it reads as
    /// `Complete` after that file is deleted. Nothing in this workspace can
    /// produce one — [`Self::export`] copies and `Catalogue::add_file`
    /// imports by copying — and
    /// `an_exported_blob_is_a_copy_and_the_store_still_holds_it` is where that
    /// is pinned.
    pub async fn has(&self, hash: ContentHash) -> Result<bool> {
        Ok(matches!(
            self.status(hash).await?,
            BlobStatus::Complete { .. }
        ))
    }

    /// How many chunks `hash` has, if all of it is here: what a probe of it
    /// picks from.
    pub async fn chunks(&self, hash: ContentHash) -> Result<Option<u64>> {
        Ok(self
            .size(hash)
            .await?
            .map(|size| size.div_ceil(CHUNK_BYTES).max(1)))
    }

    /// How many bytes `hash` has, if all of it is here: the store's count,
    /// verified against the hash, where the catalogue's is a member's word.
    pub async fn size(&self, hash: ContentHash) -> Result<Option<u64>> {
        Ok(match self.status(hash).await? {
            BlobStatus::Complete { size } => Some(size),
            BlobStatus::Partial { .. } | BlobStatus::NotFound => None,
        })
    }

    /// Asks `member` for chunk `chunk` of `hash`, verified against the hash
    /// as it arrives (phase 5's D11). Connecting and then the chunk each get
    /// `within`.
    pub async fn probe(
        &self,
        member: MemberId,
        hash: ContentHash,
        chunk: u64,
        within: Duration,
    ) -> Probed {
        let connecting = self
            .endpoint
            .connect(member.endpoint_id(), iroh_blobs::ALPN);
        let connection = match tokio::time::timeout(within, connecting).await {
            Ok(Ok(connection)) => connection,
            Ok(Err(error)) => {
                tracing::debug!(member = %member.fmt_short(), %error, "could not connect to probe");
                return Probed::Unreachable;
            }
            Err(_) => return Probed::Unreachable,
        };
        let blob = to_blobs(hash);
        let probing = get_chunk_probe(&connection, &blob, ChunkNum(chunk));
        let probed = match tokio::time::timeout(within, probing).await {
            Ok(Ok(_stats)) => Probed::Passed,
            Ok(Err(error)) => {
                tracing::debug!(member = %member.fmt_short(), %hash, chunk, %error, "a probe failed");
                Probed::Failed
            }
            Err(_) => Probed::Failed,
        };
        connection.close(0u32.into(), b"probed");
        probed
    }

    async fn status(&self, hash: ContentHash) -> Result<BlobStatus> {
        self.store
            .blobs()
            .status(to_blobs(hash))
            .await
            .map_err(|source| NetError::Blob {
                hash,
                source: Box::new(source),
            })
    }

    /// Whether the store still answers: a read of one tag, which goes to
    /// the database its tags and blobs are recorded in. That stops for good
    /// once a write to it fails, a full disk's for one (6e-0).
    pub async fn check(&self) -> Result<()> {
        self.store
            .tags()
            .get("distlib/check")
            .await
            .map(|_tag| ())
            .map_err(|source| NetError::NotAnswering {
                source: Box::new(source),
            })
    }

    /// Every blob kept for any reason, with its size and the tags that keep
    /// it.
    ///
    /// **A blob being fetched counts at its whole size** once the store knows
    /// it, the space it is about to take; one tagged before any of it arrived
    /// counts nothing yet.
    pub async fn kept_blobs(&self) -> Result<KeptBlobs> {
        let mut kept = KeptBlobs::default();
        for reason in KeepReason::ALL {
            for (item, blob) in self.kept(reason).await? {
                kept.add(reason, item, blob, self.kept_size(blob).await?);
            }
        }
        Ok(kept)
    }

    /// The bytes `blob` counts as in [`Self::kept_blobs`].
    async fn kept_size(&self, blob: ContentHash) -> Result<u64> {
        Ok(match self.status(blob).await? {
            BlobStatus::Complete { size } | BlobStatus::Partial { size: Some(size) } => size,
            BlobStatus::Partial { size: None } | BlobStatus::NotFound => 0,
        })
    }

    /// Counts what is kept for [`Self::usage`]: one walk of the store, made
    /// once, which a node starts in the background (6g-8b1).
    pub async fn count_kept(&self) -> Result<()> {
        let mut kept = self.kept_blobs().await?;
        let mut counting = self.count.kept.lock().await;
        if let Counting::NotYet { tags, fetched } = &*counting {
            for &(reason, item, blob) in tags {
                if self.has_tag(&reason.tag(item, blob)).await? {
                    kept.add(reason, item, blob, 0);
                } else {
                    kept.remove(reason, item, blob);
                }
            }
            for &blob in tags.iter().map(|(_, _, blob)| blob).chain(fetched) {
                kept.resize(blob, self.kept_size(blob).await?);
            }
        }
        *counting = Counting::Counted(kept);
        Ok(())
    }

    async fn has_tag(&self, tag: &str) -> Result<bool> {
        let found = self.store.tags().get(tag).await;
        found
            .map(|tag| tag.is_some())
            .map_err(|source| NetError::ListKept {
                prefix: tag.to_owned(),
                source: Box::new(source),
            })
    }

    /// The bytes kept for each reason, as [`KeptBlobs::usage`] of
    /// [`Self::kept_blobs`] has them; `None` until [`Self::count_kept`] is
    /// done.
    pub async fn usage(&self) -> Result<Option<StorageUse>> {
        Ok(self.counted().await?.map(|kept| kept.usage()))
    }

    /// `read` of what is kept: of the count once [`Self::count_kept`] is
    /// done, and of [`Self::kept_blobs`]' walk of every tag until then, the
    /// walk #310 found taking a third of a second at 2,000 blobs.
    pub async fn read_kept<T>(&self, read: impl FnOnce(&KeptBlobs) -> T) -> Result<T> {
        if let Some(kept) = self.counted().await? {
            return Ok(read(&kept));
        }
        Ok(read(&self.kept_blobs().await?))
    }

    /// The count, the blobs being fetched sized as they are now; `None`
    /// until [`Self::count_kept`] is done.
    async fn counted(&self) -> Result<Option<MappedMutexGuard<'_, KeptBlobs>>> {
        let fetching: Vec<ContentHash> = self
            .count
            .fetching
            .lock()
            .expect("no count panics while holding it")
            .keys()
            .copied()
            .collect();
        let counting = self.count.kept.lock().await;
        let Ok(mut kept) = MutexGuard::try_map(counting, |counting| match counting {
            Counting::Counted(kept) => Some(kept),
            Counting::NotYet { .. } => None,
        }) else {
            return Ok(None);
        };
        for blob in fetching {
            kept.resize(blob, self.kept_size(blob).await?);
        }
        Ok(Some(kept))
    }

    /// Keeps `hash`, one of `item`'s blobs, for `reason`, until that reason
    /// is released: garbage collection deletes only what no tag keeps.
    ///
    /// The blob need not be here yet. Tagging a hash before fetching it keeps
    /// the fetch's bytes from the moment they land.
    pub async fn keep(&self, reason: KeepReason, item: ItemId, hash: ContentHash) -> Result<()> {
        let tag = reason.tag(item, hash);
        // Held from before the tag is set, so a release of the same tag at
        // the same time reaches the count in the order it reached the store.
        let mut counting = self.count.kept.lock().await;
        self.store
            .tags()
            .set(&tag, to_blobs(hash))
            .await
            .map_err(|source| NetError::Keep {
                hash,
                tag,
                source: Box::new(source),
            })?;
        match &mut *counting {
            Counting::NotYet { tags, .. } => {
                tags.insert((reason, item, hash));
            }
            Counting::Counted(kept) => kept.add(reason, item, hash, self.kept_size(hash).await?),
        }
        Ok(())
    }

    /// Stops keeping `hash`, one of `item`'s blobs, for `reason`. The blob
    /// stays while another tag keeps it, and goes at the next garbage
    /// collection when none does.
    pub async fn release(&self, reason: KeepReason, item: ItemId, hash: ContentHash) -> Result<()> {
        let tag = reason.tag(item, hash);
        // As in `keep`.
        let mut counting = self.count.kept.lock().await;
        self.store
            .tags()
            .delete(&tag)
            .await
            .map_err(|source| NetError::Release {
                tag,
                source: Box::new(source),
            })?;
        match &mut *counting {
            Counting::NotYet { tags, .. } => {
                tags.insert((reason, item, hash));
            }
            Counting::Counted(kept) => kept.remove(reason, item, hash),
        }
        Ok(())
    }

    /// Counts the size `hash` has once a fetch of it ended, however it ended.
    async fn fetch_ended(&self, hash: ContentHash) {
        let counted = async {
            match &mut *self.count.kept.lock().await {
                Counting::NotYet { fetched, .. } => {
                    fetched.insert(hash);
                }
                Counting::Counted(kept) => kept.resize(hash, self.kept_size(hash).await?),
            }
            Ok::<_, NetError>(())
        }
        .await;
        let mut fetching = self
            .count
            .fetching
            .lock()
            .expect("no count panics while holding it");
        if let Entry::Occupied(mut running) = fetching.entry(hash) {
            *running.get_mut() -= 1;
            if *running.get() == 0 {
                running.remove();
            }
        }
        drop(fetching);
        if let Err(error) = counted {
            tracing::error!(%hash, %error, "could not count a fetched blob; the storage use shown keeps its old size");
        }
    }

    /// Every item and blob kept for `reason`, whether its bytes are here yet
    /// or not.
    pub async fn kept(&self, reason: KeepReason) -> Result<Vec<(ItemId, ContentHash)>> {
        self.kept_under(reason, reason.prefix()).await
    }

    /// The blobs of `item` kept for `reason`.
    pub async fn kept_for(&self, reason: KeepReason, item: ItemId) -> Result<Vec<ContentHash>> {
        let kept = self.kept_under(reason, &reason.item_prefix(item)).await?;
        Ok(kept.into_iter().map(|(_, blob)| blob).collect())
    }

    async fn kept_under(
        &self,
        reason: KeepReason,
        prefix: &str,
    ) -> Result<Vec<(ItemId, ContentHash)>> {
        let failed = |source: Box<dyn std::error::Error + Send + Sync>| NetError::ListKept {
            prefix: prefix.to_owned(),
            source,
        };
        let mut tags = self
            .store
            .tags()
            .list_prefix(prefix)
            .await
            .map_err(|source| failed(Box::new(source)))?;
        let mut kept = Vec::new();
        while let Some(tag) = tags.next().await {
            let tag = tag.map_err(|source| failed(Box::new(source)))?;
            match std::str::from_utf8(tag.name.as_ref())
                .ok()
                .and_then(|name| reason.parse(name))
            {
                Some(item_and_blob) => kept.push(item_and_blob),
                None => tracing::warn!(tag = ?tag.name, "a tag that names no item and blob"),
            }
        }
        Ok(kept)
    }

    /// Fetches `hash` into the store this was built from, trying `providers`
    /// one at a time, **in the order given**. The caller knows who is online
    /// and who holds what; this does not, so it does not reorder them.
    ///
    /// **No address is supplied here** — only member ids. `providers` is a
    /// set this crate's caller chose (the item's custodians, say), and
    /// resolving one into a socket is left to whatever the endpoint's own
    /// address lookup already does — [`crate::AddressBook`] or
    /// [`crate::Directory`] in production, so the same knowledge that lets
    /// every other protocol dial a bare id lets this one too.
    ///
    /// **A provider that does not hold the blob is skipped, not fatal**, and
    /// so is one that cannot be reached at all —
    /// `a_provider_that_does_not_hold_the_blob_is_skipped_rather_than_fatal`
    /// in this crate's own tests. That is what lets a caller offer the whole
    /// membership and let the download find the copy, which is what
    /// `library.download` does — the members known to hold it first.
    ///
    /// No deadline of its own: how long is worth waiting for a media file is
    /// a question for the caller, not for a fetch primitive with no idea how
    /// big the file is or how urgent the request behind it. Wrap the call in
    /// `tokio::time::timeout` for one, the way `distlib-sync`'s repair sweep
    /// wraps the same downloader for its own.
    ///
    /// No bound on its size either, where [`Self::fetch_with_progress`] has
    /// one.
    pub async fn fetch(&self, hash: ContentHash, providers: Vec<MemberId>) -> Result<()> {
        self.fetch_with_progress(hash, u64::MAX, providers, |_| {})
            .await
    }

    /// [`Self::fetch`], telling `progress` how far it has got as it goes, and
    /// stopped with [`NetError::LargerThanDeclared`] once it has gone past
    /// `declared` bytes: the size the catalogue gives, a member's word, which
    /// what was reserved for the fetch was counted from.
    ///
    /// **What `progress` is told is a byte offset, and only that.** It has no
    /// total — the blob's size is the catalogue's `FileRecord::size`, which
    /// the caller has and this does not. It is **not monotonic**: when one
    /// provider fails and the next is tried, the offset starts again, and a
    /// caller drawing a bar keeps its own high-water mark rather than this
    /// pretending the bytes were not re-read. And a blob this store already
    /// holds is not fetched at all, so `progress` may never be called.
    ///
    /// **The outcome is decided here, by three rules.** iroh-blobs' own
    /// `.await` on a download applies them and throws the progress away, and
    /// its version is private, so this is a reimplementation — a download
    /// fails if the stream reports an error or a download error, and **the
    /// stream ending with neither is the only thing that means success**.
    /// Getting that wrong would report a failed fetch as done, which is worse
    /// than reporting no progress at all.
    pub async fn fetch_with_progress(
        &self,
        hash: ContentHash,
        declared: u64,
        providers: Vec<MemberId>,
        mut progress: impl FnMut(u64),
    ) -> Result<()> {
        let fetching = Fetching::start(self, hash);
        let fetched = self
            .fetch_stream(hash, declared, providers, &mut progress)
            .await;
        fetching.end().await;
        fetched
    }

    /// [`Self::fetch_with_progress`]'s download, counted by its caller.
    async fn fetch_stream(
        &self,
        hash: ContentHash,
        declared: u64,
        providers: Vec<MemberId>,
        progress: &mut impl FnMut(u64),
    ) -> Result<()> {
        let failed =
            |source: Box<dyn std::error::Error + Send + Sync>| NetError::Fetch { hash, source };
        let providers: Vec<_> = providers
            .into_iter()
            .map(|member| member.endpoint_id())
            .collect();
        let mut items = self
            .downloader
            .download(HashAndFormat::raw(to_blobs(hash)), providers)
            .stream()
            .await
            .map_err(|source| failed(Box::new(source)))?;
        let mut last_offset = 0;
        while let Some(item) = items.next().await {
            match item {
                // Paced by not reading on: the downloader waits for this
                // stream before it reads the next chunk off the connection.
                DownloadProgressItem::Progress(offset) => {
                    // Dropping the stream stops the download.
                    if offset > declared {
                        return Err(NetError::LargerThanDeclared { hash, declared });
                    }
                    progress(offset);
                    // An offset that went back is the next provider starting
                    // again, with all of its bytes new.
                    let arrived = offset.checked_sub(last_offset).unwrap_or(offset);
                    last_offset = offset;
                    self.download_pacer.pace(arrived).await;
                }
                DownloadProgressItem::Error(source) => return Err(failed(source.into())),
                // Only sent when a request is split across providers, and
                // `download` never splits one: for a single raw blob this arm
                // cannot be reached, and no test here reaches it. Kept because
                // it is the downloader's own contract, and the day this
                // fetches a collection it is the failure that will arrive.
                DownloadProgressItem::DownloadError => {
                    return Err(failed(
                        "every provider was tried, and none of them served it".into(),
                    ));
                }
                // Which provider is being asked, and which one gave up, are
                // the downloader's business; what a caller sees is the offset.
                DownloadProgressItem::TryProvider { .. }
                | DownloadProgressItem::ProviderFailed { .. }
                | DownloadProgressItem::PartComplete { .. } => {}
            }
        }
        Ok(())
    }

    /// Writes `hash` out of the store to `target`, as a copy.
    ///
    /// **A copy, not a reference** — iroh-blobs' own default for
    /// [`iroh_blobs::api::blobs::Blobs::export`], and the one that matches
    /// what a download means: the file an operator asked for is theirs to
    /// move, rename or delete, and the store goes on holding its own copy so
    /// that this node keeps serving the blob to the group afterwards. The
    /// alternative mode hands out a path into the store's own data, where
    /// either of those would be the node quietly ceasing to be a holder.
    ///
    /// **All or nothing at `target`, and nothing else touched (6d-1).**
    /// iroh-blobs writes straight into the path it is given, so the copy is
    /// staged in a hidden directory of its own beside `target`, then moved
    /// into place once complete. Its own, so two exports to
    /// one destination never share staging; beside it, so the move stays on
    /// one filesystem, where it is atomic. A directory rather than a file, so
    /// iroh-blobs creates the copy itself and can still reflink it. The move
    /// never replaces a file: one that appeared at `target` after the caller
    /// checked it fails the export with [`NetError::TargetTaken`] and is left
    /// as it is. Staging is removed however the export ends, except by the
    /// node dying mid-copy; what that leaves is never touched again, as it
    /// cannot be told from another export still running. The directory's
    /// name is fixed in length, so any name that fits at `target` fits in
    /// staging; the copy inside it carries the target's name.
    ///
    /// **Checked before it is handed over.** iroh-blobs copies or clones the
    /// store's file without reading it against its hash, so the staged copy
    /// is hashed before the move; a damaged one fails with
    /// [`NetError::DamagedCopy`].
    ///
    /// **At most [`EXPORTS_AT_ONCE`] at a time**, on any clone; the rest
    /// wait for a place before they stage anything.
    ///
    /// Fails if the blob is not here in full; [`Self::has`] is how a caller
    /// asks first.
    pub async fn export(&self, hash: ContentHash, target: &Path) -> Result<()> {
        let _place = self
            .exports
            .acquire()
            .await
            .expect("the export places are never closed");
        let failed = |source: Box<dyn std::error::Error + Send + Sync>| NetError::Export {
            hash,
            target: target.to_owned(),
            source,
        };
        let (Some(dir), Some(name)) = (target.parent(), target.file_name()) else {
            return Err(failed("not a path to a file".into()));
        };
        // Verbatim on Windows (`\\?\`), so tempfile's own Win32 calls reach
        // past MAX_PATH as std's do; elsewhere the same directory, resolved.
        let dir = dir
            .canonicalize()
            .map_err(|error| failed(Box::new(error)))?;
        let staging = tempfile::Builder::new()
            .prefix(".distlib-export-")
            .suffix(".partial")
            .tempdir_in(&dir)
            .map_err(|error| failed(Box::new(error)))?;
        let staged = staging.path().join(name);
        // The byte count it answers with is the size of a file this caller is
        // about to be told the path of, so it is not worth a return type.
        if let Err(error) = self.store.blobs().export(to_blobs(hash), &staged).await {
            // A store file gone or cut short is the copy's damage, not the
            // export's (#310); anything else leaves the copy as it was.
            if matches!(self.has_its_file(hash).await, Ok(false)) {
                return Err(NetError::DamagedCopy { hash });
            }
            return Err(failed(Box::new(error)));
        }
        if hash_of_file(&staged).await.map_err(failed)? != hash {
            return Err(NetError::DamagedCopy { hash });
        }
        tempfile::TempPath::try_from_path(staged)
            .map_err(|error| failed(Box::new(error)))?
            .persist_noclobber(dir.join(name))
            .map_err(|refused| match refused.error.kind() {
                std::io::ErrorKind::AlreadyExists => NetError::TargetTaken {
                    target: target.to_owned(),
                },
                _ => failed(Box::new(refused.error)),
            })
    }
}

/// What a store's file of a blob looks like, without reading it.
#[derive(Debug)]
enum StoredFile {
    /// There at the blob's full size.
    Whole(PathBuf),
    /// None to look at: the blob is not here in full, or small enough to be
    /// kept inline.
    NoFile,
    /// Gone, or of another size than the blob's.
    GoneOrCut,
}

impl Blobs {
    /// Puts right this store's damaged copy of `hash` (6b-2, C41): fetched
    /// from the first of `providers` that serves it whole and verified, then
    /// written over the store's file.
    ///
    /// **The damaged copy stays until then**, as it may be the only one left:
    /// iroh-blobs offers no way to replace a blob it holds in full, only to
    /// collect one nothing keeps, so the verified bytes go to a file beside
    /// the store's and are then copied over it in place. In place, not
    /// renamed over it: the store may hold the file open, and a handle on a
    /// renamed file would go on reading the old bytes. The store's own
    /// records do not change, as the bytes are the ones they describe.
    ///
    /// Fails if no provider served a copy that verifies, or if the store
    /// keeps no file for it (a blob small enough to be kept inline).
    pub async fn repair(&self, hash: ContentHash, providers: &[MemberId]) -> Result<()> {
        let failed = |source| NetError::Repair { hash, source };
        let root = self
            .files
            .as_ref()
            .ok_or_else(|| failed("this store keeps no files".into()))?;
        let paths = PathOptions::new(root);
        let data = paths.data_path(&to_blobs(hash));
        // Beside the store's file, so the copy over it stays on one disk; one
        // of its own, so two repairs at once do not share it. Removed when
        // dropped.
        let staged = tempfile::Builder::new()
            .suffix(".repair")
            .tempfile_in(&paths.data_path)
            .map_err(|error| failed(Box::new(error)))?;
        self.fetch_verified(hash, providers, staged.path())
            .await
            .map_err(failed)?;
        copy_over(staged.path(), &data).await.map_err(failed)
    }

    /// The most putting `hash` right writes to this store's volume (#280): the
    /// copy fetched beside the store's file, and whatever the file is short of
    /// its size, all of it when the file is gone. Nothing when it is not here
    /// in full, or kept inline.
    pub async fn room_to_repair(&self, hash: ContentHash) -> Result<u64> {
        let (Some(root), Some(size)) = (self.files.as_ref(), self.size(hash).await?) else {
            return Ok(0);
        };
        let data = PathOptions::new(root).data_path(&to_blobs(hash));
        let on_disk = match tokio::fs::metadata(&data).await {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => {
                return Err(NetError::Blob {
                    hash,
                    source: Box::new(error),
                });
            }
        };
        Ok(size.saturating_add(size.saturating_sub(on_disk)))
    }

    /// Whether this store's copy of `hash` is sound (6b-3): its file is
    /// whole and hashes to it.
    pub async fn verify(&self, hash: ContentHash) -> Result<bool> {
        let data = match self.stored_file(hash).await? {
            StoredFile::Whole(data) => data,
            StoredFile::NoFile => return Ok(true),
            StoredFile::GoneOrCut => return Ok(false),
        };
        let hashed = hash_of_file(&data)
            .await
            .map_err(|source| NetError::Blob { hash, source })?;
        Ok(hashed == hash)
    }

    /// Whether this store's file of `hash` is there at its full size (#310):
    /// a look at the file, not a read of it.
    pub async fn has_its_file(&self, hash: ContentHash) -> Result<bool> {
        Ok(!matches!(
            self.stored_file(hash).await?,
            StoredFile::GoneOrCut
        ))
    }

    /// What this store's file of `hash` looks like, without reading it.
    async fn stored_file(&self, hash: ContentHash) -> Result<StoredFile> {
        let failed = |source| NetError::Blob { hash, source };
        let root = self
            .files
            .as_ref()
            .ok_or_else(|| failed("this store keeps no files".into()))?;
        let BlobStatus::Complete { size } = self.status(hash).await? else {
            return Ok(StoredFile::NoFile);
        };
        if size <= InlineOptions::default().max_data_inlined {
            return Ok(StoredFile::NoFile);
        }
        let data = PathOptions::new(root).data_path(&to_blobs(hash));
        match tokio::fs::metadata(&data).await {
            Ok(metadata) if metadata.len() == size => Ok(StoredFile::Whole(data)),
            Ok(_) => Ok(StoredFile::GoneOrCut),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(StoredFile::GoneOrCut),
            Err(error) => Err(failed(Box::new(error))),
        }
    }

    /// Fetches `hash` into `staged` from the first of `providers` whose copy
    /// arrives whole and verified.
    async fn fetch_verified(
        &self,
        hash: ContentHash,
        providers: &[MemberId],
        staged: &Path,
    ) -> std::result::Result<(), BoxError> {
        let mut last: BoxError = "no provider was offered".into();
        for provider in providers {
            match self.fetch_from(hash, *provider, staged).await {
                Ok(()) => return Ok(()),
                Err(error) => {
                    tracing::debug!(provider = %provider.fmt_short(), %hash, %error, "no verified copy to repair from");
                    last = error;
                }
            }
        }
        Err(last)
    }

    /// Fetches `hash` from `provider` into `staged`, giving up on one that
    /// does not connect within [`REPAIR_CONNECT_WITHIN`].
    async fn fetch_from(
        &self,
        hash: ContentHash,
        provider: MemberId,
        staged: &Path,
    ) -> std::result::Result<(), BoxError> {
        let connecting = self
            .endpoint
            .connect(provider.endpoint_id(), iroh_blobs::ALPN);
        let connection = tokio::time::timeout(REPAIR_CONNECT_WITHIN, connecting).await??;
        let written = self.write_blob(&connection, hash, staged).await;
        connection.close(0u32.into(), b"repaired");
        written
    }

    /// Writes `hash`, as `connection`'s provider serves it, to `staged`,
    /// paced as every fetch is. Each piece is verified against the hash as it
    /// arrives, and the length with it, so a stream that ends done is the
    /// blob. No deadline between pieces: a provider pacing its uploads to
    /// the group's slowest rate may take minutes over one, and a provider gone
    /// is told by its connection timing out.
    async fn write_blob(
        &self,
        connection: &iroh::endpoint::Connection,
        hash: ContentHash,
        staged: &Path,
    ) -> std::result::Result<(), BoxError> {
        let mut file = tokio::fs::File::create(staged).await?;
        let mut items = get_blob(connection.clone(), to_blobs(hash));
        while let Some(item) = items.next().await {
            match item {
                // In order, for a whole blob: each one follows the last.
                GetBlobItem::Item(BaoContentItem::Leaf(leaf)) => {
                    self.download_pacer.pace(leaf.data.len() as u64).await;
                    file.write_all(&leaf.data).await?;
                }
                GetBlobItem::Item(BaoContentItem::Parent(_)) => {}
                GetBlobItem::Done(_) => {
                    file.sync_all().await?;
                    return Ok(());
                }
                GetBlobItem::Error(error) => return Err(error.into()),
            }
        }
        Err("the provider's stream ended before the blob did".into())
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// How long a repair waits for a provider to connect before asking the next.
const REPAIR_CONNECT_WITHIN: Duration = Duration::from_secs(10);

/// Copies `staged` over the store's file `data`, in place, cut to its
/// length, and syncs it.
async fn copy_over(staged: &Path, data: &Path) -> std::result::Result<(), BoxError> {
    let (staged, data) = (staged.to_owned(), data.to_owned());
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut from = std::fs::File::open(&staged)?;
        // Created if gone: a file deleted from under the store is damage too.
        let mut into = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&data)?;
        let length = std::io::copy(&mut from, &mut into)?;
        into.set_len(length)?;
        into.sync_all()
    })
    .await??;
    Ok(())
}

/// The BLAKE3 hash of the file at `path`, off the runtime. Read, not mapped:
/// a repair may shorten a store file while it is hashed, and a mapped page
/// past its new end would kill the node (SIGBUS).
async fn hash_of_file(
    path: &Path,
) -> std::result::Result<ContentHash, Box<dyn std::error::Error + Send + Sync>> {
    let path = path.to_owned();
    let hashed = tokio::task::spawn_blocking(move || {
        blake3::Hasher::new()
            .update_reader(std::fs::File::open(&path)?)
            .map(|hasher| hasher.finalize())
    })
    .await??;
    Ok(ContentHash::from_bytes(*hashed.as_bytes()))
}

/// A chunk's size, BLAKE3's: what [`Blobs::probe`] asks for one of.
const CHUNK_BYTES: u64 = 1024;

/// What one [`Blobs::probe`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probed {
    /// The chunk arrived and was verified.
    Passed,
    /// Reached, but the chunk did not arrive, or arrived wrong.
    Failed,
    /// Not reached: availability's business, not a failure.
    Unreachable,
}

/// How many asks about chunks and requests the serving side queues before
/// iroh-blobs waits to make the next one.
const ASKS_WAITING: usize = 64;

/// How many served blobs wait to be recorded before more are dropped.
const SERVED_WAITING: usize = 1024;

/// Whether a member may be sent a blob, asked of every request this node
/// serves.
pub trait ServingGate: Send + Sync + 'static {
    fn may_serve(
        &self,
        requester: MemberId,
        hash: ContentHash,
    ) -> impl Future<Output = bool> + Send;
}

/// Provider events for `BlobsProtocol`: every request judged by `gate`, every
/// blob served told on the receiver, and every blob served paced through
/// `pacer`, if there is one, so everyone served at once shares the one rate.
/// The task answering ends once the protocol, and with it these events, is
/// dropped.
///
/// **A request is judged by who sent it**: the member each connection is
/// from, as it connected, and refused whole unless `gate` allows each of its
/// blobs.
///
/// **What is served is told, not waited on.** A blob served while the
/// receiver is full is dropped from it rather than holding up serving. One
/// task answers all of it, so a request can wait behind the gate's answer to
/// the one before, and with a limit, behind the chunks queued before it.
///
/// **The pace is a sustained rate, not a hard cap.** iroh-blobs asks about a
/// chunk (about 16 KiB of payload) after it has sent it, and waits for the
/// answer before sending the next. So:
/// - each request's first chunk goes out before the pacer is asked, and
///   requests at once make a burst that grows with how many there are;
/// - a stream of small requests, a blob of one chunk each, can go over the
///   rate;
/// - only payload is counted: the bao framing (a size and 64-byte parent
///   hashes) and QUIC's own overhead are not.
///
/// For media, a large blob per request, the excess is under one chunk in
/// each, so the rate holds within a few percent.
pub fn serving_events(
    pacer: Option<Arc<BytePacer>>,
    gate: impl ServingGate,
) -> (EventSender, mpsc::Receiver<ContentHash>) {
    let mask = EventMask {
        connected: ConnectMode::Notify,
        get: RequestMode::Intercept,
        get_many: RequestMode::Intercept,
        throttle: if pacer.is_some() {
            ThrottleMode::Intercept
        } else {
            ThrottleMode::None
        },
        ..EventMask::DEFAULT
    };
    let (events, mut asked) = EventSender::channel(ASKS_WAITING, mask);
    let (served, served_blobs) = mpsc::channel(SERVED_WAITING);
    tokio::spawn(async move {
        let mut requesters: HashMap<u64, MemberId> = HashMap::new();
        while let Some(message) = asked.recv().await {
            match message {
                ProviderMessage::ClientConnectedNotify(connected) => {
                    if let Some(endpoint) = connected.inner.endpoint_id {
                        requesters.insert(connected.inner.connection_id, endpoint.into());
                    }
                }
                ProviderMessage::ConnectionClosed(closed) => {
                    requesters.remove(&closed.inner.connection_id);
                }
                ProviderMessage::GetRequestReceived(request) => {
                    let requester = requesters.get(&request.inner.connection_id).copied();
                    let hashes = [from_blobs(request.inner.request.hash)];
                    let judged = judge(&gate, requester, &hashes, &served).await;
                    // A requester gone meanwhile has nothing to be told.
                    let _ = request.tx.send(judged).await;
                }
                ProviderMessage::GetManyRequestReceived(request) => {
                    let requester = requesters.get(&request.inner.connection_id).copied();
                    let hashes: Vec<ContentHash> = request
                        .inner
                        .request
                        .hashes
                        .iter()
                        .copied()
                        .map(from_blobs)
                        .collect();
                    let judged = judge(&gate, requester, &hashes, &served).await;
                    let _ = request.tx.send(judged).await;
                }
                ProviderMessage::Throttle(chunk) => {
                    if let Some(pacer) = &pacer {
                        pacer.pace(chunk.inner.size).await;
                    }
                    let _ = chunk.tx.send(Ok(())).await;
                }
                // The mask asks for no others.
                _ => {}
            }
        }
    });
    (events, served_blobs)
}

/// Allows a request for `hashes` only if `gate` allows `requester` each of
/// them, telling `served` of each one then. Refused when the requester is
/// not known, which a connection always tells first.
async fn judge(
    gate: &impl ServingGate,
    requester: Option<MemberId>,
    hashes: &[ContentHash],
    served: &mpsc::Sender<ContentHash>,
) -> EventResult {
    let Some(requester) = requester else {
        return Err(AbortReason::Permission);
    };
    for hash in hashes {
        if !gate.may_serve(requester, *hash).await {
            tracing::debug!(requester = %requester.fmt_short(), %hash, "refused a blob to a member who may not have it");
            return Err(AbortReason::Permission);
        }
    }
    for hash in hashes {
        // Full or closed: a use not recorded is harmless.
        let _ = served.try_send(*hash);
    }
    Ok(())
}

/// The seam [`ContentHash`]'s own doc comment names: both spell a blake3
/// hash, and the conversion is the raw bytes.
fn to_blobs(hash: ContentHash) -> Hash {
    Hash::from_bytes(*hash.as_bytes())
}

fn from_blobs(hash: Hash) -> ContentHash {
    ContentHash::from_bytes(*hash.as_bytes())
}
