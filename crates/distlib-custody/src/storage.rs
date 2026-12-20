//! The storage limit, kept by evicting the cache (phase 5's "Why a node keeps
//! an item"): before a custody fetch, a download or an add, cached items are
//! let go of until what is about to be kept fits, those with the most copies
//! elsewhere first, then those used longest ago (5e-8). A custody fetch that
//! would not fit even so waits (P5-26).
//!
//! What is admitted is held by a [`Reservation`] until it has arrived, so the
//! admissions after it count it before any of its bytes do (C51). And the
//! volume keeps [`FreeSpace`] whatever the limit: a fetch or an import that
//! would leave less is refused, since a full disk stops the blob store (6e-0).

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt, io,
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::{Arc, MutexGuard, PoisonError},
    time::SystemTime,
};

use distlib_consensus::MembershipState;
use distlib_core::{ContentHash, ItemId, KeepReason, MemberId, Percent};
use distlib_net::{Blobs, NetError};
use distlib_store::{Store, StoreError};
use distlib_sync::{Availability, Holdings};
use tokio::sync::{Mutex, Notify, watch};

/// What this node's blobs may take, and the cache's eviction to stay within it.
///
/// Cheap to clone: every clone makes room under the same lock, so two callers
/// do not both evict for the same space.
#[derive(Debug, Clone)]
pub struct Storage {
    inner: Arc<Inner>,
}

struct Inner {
    limit: Option<NonZeroU64>,
    free_space: FreeSpace,
    sources: StorageSources,
    making_room: Mutex<()>,
    in_flight: std::sync::Mutex<InFlight>,
    room_made: Arc<Notify>,
}

/// The limit alone: availability holds the node's secret key, never printed.
impl fmt::Debug for Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Storage")
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

impl Inner {
    fn in_flight(&self) -> MutexGuard<'_, InFlight> {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// What the storage limit is kept with.
pub struct StorageSources {
    /// This node, whose own copy is not one elsewhere.
    pub me: MemberId,
    pub blobs: Blobs,
    /// The last-used times.
    pub store: Store,
    /// Told what is evicted.
    pub holdings: Holdings,
    /// Who is online, and what they hold.
    pub availability: Availability,
    /// For the group's `replicas`.
    pub membership: watch::Receiver<MembershipState>,
}

/// How much of the blob store's volume stays free.
#[derive(Debug, Clone)]
pub struct FreeSpace {
    /// Where the blob store is; any path on its volume.
    pub dir: PathBuf,
    /// `[storage] min_free_percent`.
    pub min_free: Percent,
}

/// Whether what is about to be kept fits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Room {
    Made,
    /// Over the limit by this many bytes, even with all that could go
    /// evicted.
    Short(u64),
}

/// What to evict when even the whole cache is not room enough.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WhenShort {
    EvictAnyway,
    EvictNothing,
}

/// Why room could not be made.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error(transparent)]
    Blobs(#[from] NetError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(
        "{short_by} bytes short of free space on the volume of {}, which keeps {min_free}% \
         free (`[storage] min_free_percent`)",
        dir.display()
    )]
    NoSpace {
        dir: PathBuf,
        short_by: u64,
        min_free: Percent,
    },
    #[error(
        "adding these files would keep {mandatory} bytes this node cannot free, own and \
         custody, over its storage limit of {limit} bytes"
    )]
    OverLimit { mandatory: u64, limit: NonZeroU64 },
    #[error("could not read the free space of {}", dir.display())]
    FreeSpace {
        dir: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// Room held for bytes on their way: counted by every admission after it,
/// against the limit and the volume's free space, until dropped once they
/// have arrived or will not.
#[must_use = "the room is held only while the reservation is"]
#[derive(Debug)]
pub struct Reservation {
    inner: Arc<Inner>,
    id: u64,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut in_flight = self.inner.in_flight();
        in_flight.reserved.remove(&self.id);
        if in_flight.custody_waits_on.remove(&self.id) {
            in_flight.custody_waits_on.clear();
            self.inner.room_made.notify_one();
        }
    }
}

/// What the admitted work still has to write.
#[derive(Debug, Default)]
struct InFlight {
    next_id: u64,
    reserved: HashMap<u64, Reserved>,
    /// The admissions in flight when a custody fetch came up short: the
    /// first of them to end makes room, perhaps.
    custody_waits_on: HashSet<u64>,
}

#[derive(Debug)]
struct Reserved {
    /// Counted against the limit until they are counted as kept.
    blobs: Vec<(ContentHash, u64)>,
    /// Whether they are kept for a reason that stays when space is short.
    mandatory: bool,
    /// Counted against the volume's free space until the reservation goes:
    /// a blob part written counts whole.
    bytes_to_write: u64,
}

impl InFlight {
    fn bytes_to_write(&self) -> u64 {
        self.reserved
            .values()
            .map(|reserved| reserved.bytes_to_write)
            .fold(0, u64::saturating_add)
    }

    fn blobs(&self) -> impl Iterator<Item = (ContentHash, u64)> + '_ {
        self.reserved
            .values()
            .flat_map(|reserved| reserved.blobs.iter().copied())
    }

    fn mandatory_blobs(&self) -> impl Iterator<Item = (ContentHash, u64)> + '_ {
        self.reserved
            .values()
            .filter(|reserved| reserved.mandatory)
            .flat_map(|reserved| reserved.blobs.iter().copied())
    }
}

impl Storage {
    /// Keeps the blobs in `sources` under `limit`, no limit when `None`, and
    /// their volume `free_space`.
    pub fn new(limit: Option<NonZeroU64>, free_space: FreeSpace, sources: StorageSources) -> Self {
        Self {
            inner: Arc::new(Inner {
                limit,
                free_space,
                sources,
                making_room: Mutex::new(()),
                in_flight: std::sync::Mutex::default(),
                room_made: Arc::new(Notify::new()),
            }),
        }
    }

    /// The most the blobs this node keeps may take; no limit when `None`.
    pub fn limit(&self) -> Option<NonZeroU64> {
        self.inner.limit
    }

    /// Notified when room may have been made for a custody fetch that came
    /// up short: an admission in flight when it did has ended. Others notify
    /// it too, for room they make.
    pub fn room_made(&self) -> Arc<Notify> {
        Arc::clone(&self.inner.room_made)
    }

    /// Evicts cached items, in [`eviction_order`], until `files` of `item`,
    /// to be kept for `reason`, fit under the limit alongside everything
    /// kept. Never `item` itself, nor anything kept for a mandatory reason.
    /// When even that is not enough, all that can go is evicted anyway:
    /// whoever wanted the room is likely to want it again.
    ///
    /// Refused with [`StorageError::NoSpace`], evicting nothing, when writing
    /// the files not here yet would leave the volume short of its free space:
    /// an eviction frees space only at the next collection. The reservation
    /// is to be held until the files have arrived.
    pub async fn make_room(
        &self,
        item: ItemId,
        reason: KeepReason,
        files: impl IntoIterator<Item = (ContentHash, u64)>,
    ) -> Result<(Room, Reservation), StorageError> {
        self.evict_for(item, reason, files, WhenShort::EvictAnyway)
            .await
    }

    /// [`Self::make_room`] for `files` of `item`, imported already, to be
    /// kept as this node's own: refused with [`StorageError::OverLimit`] when
    /// what is not cache would go over the limit, counting what is on its way
    /// for a mandatory reason (#310). Files that grow it by nothing go
    /// through even over it. The reservation counts them for the admissions
    /// after it, and is to be held until they are kept.
    pub async fn admit_own(
        &self,
        item: ItemId,
        files: impl IntoIterator<Item = (ContentHash, u64)>,
    ) -> Result<(Room, Reservation), StorageError> {
        let files: Vec<(ContentHash, u64)> = files.into_iter().collect();
        let _making_room = self.inner.making_room.lock().await;
        self.ensure_mandatory_fits(&files).await?;
        let room = self
            .keep_under_limit(item, &files, WhenShort::EvictAnyway)
            .await?;
        Ok((room, self.reserve(files, 0, true)))
    }

    /// [`Self::make_room`], but when even the whole cache is not enough,
    /// nothing is evicted: for custody, which then waits rather than goes
    /// past the limit.
    pub async fn make_room_if_it_fits(
        &self,
        item: ItemId,
        files: impl IntoIterator<Item = (ContentHash, u64)>,
    ) -> Result<(Room, Reservation), StorageError> {
        self.evict_for(item, KeepReason::Custody, files, WhenShort::EvictNothing)
            .await
    }

    /// Holds `bytes` of the volume's free space for a file written to it, an
    /// import or an upload, whose blob is not known; refused when there is
    /// not that much to spare.
    pub async fn reserve_for_file(&self, bytes: u64) -> Result<Reservation, StorageError> {
        let _making_room = self.inner.making_room.lock().await;
        self.ensure_free_space(bytes)?;
        Ok(self.reserve(Vec::new(), bytes, false))
    }

    /// Holds `bytes` of the free space of `dir`'s volume, a download's
    /// destination, kept as free as the blob store's; refused when there is
    /// not that much to spare beside every write in flight (#280). Every write
    /// counts, wherever it goes: a destination on the blob store's volume
    /// shares it with them, and one elsewhere is held to more than it need be,
    /// never less.
    pub async fn reserve_at(&self, dir: &Path, bytes: u64) -> Result<Reservation, StorageError> {
        let _making_room = self.inner.making_room.lock().await;
        let in_flight = self.inner.in_flight().bytes_to_write();
        ensure_free_space(dir, self.inner.free_space.min_free, bytes, in_flight)?;
        Ok(self.reserve(Vec::new(), bytes, false))
    }

    async fn evict_for(
        &self,
        item: ItemId,
        reason: KeepReason,
        files: impl IntoIterator<Item = (ContentHash, u64)>,
        when_short: WhenShort,
    ) -> Result<(Room, Reservation), StorageError> {
        let files: Vec<(ContentHash, u64)> = files.into_iter().collect();
        let _making_room = self.inner.making_room.lock().await;
        let bytes_to_write = self.bytes_not_here(&files).await?;
        self.ensure_free_space(bytes_to_write)?;
        let room = self.keep_under_limit(item, &files, when_short).await?;
        Ok((
            room,
            self.reserve(files, bytes_to_write, reason.is_mandatory()),
        ))
    }

    /// Refuses keeping `files` for a mandatory reason when that, with what is
    /// counted and what is on its way for one, would take what is not cache
    /// over the limit; files that grow it by nothing are never refused.
    async fn ensure_mandatory_fits(
        &self,
        files: &[(ContentHash, u64)],
    ) -> Result<(), StorageError> {
        let Some(limit) = self.inner.limit else {
            return Ok(());
        };
        // Each blob once: one these files share with a fetch counts as theirs.
        let mut on_its_way: BTreeMap<ContentHash, u64> =
            self.inner.in_flight().mandatory_blobs().collect();
        for (blob, _) in files {
            on_its_way.remove(blob);
        }
        let (growth, mandatory) = self
            .inner
            .sources
            .blobs
            .read_kept(|kept| {
                let growth = kept.mandatory_growth(files.iter().copied());
                let mandatory =
                    kept.usage().mandatory_bytes() + kept.mandatory_growth(on_its_way) + growth;
                (growth, mandatory)
            })
            .await?;
        if growth > 0 && mandatory > limit.get() {
            return Err(StorageError::OverLimit { mandatory, limit });
        }
        Ok(())
    }

    /// Refuses writing `bytes` to the blob store's volume, on top of what the
    /// admitted work still has to write, when that would leave it short of
    /// its free space.
    fn ensure_free_space(&self, bytes: u64) -> Result<(), StorageError> {
        let FreeSpace { dir, min_free } = &self.inner.free_space;
        let in_flight = self.inner.in_flight().bytes_to_write();
        ensure_free_space(dir, *min_free, bytes, in_flight)
    }

    /// The bytes of `files` that are not all here: what fetching them writes.
    async fn bytes_not_here(&self, files: &[(ContentHash, u64)]) -> Result<u64, StorageError> {
        let mut missing: u64 = 0;
        for &(hash, bytes) in files {
            if !self.inner.sources.blobs.has(hash).await? {
                // Sizes come from the catalogue, any member's word.
                missing = missing.saturating_add(bytes);
            }
        }
        Ok(missing)
    }

    fn reserve(
        &self,
        blobs: Vec<(ContentHash, u64)>,
        bytes_to_write: u64,
        mandatory: bool,
    ) -> Reservation {
        let mut in_flight = self.inner.in_flight();
        let id = in_flight.next_id;
        in_flight.next_id += 1;
        in_flight.reserved.insert(
            id,
            Reserved {
                blobs,
                mandatory,
                bytes_to_write,
            },
        );
        Reservation {
            inner: Arc::clone(&self.inner),
            id,
        }
    }

    /// Evicts for `files` to fit under the limit, counting the blobs of the
    /// admitted work not counted as kept yet. What is kept is read from its
    /// count (#310), and the cache is ordered only when something has to go.
    async fn keep_under_limit(
        &self,
        item: ItemId,
        files: &[(ContentHash, u64)],
        when_short: WhenShort,
    ) -> Result<Room, StorageError> {
        let Some(limit) = self.inner.limit else {
            return Ok(Room::Made);
        };
        let sources = &self.inner.sources;
        // Each blob once, however many admissions want it.
        let (in_flight, arriving): (Vec<u64>, BTreeMap<ContentHash, u64>) = {
            let in_flight = self.inner.in_flight();
            let arriving = in_flight.blobs().chain(files.iter().copied()).collect();
            (in_flight.reserved.keys().copied().collect(), arriving)
        };
        let fits = sources
            .blobs
            .read_kept(|kept| {
                kept.usage().total_bytes() + kept.uncounted_bytes(arriving.clone()) <= limit.get()
            })
            .await?;
        if fits {
            return Ok(Room::Made);
        }
        let last_used = sources.store.last_used().await?;
        let online = sources.availability.online().borrow().clone();
        let replicas = usize::from(sources.membership.borrow().settings().replicas.get());
        let plan = sources
            .blobs
            .read_kept(|kept| {
                kept.evictions(item, kept.uncounted_bytes(arriving), limit.get(), |item| {
                    eviction_order(
                        copies_elsewhere(&sources.availability, item, &online),
                        replicas,
                        last_used.get(&item).copied(),
                    )
                })
            })
            .await?;
        if plan.short_by > 0 && when_short == WhenShort::EvictNothing {
            self.wake_custody_when_any_ends(&in_flight);
            return Ok(Room::Short(plan.short_by));
        }
        for evicted in plan.items {
            self.evict(evicted).await?;
        }
        Ok(match plan.short_by {
            0 => Room::Made,
            short_by => Room::Short(short_by),
        })
    }

    /// Has [`Self::room_made`] notified when the first of the admissions
    /// `counted` ends, or at once when one has since they were counted.
    fn wake_custody_when_any_ends(&self, counted: &[u64]) {
        if counted.is_empty() {
            return;
        }
        let mut in_flight = self.inner.in_flight();
        if counted.iter().all(|id| in_flight.reserved.contains_key(id)) {
            in_flight.custody_waits_on.extend(counted);
        } else {
            self.inner.room_made.notify_one();
        }
    }

    /// Lets go of `item`'s cached blobs; they go at the next collection.
    async fn evict(&self, item: ItemId) -> Result<(), StorageError> {
        let blobs = &self.inner.sources.blobs;
        for blob in blobs.kept_for(KeepReason::Cache, item).await? {
            blobs.release(KeepReason::Cache, item, blob).await?;
        }
        self.inner.sources.holdings.forget(item);
        tracing::info!(%item, "evicted from the cache to stay within the storage limit");
        Ok(())
    }
}

/// Refuses writing `bytes` to `dir`'s volume, with `in_flight` more on their
/// way, when that would leave less than `min_free` of it free. Writing
/// nothing is never refused.
fn ensure_free_space(
    dir: &Path,
    min_free: Percent,
    bytes: u64,
    in_flight: u64,
) -> Result<(), StorageError> {
    if bytes == 0 {
        return Ok(());
    }
    let volume = fs4::statvfs(dir).map_err(|source| StorageError::FreeSpace {
        dir: dir.to_owned(),
        source,
    })?;
    let to_write = bytes.saturating_add(in_flight);
    match short_of_free_space(
        volume.available_space(),
        volume.total_space(),
        min_free,
        to_write,
    ) {
        0 => Ok(()),
        short_by => Err(StorageError::NoSpace {
            dir: dir.to_owned(),
            short_by,
            min_free,
        }),
    }
}

/// How far writing `bytes` to a volume of `total` bytes, `available` of them
/// free, leaves it short of `min_free` of it free.
fn short_of_free_space(available: u64, total: u64, min_free: Percent, bytes: u64) -> u64 {
    bytes
        .saturating_add(min_free.of(total))
        .saturating_sub(available)
}

/// How many members in `online` hold a real copy of `item`: never this
/// node, which is neither.
pub(crate) fn copies_elsewhere(
    availability: &Availability,
    item: ItemId,
    online: &BTreeSet<MemberId>,
) -> usize {
    availability
        .real_holders(&item)
        .iter()
        .filter(|member| online.contains(member))
        .count()
}

/// Which cached item goes first, the lowest first (5e-8): the one with the
/// most `copies_elsewhere`, counted up to `replicas`, since past that an item
/// is safe; then the one used longest ago, never used counting as oldest. An
/// item short of copies goes last, never not at all.
fn eviction_order(
    copies_elsewhere: usize,
    replicas: usize,
    last_used: Option<SystemTime>,
) -> (Reverse<usize>, Option<SystemTime>) {
    (Reverse(copies_elsewhere.min(replicas)), last_used)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn at(secs: u64) -> Option<SystemTime> {
        Some(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
    }

    #[test]
    fn more_copies_elsewhere_go_first_though_used_more_recently() {
        assert!(eviction_order(2, 3, at(200)) < eviction_order(1, 3, at(100)));
        assert!(eviction_order(1, 3, None) < eviction_order(0, 3, None));
    }

    #[test]
    fn with_as_many_copies_the_older_goes_first() {
        assert!(eviction_order(1, 3, at(100)) < eviction_order(1, 3, at(200)));
        assert!(eviction_order(1, 3, None) < eviction_order(1, 3, at(100)));
    }

    #[test]
    fn the_free_space_kept_is_a_share_of_the_whole_volume() {
        let five = Percent::try_from(5).expect("5 is a percentage");
        // 50 of 1000 stay free, so 150 free take 100 more, and not 101.
        assert_eq!(short_of_free_space(150, 1_000, five, 100), 0);
        assert_eq!(short_of_free_space(150, 1_000, five, 101), 1);
        let none = Percent::try_from(0).expect("0 is a percentage");
        assert_eq!(short_of_free_space(150, 1_000, none, 150), 0);
        assert_eq!(
            short_of_free_space(150, 1_000, none, u64::MAX),
            u64::MAX - 150
        );
    }

    #[test]
    fn copies_past_replicas_count_as_replicas() {
        assert!(eviction_order(3, 3, at(100)) < eviction_order(5, 3, at(200)));
    }
}
