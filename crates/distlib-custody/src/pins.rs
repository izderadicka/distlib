//! The pin manager (phase 5's D7): keeps what this node is custodian of with a
//! `custody/` tag on each of the item's files, fetching what is not here
//! within the storage limit, and lets go of what it no longer is, into the
//! cache, once `replicas` members obliged to keep the item hold it elsewhere.

use std::{
    collections::{BTreeSet, HashMap},
    num::NonZeroUsize,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, SystemTime},
};

use distlib_consensus::{MembershipState, UpgradeRequired};
use distlib_core::{ContentHash, CustodyGroup, Event, ItemId, KeepReason, MemberId};
use distlib_net::{Blobs, NetError};
use distlib_store::{Store, StoreError};
use distlib_sync::{Availability, Catalogue, Holdings, SyncError, availability::ask_order};
use serde::Serialize;
use tokio::{
    sync::{
        Notify, OwnedSemaphorePermit, Semaphore,
        broadcast::{self, error::RecvError},
        watch,
    },
    task::{self, AbortHandle, JoinError, JoinHandle, JoinSet},
    time::{Instant, sleep_until},
};
use tracing::Instrument as _;

use crate::{
    Custody, CustodyChange,
    emergency::Emergency,
    failed_copies,
    retry::Failures,
    storage::{Room, Storage, StorageError, copies_elsewhere},
};

/// How long a fetch may go without a byte arriving before it is given up,
/// to be asked again when availability changes or its retry is due.
const STALLED_AFTER: Duration = Duration::from_secs(60);

/// How long availability changes are gathered before they are acted on:
/// each one is a look at every item, and a group's heartbeats bring many.
pub(crate) const AVAILABILITY_GATHERED_FOR: Duration = Duration::from_secs(1);

/// What the pin manager keeps items with, and decides from.
pub struct PinSources {
    /// For the group's `replicas` and its members.
    pub membership: watch::Receiver<MembershipState>,
    /// An item's files.
    pub store: Store,
    pub blobs: Blobs,
    /// Who is online, and what they hold.
    pub availability: Availability,
    /// What this node holds, rechecked once an item is fetched.
    pub holdings: Holdings,
    /// Where availability changes are announced.
    pub events: broadcast::Receiver<Event>,
    /// Where room is made for what custody fetches.
    pub storage: Storage,
    /// The probe failures, which say which copies are not real.
    pub catalogue: Catalogue,
    /// Set once this node stops following the log until it is upgraded:
    /// from then on it releases nothing (5d-8).
    pub upgrade_required: watch::Receiver<Option<UpgradeRequired>>,
}

/// How many items the pin manager has in each state, for `node.status`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PinCounts {
    pub queued: usize,
    pub fetching: usize,
    pub failed: usize,
    pub waiting_for_room: usize,
    pub kept: usize,
    pub releasing: usize,
}

/// Keeps this node's custody in its blob store, and the emergency copies of
/// items down to their last copy (D6), in the background.
#[derive(Debug)]
pub struct PinManager {
    /// Custody's task, the emergency copies' and the failed copies'.
    tasks: Mutex<Vec<JoinHandle<()>>>,
    counts: watch::Receiver<PinCounts>,
}

impl Drop for PinManager {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl PinManager {
    /// Starts keeping `me`'s custody, as `custody` computes it, fetching up
    /// to `max_fetches` items at once, and the emergency copies that are
    /// `me`'s to make.
    pub fn start(
        me: MemberId,
        custody: &Custody,
        sources: PinSources,
        max_fetches: NonZeroUsize,
    ) -> Self {
        let (counts_sender, counts) = watch::channel(PinCounts::default());
        let PinSources {
            membership,
            store,
            blobs,
            availability,
            holdings,
            events,
            storage,
            catalogue,
            upgrade_required,
        } = sources;
        let following_failed_copies =
            failed_copies::follow(catalogue, availability.clone(), membership.clone());
        // Shared with the storage, which notifies it when a fetch in flight
        // ends while custody waits for room.
        let room_made = storage.room_made();
        let keeper = Keeper {
            me,
            membership,
            store,
            blobs,
            availability,
            holdings,
            storage,
            fetch_slots: Arc::new(Semaphore::new(max_fetches.get())),
        };
        let emergency = Emergency::new(
            keeper.clone(),
            custody.clone(),
            upgrade_required.clone(),
            Arc::clone(&room_made),
        );
        let emergency_events = events.resubscribe();
        let pins = Pins {
            keeper,
            custody: custody.clone(),
            pins: HashMap::new(),
            next_turn: Turn::default(),
            max_fetches,
            counts: counts_sender,
            upgrade_required,
            room_made,
            fetches: Fetches::default(),
        };
        // Subscribed here, before the tasks run: a pass that finishes while
        // they start is still heard.
        let (changes, emergency_changes) = (custody.changes(), custody.changes());
        Self {
            tasks: Mutex::new(vec![
                tokio::spawn(pins.run(changes, events).in_current_span()),
                tokio::spawn(
                    emergency
                        .run(emergency_events, emergency_changes)
                        .in_current_span(),
                ),
                tokio::spawn(following_failed_copies.in_current_span()),
            ]),
            counts,
        }
    }

    /// How many items are in each state, kept up to date.
    pub fn counts(&self) -> watch::Receiver<PinCounts> {
        self.counts.clone()
    }

    /// Stops the tasks. Dropping this does the same.
    pub fn shutdown(&self) {
        let tasks = std::mem::take(&mut *self.tasks.lock().unwrap_or_else(PoisonError::into_inner));
        for task in tasks {
            task.abort();
        }
    }
}

/// Where one item the pin manager looks after stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pin {
    /// Waiting its turn to be fetched: the items with the fewest live copies
    /// go first, counted when a slot frees, so a queue is reordered as
    /// copies come and go and a fetch under way is never restarted. Among
    /// items with as many copies, the earliest `turn` goes first.
    Queued { turn: Turn, failures: Failures },
    /// Being fetched by `task`, or waiting in it for a fetch slot an
    /// emergency copy holds, and what happened meanwhile.
    Fetching {
        task: task::Id,
        /// The item changed: it is fetched again however this fetch ends,
        /// since a file may have been added after the fetch read it.
        wanted_again: bool,
        /// A fetch that then fails is asked again at once, not at the next
        /// change.
        availability_changed: bool,
        failures: Failures,
    },
    /// Its fetch failed: asked again when availability changes, and at
    /// `retry_at` whatever happens.
    Failed {
        failures: Failures,
        retry_at: Instant,
    },
    /// Not fetched, since it would not fit within the storage limit even
    /// with the whole cache evicted: asked again when this node lets go of
    /// custody of an item, and at start.
    WaitingForRoom,
    /// Tagged, and every file here.
    Kept,
    /// No longer this node's: kept until enough copies are elsewhere.
    Releasing,
}

/// When an item joined the queue.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Turn(u64);

impl Turn {
    /// This turn, moving `self` on to the next one.
    fn take(&mut self) -> Self {
        let turn = *self;
        self.0 += 1;
        turn
    }
}

/// The task's state: every item with `custody/` tags, or about to have them.
struct Pins {
    keeper: Keeper,
    custody: Custody,
    pins: HashMap<ItemId, Pin>,
    /// The turn the next item to join the queue gets.
    next_turn: Turn,
    max_fetches: NonZeroUsize,
    counts: watch::Sender<PinCounts>,
    upgrade_required: watch::Receiver<Option<UpgradeRequired>>,
    /// Told when an emergency copy becomes cache, which is room to evict.
    room_made: Arc<Notify>,
    fetches: Fetches,
}

/// What a fetch task ends with.
type Fetched = (ItemId, Result<(), KeepError>);

/// The custody fetches under way, each of which can be stopped.
#[derive(Default)]
struct Fetches {
    running: JoinSet<Fetched>,
    aborts: HashMap<task::Id, AbortHandle>,
}

impl Fetches {
    fn len(&self) -> usize {
        self.running.len()
    }

    /// Keeps `item` for custody in a task of its own, and says which.
    fn start(&mut self, keeper: Keeper, item: ItemId) -> task::Id {
        let abort = self.running.spawn(
            async move {
                let slot = keeper.fetch_slot().await;
                (item, keeper.keep(item, KeepReason::Custody, slot).await)
            }
            .in_current_span(),
        );
        let task = abort.id();
        self.aborts.insert(task, abort);
        task
    }

    /// Stops `task`; it ends cancelled.
    fn stop(&mut self, task: task::Id) {
        if let Some(abort) = self.aborts.remove(&task) {
            abort.abort();
        }
    }

    /// The next fetch to end, and which task it was.
    async fn next_ended(&mut self) -> Option<Result<(task::Id, Fetched), JoinError>> {
        let ended = self.running.join_next_with_id().await?;
        let task = match &ended {
            Ok((task, _)) => *task,
            Err(error) => error.id(),
        };
        self.aborts.remove(&task);
        Some(ended)
    }
}

impl Pins {
    async fn run(
        mut self,
        mut changes: broadcast::Receiver<CustodyChange>,
        mut events: broadcast::Receiver<Event>,
    ) {
        match self.keeper.blobs.kept(KeepReason::Custody).await {
            Ok(kept) => self
                .pins
                .extend(kept.into_iter().map(|(item, _)| (item, Pin::Kept))),
            Err(error) => {
                tracing::error!(%error, "could not read what this node keeps for custody; the pin manager stops");
                return;
            }
        }
        // Custody computed before this started: nothing will announce it.
        self.read_custody_again().await;

        let mut look_at_availability: Option<Instant> = None;
        loop {
            self.start_fetches();
            self.publish_counts();
            let next_retry = self.next_retry();
            tokio::select! {
                change = changes.recv() => match change {
                    Ok(CustodyChange::Recomputed) => self.read_custody_again().await,
                    Ok(CustodyChange::Item { item, mine: true }) => self.want(item),
                    Ok(CustodyChange::Item { item, mine: false }) => self.lose(item).await,
                    Err(RecvError::Lagged(missed)) => {
                        tracing::warn!(missed, "the pin manager missed custody changes; reading them all again");
                        self.read_custody_again().await;
                    }
                    Err(RecvError::Closed) => {
                        tracing::error!("custody is gone; the pin manager stops");
                        return;
                    }
                },
                event = events.recv() => match event {
                    Ok(Event::AvailabilityChanged { .. }) | Err(RecvError::Lagged(_)) => {
                        look_at_availability
                            .get_or_insert_with(|| Instant::now() + AVAILABILITY_GATHERED_FOR);
                    }
                    Ok(_) => {}
                    Err(RecvError::Closed) => {
                        tracing::error!("the event bus is gone; the pin manager stops");
                        return;
                    }
                },
                () = sleep_until(look_at_availability.unwrap_or_else(Instant::now)),
                    if look_at_availability.is_some() =>
                {
                    look_at_availability = None;
                    self.availability_changed().await;
                }
                () = sleep_until(next_retry.unwrap_or_else(Instant::now)), if next_retry.is_some() => {
                    self.retry_due(Instant::now());
                }
                Some(ended) = self.fetches.next_ended() => match ended {
                    Ok((_, (item, kept))) => self.fetched(item, kept).await,
                    Err(error) => {
                        if let Some(item) = fetched_by(&self.pins, error.id()) {
                            let failed = if error.is_cancelled() {
                                KeepError::Stopped
                            } else {
                                KeepError::Panicked(error)
                            };
                            self.fetched(item, Err(failed)).await;
                        }
                    }
                },
                () = self.room_made.notified() => self.ask_again_for_room(),
            }
        }
    }

    fn publish_counts(&self) {
        let counts = self
            .pins
            .values()
            .fold(PinCounts::default(), |mut counts, pin| {
                match pin {
                    Pin::Queued { .. } => counts.queued += 1,
                    Pin::Fetching { .. } => counts.fetching += 1,
                    Pin::Failed { .. } => counts.failed += 1,
                    Pin::WaitingForRoom => counts.waiting_for_room += 1,
                    Pin::Kept => counts.kept += 1,
                    Pin::Releasing => counts.releasing += 1,
                }
                counts
            });
        if self.counts.borrow().waiting_for_room == 0 && counts.waiting_for_room > 0 {
            tracing::error!(
                items = counts.waiting_for_room,
                "custody does not fit within the storage limit; items wait for room, each a copy short"
            );
        }
        self.counts.send_if_modified(|published| {
            let changed = *published != counts;
            *published = counts;
            changed
        });
    }

    /// Every item this node keeps, against what it looks after: run after
    /// each whole pass. Nothing before custody's first pass, which would
    /// release everything.
    async fn read_custody_again(&mut self) {
        let Some(mine) = self.custody.my_items() else {
            return;
        };
        for item in &mine {
            let needs_keeping = match self.pins.get(item) {
                None | Some(Pin::Releasing) => true,
                Some(Pin::Kept) => !self.keeper.holdings.holds(*item),
                // A pass makes no room: letting go of an item does.
                Some(
                    Pin::Queued { .. }
                    | Pin::Fetching { .. }
                    | Pin::Failed { .. }
                    | Pin::WaitingForRoom,
                ) => false,
            };
            if needs_keeping {
                self.want(*item);
            }
        }
        let lost: Vec<ItemId> = self
            .pins
            .keys()
            .filter(|item| !mine.contains(item))
            .copied()
            .collect();
        for item in lost {
            self.lose(item).await;
        }
    }

    /// Queues `item` to be kept, or, if it is being fetched, to be fetched
    /// again once that ends.
    fn want(&mut self, item: ItemId) {
        let pin = wanted(self.pins.get(&item).copied(), self.next_turn.take());
        self.pins.insert(item, pin);
    }

    /// The state of an item joining the queue now, behind those already in.
    fn queued(&mut self) -> Pin {
        Pin::Queued {
            turn: self.next_turn.take(),
            failures: Failures::default(),
        }
    }

    /// `item` is no longer this node's. One being fetched is stopped, and
    /// decided once its task has ended, since the fetch may already have
    /// arrived (6e-0: a fetch released went on to fill the volume).
    async fn lose(&mut self, item: ItemId) {
        match self.pins.get(&item) {
            None => {}
            Some(Pin::Fetching { task, .. }) => self.fetches.stop(*task),
            Some(_) => self.release_if_safe(item).await,
        }
    }

    fn start_fetches(&mut self) {
        let free = self.max_fetches.get().saturating_sub(self.fetches.len());
        if free == 0 {
            return;
        }
        for (item, failures) in self.fewest_copies_first(free) {
            let task = self.fetches.start(self.keeper.clone(), item);
            self.pins.insert(
                item,
                Pin::Fetching {
                    task,
                    wanted_again: false,
                    availability_changed: false,
                    failures,
                },
            );
        }
    }

    /// Up to `count` of the queued items, those with the fewest live copies
    /// first.
    fn fewest_copies_first(&self, count: usize) -> Vec<(ItemId, Failures)> {
        if !self
            .pins
            .values()
            .any(|pin| matches!(pin, Pin::Queued { .. }))
        {
            return Vec::new();
        }
        // Cloned rather than borrowed: the holders' lock is taken per item.
        let online = self.keeper.availability.online().borrow().clone();
        next_to_fetch(&self.pins, count, |item| {
            copies_elsewhere(&self.keeper.availability, item, &online)
        })
    }

    async fn fetched(&mut self, item: ItemId, kept: Result<(), KeepError>) {
        let Some(fetching @ Pin::Fetching { wanted_again, .. }) = self.pins.get(&item).copied()
        else {
            return;
        };
        if !self.custody.keeps(item) {
            // Lost while it was being fetched.
            self.release_if_safe(item).await;
            return;
        }
        let next = match kept {
            Ok(()) => {
                tracing::debug!(%item, "kept for custody");
                if wanted_again {
                    self.queued()
                } else {
                    Pin::Kept
                }
            }
            // Stopped when the item was let go of, and wanted again since.
            Err(KeepError::Stopped) => self.queued(),
            Err(KeepError::NoRoom { short_by }) => {
                tracing::debug!(%item, short_by, "waiting for room within the storage limit");
                if wanted_again {
                    self.queued()
                } else {
                    Pin::WaitingForRoom
                }
            }
            Err(error) => {
                // Asked again on its own, so a warning, whatever the cause.
                tracing::warn!(%item, %error, "could not keep an item for custody; asking again when availability changes or its retry is due");
                after_a_failure(fetching, self.next_turn.take(), Instant::now())
            }
        };
        self.pins.insert(item, next);
    }

    /// When the first failed fetch is due to be asked again.
    fn next_retry(&self) -> Option<Instant> {
        self.pins
            .values()
            .filter_map(|pin| match pin {
                Pin::Failed { retry_at, .. } => Some(*retry_at),
                _ => None,
            })
            .min()
    }

    /// Queues the failed fetches whose retry is due at `now`.
    fn retry_due(&mut self, now: Instant) {
        for pin in self.pins.values_mut() {
            if let Pin::Failed { failures, retry_at } = *pin
                && retry_at <= now
            {
                *pin = Pin::Queued {
                    turn: self.next_turn.take(),
                    failures,
                };
            }
        }
    }

    /// A member came or went, or announced what it holds: a fetch that
    /// failed may now succeed, and an item may now have its copies elsewhere.
    async fn availability_changed(&mut self) {
        let mut releasing = Vec::new();
        for (item, pin) in &mut self.pins {
            match pin {
                Pin::Fetching {
                    availability_changed,
                    ..
                } => *availability_changed = true,
                Pin::Failed { failures, .. } => {
                    *pin = Pin::Queued {
                        turn: self.next_turn.take(),
                        failures: *failures,
                    };
                }
                Pin::Releasing => releasing.push(*item),
                Pin::Queued { .. } | Pin::Kept | Pin::WaitingForRoom => {}
            }
        }
        for item in releasing {
            self.release_if_safe(item).await;
        }
    }

    /// Lets go of `item` into the cache, once its copies elsewhere make up
    /// for this one, if this node holds it.
    ///
    /// Never while this node waits for an upgrade: its view of the group is
    /// behind, and when versions disagree, more copies are kept (5d-8). The
    /// item waits in `Releasing` for the upgraded build to decide.
    async fn release_if_safe(&mut self, item: ItemId) {
        let waits_for_an_upgrade = self.upgrade_required.borrow().is_some();
        if waits_for_an_upgrade
            || (self.keeper.holdings.holds(item) && !self.enough_copies_elsewhere(item).await)
        {
            self.pins.insert(item, Pin::Releasing);
            return;
        }
        match self.keeper.move_to_cache(item, KeepReason::Custody).await {
            Ok(()) => {
                self.pins.remove(&item);
                tracing::debug!(%item, "no longer custodian; kept as cache");
                self.ask_again_for_room();
            }
            Err(error) => {
                tracing::error!(%item, %error, "could not release an item into the cache; trying again when availability changes");
                self.pins.insert(item, Pin::Releasing);
            }
        }
    }

    /// Whether `item`'s copies elsewhere make up for this one, counting only
    /// the members obliged to keep it under the settled group. Not while
    /// custody or the item is unknown here.
    async fn enough_copies_elsewhere(&self, item: ItemId) -> bool {
        let Some(group) = self.custody.group() else {
            return false;
        };
        self.keeper
            .enough_copies_elsewhere(item, &group)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(%item, %error, "could not read an item to let go of; trying again when availability changes");
                false
            })
    }

    /// What waits for room is asked again: an item let go of into the cache,
    /// or an emergency copy that became cache, is room that can be evicted.
    fn ask_again_for_room(&mut self) {
        for pin in self.pins.values_mut() {
            if *pin == Pin::WaitingForRoom {
                *pin = Pin::Queued {
                    turn: self.next_turn.take(),
                    failures: Failures::default(),
                };
            }
        }
    }
}

/// What wanting an item makes of its `pin`: queued at `turn`, unless it is
/// waiting already, which keeps its place, or being fetched, which is then
/// fetched again. A failed one keeps its count of failures.
fn wanted(pin: Option<Pin>, turn: Turn) -> Pin {
    match pin {
        None | Some(Pin::WaitingForRoom | Pin::Kept | Pin::Releasing) => Pin::Queued {
            turn,
            failures: Failures::default(),
        },
        Some(Pin::Failed { failures, .. }) => Pin::Queued { turn, failures },
        Some(queued @ Pin::Queued { .. }) => queued,
        Some(Pin::Fetching {
            task,
            availability_changed,
            failures,
            ..
        }) => Pin::Fetching {
            task,
            wanted_again: true,
            availability_changed,
            failures,
        },
    }
}

/// What a fetch that failed at `now` makes of its `fetching` pin: queued at
/// `turn` if the item or availability changed meanwhile, otherwise failed
/// until its retry is due. Any other pin is left as it is.
fn after_a_failure(fetching: Pin, turn: Turn, now: Instant) -> Pin {
    let Pin::Fetching {
        wanted_again,
        availability_changed,
        failures,
        ..
    } = fetching
    else {
        return fetching;
    };
    let (failures, retry_at) = failures.one_more(now);
    if wanted_again || availability_changed {
        Pin::Queued { turn, failures }
    } else {
        Pin::Failed { failures, retry_at }
    }
}

/// The item `task` was fetching.
fn fetched_by(pins: &HashMap<ItemId, Pin>, task: task::Id) -> Option<ItemId> {
    pins.iter().find_map(|(item, pin)| {
        matches!(pin, Pin::Fetching { task: fetching, .. } if *fetching == task).then_some(*item)
    })
}

/// Up to `count` of the queued items in `pins`, with their failures: those
/// with the fewest live copies as `live_copies` counts them, an item down to
/// one copy before one at two, and among as many the earliest turn.
fn next_to_fetch(
    pins: &HashMap<ItemId, Pin>,
    count: usize,
    live_copies: impl Fn(ItemId) -> usize,
) -> Vec<(ItemId, Failures)> {
    let mut queued: Vec<((usize, Turn), ItemId, Failures)> = pins
        .iter()
        .filter_map(|(item, pin)| match pin {
            Pin::Queued { turn, failures } => Some(((live_copies(*item), *turn), *item, *failures)),
            _ => None,
        })
        .collect();
    if queued.len() > count {
        queued.select_nth_unstable_by_key(count, |(order, ..)| *order);
        queued.truncate(count);
    }
    queued
        .into_iter()
        .map(|(_, item, failures)| (item, failures))
        .collect()
}

/// Why an item could not be kept.
#[derive(Debug, thiserror::Error)]
pub(crate) enum KeepError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Blobs(#[from] NetError),
    #[error(transparent)]
    Holdings(#[from] SyncError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("no byte arrived for {STALLED_AFTER:?}")]
    Stalled,
    #[error("{short_by} bytes short of room within the storage limit")]
    NoRoom { short_by: u64 },
    #[error("the fetch panicked")]
    Panicked(#[source] task::JoinError),
    #[error("the fetch was stopped, the item no longer this node's")]
    Stopped,
}

/// What a fetch needs, cloned into its task.
#[derive(Clone)]
pub(crate) struct Keeper {
    pub(crate) me: MemberId,
    pub(crate) membership: watch::Receiver<MembershipState>,
    pub(crate) store: Store,
    blobs: Blobs,
    pub(crate) availability: Availability,
    pub(crate) holdings: Holdings,
    storage: Storage,
    /// `max_fetches` places, shared by custody and the emergency copies, so
    /// that copies which cannot be evicted arrive no faster than custody.
    fetch_slots: Arc<Semaphore>,
}

/// One of the `max_fetches` places, held for as long as a fetch runs.
#[derive(Debug)]
pub(crate) struct FetchSlot {
    _permit: OwnedSemaphorePermit,
}

impl Keeper {
    /// Tags each of `item_id`'s files for `reason`, makes room for them, and
    /// fetches the ones not here. A file already here, cached by a download
    /// say, is only tagged.
    ///
    /// Tagged before room is made, so a cached copy is kept for `reason`
    /// before anything is let go of. When even the whole cache is not room
    /// enough, custody evicts nothing and is not fetched; an emergency copy
    /// is fetched all the same, since a last copy matters more than the
    /// limit. Neither is fetched when the volume would be left short of its
    /// free space; both are asked again when their retry is due.
    ///
    /// Holds one of the fetch slots throughout, taken before, so nothing is
    /// tagged or evicted for an item still waiting its turn.
    pub(crate) async fn keep(
        &self,
        item_id: ItemId,
        reason: KeepReason,
        _slot: FetchSlot,
    ) -> Result<(), KeepError> {
        let Some(stored) = self.store.item(item_id).await? else {
            tracing::debug!(item = %item_id, ?reason, "not in the read model; nothing kept");
            return Ok(());
        };
        let files: Vec<(ContentHash, u64)> = stored
            .item
            .files
            .iter()
            .map(|(hash, file)| (*hash, file.size))
            .collect();
        for (hash, _) in &files {
            self.blobs.keep(reason, item_id, *hash).await?;
        }
        let sizes = files.iter().copied();
        // Held until the files are fetched, or the fetch fails or is aborted.
        let (room, _reserved) = if reason == KeepReason::Custody {
            self.storage.make_room_if_it_fits(item_id, sizes).await?
        } else {
            self.storage.make_room(item_id, sizes).await?
        };
        if let Room::Short(short_by) = room {
            if reason == KeepReason::Custody {
                return Err(KeepError::NoRoom { short_by });
            }
            tracing::warn!(item = %item_id, ?reason, short_by, "kept over the storage limit, with the whole cache evicted");
        }
        let providers = self.providers(item_id);
        let mut fetched = 0;
        for &(hash, size) in &files {
            if !self.blobs.has(hash).await? {
                fetch_until_stalled(&self.blobs, hash, size, providers.clone()).await?;
                fetched += 1;
            }
        }
        let held = self.holdings.recheck(&stored.item).await?;
        tracing::debug!(item = %item_id, ?reason, files = files.len(), fetched, held, "files fetched");
        Ok(())
    }

    /// One of the fetch slots, once one is free.
    pub(crate) async fn fetch_slot(&self) -> FetchSlot {
        let permit = Arc::clone(&self.fetch_slots)
            .acquire_owned()
            .await
            .expect("the fetch slots are never closed");
        FetchSlot { _permit: permit }
    }

    /// One of the fetch slots, if one is free now.
    pub(crate) fn free_fetch_slot(&self) -> Option<FetchSlot> {
        let permit = Arc::clone(&self.fetch_slots).try_acquire_owned().ok()?;
        Some(FetchSlot { _permit: permit })
    }

    /// Ends once a fetch slot is free, without taking it.
    pub(crate) fn fetch_slot_freed(&self) -> impl Future<Output = ()> + 'static {
        let slots = Arc::clone(&self.fetch_slots);
        async move {
            drop(slots.acquire_owned().await);
        }
    }

    /// Every other member, in the order to ask them for `item`.
    fn providers(&self, item: ItemId) -> Vec<MemberId> {
        let online = self.availability.online().borrow().clone();
        let members: Vec<MemberId> = self
            .membership
            .borrow()
            .members()
            .map(|record| record.member_id)
            .filter(|member| *member != self.me)
            .collect();
        ask_order(&self.availability.holders(&item), &online, members)
    }

    /// Whether `item`'s copies elsewhere make up for this one under `group`:
    /// those of the members obliged to keep it (5e-6). Not while the item is
    /// unknown here.
    pub(crate) async fn enough_copies_elsewhere(
        &self,
        item: ItemId,
        group: &CustodyGroup,
    ) -> Result<bool, StoreError> {
        Ok(self.store.item(item).await?.is_some_and(|stored| {
            self.enough_obliged_copies(item, &group.obliged_holders(&stored.custody_item()))
        }))
    }

    /// Whether `replicas` online members of `obliged` hold a real copy of
    /// `item`. Not while anyone online has not said what they hold. Online
    /// and holding are about the other members: this node is never either.
    fn enough_obliged_copies(&self, item: ItemId, obliged: &[MemberId]) -> bool {
        let online = self.availability.online().borrow().clone();
        if online
            .iter()
            .any(|member| !self.availability.knows_holdings_of(member))
        {
            return false;
        }
        let real_holders = self.availability.real_holders(&item);
        let obliged_copies = obliged
            .iter()
            .filter(|member| online.contains(member) && real_holders.contains(member))
            .count();
        obliged_copies >= usize::from(self.membership.borrow().settings().replicas.get())
    }

    /// The items this node keeps blobs of for `reason`.
    pub(crate) async fn kept_items(
        &self,
        reason: KeepReason,
    ) -> Result<BTreeSet<ItemId>, NetError> {
        Ok(self
            .blobs
            .kept(reason)
            .await?
            .into_iter()
            .map(|(item, _)| item)
            .collect())
    }

    /// Moves `item`'s blobs kept for `from` to the cache: the cache's tag
    /// first, so no collection in between finds them unkept. Arriving in the
    /// cache counts as a use, so it is not the first to go.
    pub(crate) async fn move_to_cache(
        &self,
        item: ItemId,
        from: KeepReason,
    ) -> Result<(), KeepError> {
        for hash in self.blobs.kept_for(from, item).await? {
            self.blobs.keep(KeepReason::Cache, item, hash).await?;
            self.blobs.release(from, item, hash).await?;
        }
        self.store.mark_used(item, SystemTime::now()).await?;
        Ok(())
    }
}

/// [`Blobs::fetch_with_progress`], given up once [`STALLED_AFTER`] passes
/// without a byte: how long a file takes is a matter of its size, how long it
/// goes without progress is not.
async fn fetch_until_stalled(
    blobs: &Blobs,
    hash: ContentHash,
    declared: u64,
    providers: Vec<MemberId>,
) -> Result<(), KeepError> {
    let (progressed, mut progress) = watch::channel(());
    let fetch = blobs.fetch_with_progress(hash, declared, providers, move |_offset| {
        progressed.send_replace(());
    });
    tokio::pin!(fetch);
    loop {
        tokio::select! {
            biased;
            fetched = &mut fetch => return Ok(fetched?),
            moved = tokio::time::timeout(STALLED_AFTER, progress.changed()) => {
                if moved.is_err() {
                    return Err(KeepError::Stalled);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn item(byte: u8) -> ItemId {
        ItemId::from_content_hashes(&[[byte; 32]])
    }

    /// What `next_to_fetch` picks from `queued`, given as (item, live
    /// copies, turn), as a set: those picked start together.
    fn picked(queued: &[(ItemId, usize, u64)], count: usize) -> BTreeSet<ItemId> {
        let pins = queued
            .iter()
            .map(|(item, _, turn)| (*item, queued_at(*turn)))
            .collect();
        let copies = |wanted: ItemId| {
            queued
                .iter()
                .find(|(item, _, _)| *item == wanted)
                .map_or(0, |(_, copies, _)| *copies)
        };
        next_to_fetch(&pins, count, copies)
            .into_iter()
            .map(|(item, _)| item)
            .collect()
    }

    fn queued_at(turn: u64) -> Pin {
        Pin::Queued {
            turn: Turn(turn),
            failures: Failures::default(),
        }
    }

    /// A pin that failed once at `now`.
    fn failed_once(now: Instant) -> Pin {
        let (failures, retry_at) = Failures::default().one_more(now);
        Pin::Failed { failures, retry_at }
    }

    #[test]
    fn fewer_copies_go_before_an_earlier_turn() {
        let queued = [(item(1), 2, 0), (item(2), 1, 5)];
        assert_eq!(picked(&queued, 1), BTreeSet::from([item(2)]));
    }

    #[test]
    fn among_as_many_copies_the_earliest_turn_goes_first() {
        // The latest turn goes to the lowest id, so an order by id would
        // pick it.
        let mut ids = [item(1), item(2), item(3)];
        ids.sort();
        let [lowest, middle, highest] = ids;
        let queued = [(lowest, 1, 7), (highest, 1, 3), (middle, 1, 4)];
        assert_eq!(picked(&queued, 2), BTreeSet::from([highest, middle]));
    }

    #[test]
    fn no_more_than_asked_for_all_when_fewer_wait_and_only_the_queued() {
        let queued = [(item(1), 0, 0), (item(2), 0, 1)];
        assert_eq!(picked(&queued, 1).len(), 1);
        assert_eq!(picked(&queued, 5), BTreeSet::from([item(1), item(2)]));
        let pins = HashMap::from([(item(1), Pin::Kept), (item(2), failed_once(Instant::now()))]);
        assert!(next_to_fetch(&pins, 5, |_| 0).is_empty());
    }

    #[test]
    fn an_item_wanted_while_waiting_keeps_its_place() {
        let waiting = queued_at(2);
        assert_eq!(wanted(Some(waiting), Turn(9)), waiting);
    }

    #[test]
    fn an_item_new_kept_or_failed_joins_the_queue_at_the_turn_given() {
        for pin in [None, Some(Pin::Kept), Some(Pin::Releasing)] {
            assert_eq!(wanted(pin, Turn(4)), queued_at(4));
        }
        let Pin::Failed { failures, .. } = failed_once(Instant::now()) else {
            unreachable!("built failed")
        };
        assert_eq!(
            wanted(Some(failed_once(Instant::now())), Turn(4)),
            Pin::Queued {
                turn: Turn(4),
                failures
            },
            "and a failed one keeps its count"
        );
    }

    /// A fetch that fails is asked again at once if the item or availability
    /// changed meanwhile; otherwise it waits for its retry, a failure more.
    #[tokio::test]
    async fn a_failed_fetch_waits_for_its_retry_unless_something_changed() {
        let now = Instant::now();
        let task = tokio::spawn(async {}).id();
        let fetching = |wanted_again, availability_changed| Pin::Fetching {
            task,
            wanted_again,
            availability_changed,
            failures: Failures::default(),
        };
        let Pin::Failed { failures, .. } = failed_once(now) else {
            unreachable!("built failed")
        };
        let queued = Pin::Queued {
            turn: Turn(3),
            failures,
        };

        assert_eq!(
            after_a_failure(fetching(false, false), Turn(3), now),
            failed_once(now)
        );
        assert_eq!(after_a_failure(fetching(true, false), Turn(3), now), queued);
        assert_eq!(after_a_failure(fetching(false, true), Turn(3), now), queued);
        assert_eq!(after_a_failure(Pin::Kept, Turn(3), now), Pin::Kept);
    }

    /// A panicked fetch is told by its task, which names its item.
    #[tokio::test]
    async fn a_fetch_is_found_by_its_task() {
        let (task, other) = (tokio::spawn(async {}).id(), tokio::spawn(async {}).id());
        let fetching = |task| Pin::Fetching {
            task,
            wanted_again: false,
            availability_changed: false,
            failures: Failures::default(),
        };
        let pins = HashMap::from([
            (item(1), fetching(other)),
            (item(2), fetching(task)),
            (item(3), Pin::Kept),
        ]);

        assert_eq!(fetched_by(&pins, task), Some(item(2)));
        assert_eq!(fetched_by(&pins, tokio::spawn(async {}).id()), None);
    }

    #[test]
    fn each_turn_is_later_than_the_last() {
        let mut next = Turn::default();
        let first = next.take();
        assert!(next.take() > first);
    }
}
