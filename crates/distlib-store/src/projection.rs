//! The task that keeps the read model in step with the catalogue.
//!
//! **The unit of work is one item, and the work is to re-read it.** A change
//! never says what a field became — it says which item to look at — and the
//! projection then asks the document for that whole item and overwrites its
//! rows. Nothing accumulates, so replaying the same change twice writes the
//! same rows twice, and replaying two changes in either order ends in the same
//! place. §10's idempotence is a property of the shape rather than of the care
//! taken.
//!
//! **The order at start-up is not arbitrary.** This subscribes *before* it
//! replays, because anything that arrives between a replay and a subscription
//! is otherwise lost until something else happens to touch the same item — the
//! kind of gap that shows up months later as an item that is simply missing on
//! one node. Subscribing first costs nothing: what lands in the gap merges into
//! the set the first drain takes.
//!
//! **Content arriving is handled by remembering what was left out, and for
//! want of what.** An entry and its bytes arrive separately, so an item can
//! project with a field missing. The read says which content it lacked, and
//! [`WaitingForContent`] keeps each item by that content; a landed hash
//! re-reads only the items waiting on it (6g-8g2). Re-reading every waiting
//! item at each arrival was cheap while the set was small, but a newcomer
//! waits on the whole catalogue, and at 100k items that kept iroh-docs' one
//! actor busy for minutes with nothing projected.
//!
//! **Content reaches this crate by two routes, and both name the hash.**
//! iroh-docs' own downloads end in `LiveEvent::ContentReady { hash }`. The
//! catalogue's repair sweep (P2-18) drives the blobs `Downloader` directly,
//! for content the docs engine gave up on, so no `ContentReady` follows; it
//! names each hash it fetched itself (phase 4's 4b-6). `PendingContentReady`
//! names nothing, and each download it closes was its own `ContentReady`.

//! **It tells watchers what it wrote, and only when it is news** (phase 3's
//! D1). The projection is the one place that knows both that an item changed
//! and that the change is now readable, so it is the producer of catalogue
//! events — nothing else subscribes to the document for them, since a second
//! subscriber that awaited anything would stall this node's live actor
//! (`iroh-docs`' `Subscribers::send` waits on every subscriber). Two rules keep
//! the events honest. **They go out after the batch is committed**, index
//! included, so a page that reacts by searching finds what it was told about.
//! And **a replay publishes nothing**: it runs at a start and on every
//! `admin.reindex`, and a read model being rebuilt from a document it already
//! held is not news — publishing it would put every watcher into `resync` at
//! startup. Nor does what a start projects instead of a replay.
//!
//! **A clean stop keeps what a start would replay to rebuild** (6g-8b2):
//! what was not projected yet, the items held and those waiting for content.
//! The catalogue's changes end only once its document has closed, so what is
//! kept is everything the document had. A start of the same build, with the
//! same members and its search index kept, goes on from there; any other
//! start, a crash's included, replays.
//!
//! **What an expelled member said stops counting here** (D9): an item's
//! ratings and reviews are projected only from whoever is a member now. So
//! when the *set* of members changes, everything is replayed — the one
//! operation this task already has for "make every row true again". Unless
//! the change only adds members who have written nothing yet, which changes
//! no row (6g-8k): at 100k items a replay took every node three minutes, and
//! a join is the common change. A membership change that leaves the set alone
//! (a pledge, a proposal, an approval) replays nothing.
//!
//! **It says what it could not project** (6g-3): the items whose last read,
//! index or write failed are kept, a replay answers `admin.reindex` with its
//! own, and status reads how many there are and whether this task stopped.

use std::{collections::BTreeSet, time::Duration};

use distlib_consensus::MembershipState;
use distlib_core::{Event, ItemId, MemberId, WishId};
use distlib_sync::{Batch, Catalogue, Changes, ReadItem};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{broadcast, mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
};
use tracing::Instrument as _;

use crate::{
    error::{Result, StoreError},
    index::SearchIndex,
    store::{CleanStop, Store, StoredBookmark, StoredItem, StoredMember, StoredWish, Upserted},
    waiting::WaitingForContent,
};

/// Says so when a start cannot tell whether the blob store keeps what a
/// clean stop held, which is taken as no.
fn cannot_tell_what_is_kept(error: &dyn std::error::Error) -> bool {
    tracing::warn!(%error, "could not tell whether the blob store keeps what was held; replaying");
    false
}

/// The build a clean stop was kept by: a start of another one replays.
const BUILD: &str = env!("CARGO_PKG_VERSION");

/// How many reindex requests can be queued while one is running.
///
/// One: a reindex already in flight makes every request behind it redundant,
/// since it will re-read whatever a queued request would have asked for too.
const REINDEX_QUEUE: usize = 1;

/// How many items the projection reads at once (6g-8e).
///
/// A read of iroh-docs commits its open write transaction first, an fsync,
/// so one item at a time during an import read 23 items a second against
/// 160 added. Reads that reach its store back to back commit once.
const ITEMS_READ_AT_ONCE: usize = 16;

/// An item as the catalogue read it, if it has an entry of its own.
type ItemRead = distlib_sync::Result<Option<ReadItem>>;

/// What a reindex answers: the items that did not project.
pub type Reindexed = Result<BTreeSet<ItemId>>;

/// How a reindex is asked for: answered once the replay has finished.
pub type ReindexRequest = oneshot::Sender<Reindexed>;

/// A cheap-to-clone way to ask the projection task to reindex, and to see
/// how far behind the document it is, without holding the task itself.
///
/// Split out from [`Projection`] because [`Projection`] aborts its task when
/// dropped — the local API server needs to *ask* for a reindex, not to own
/// the projection's lifetime, and those cannot be the same handle.
#[derive(Debug, Clone)]
pub struct ProjectionHandle {
    reindex: mpsc::Sender<ReindexRequest>,
    not_projected: watch::Receiver<BTreeSet<ItemId>>,
}

/// How far the read model is behind the document, for status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadModelStatus {
    /// The projection task has stopped: nothing new reaches the read model.
    pub stopped: bool,
    /// Items whose last projection failed.
    pub items_not_projected: usize,
}

impl ProjectionHandle {
    /// Wraps raw channels as a handle.
    ///
    /// [`Projection::start`] is how production gets one; this is for a test
    /// double that wants to answer `admin.reindex` without a real catalogue
    /// and store behind it.
    pub fn new(
        reindex: mpsc::Sender<ReindexRequest>,
        not_projected: watch::Receiver<BTreeSet<ItemId>>,
    ) -> Self {
        Self {
            reindex,
            not_projected,
        }
    }

    /// `admin.reindex`: re-reads the whole document into the read model, the
    /// same operation a cold start runs. Returns once it has finished, with
    /// the items that did not project.
    ///
    /// Per P2-19, a start and a reindex are one operation — this asks the
    /// running task to run [`ReadModelWriter::replay`] again rather than
    /// rebuilding anything itself, so there is exactly one implementation of
    /// "rebuild" to keep true.
    pub async fn reindex(&self) -> Reindexed {
        let (done_tx, done_rx) = oneshot::channel();
        self.reindex
            .send(done_tx)
            .await
            .map_err(|_| StoreError::ProjectionGone)?;
        done_rx.await.map_err(|_| StoreError::ProjectionGone)?
    }

    /// Whether the task stopped, and how many items did not project.
    pub fn status(&self) -> ReadModelStatus {
        ReadModelStatus {
            stopped: self.not_projected.has_changed().is_err(),
            items_not_projected: self.not_projected.borrow().len(),
        }
    }
}

/// The projection task, stopped when this is dropped.
#[derive(Debug)]
pub struct Projection {
    task: JoinHandle<()>,
    handle: ProjectionHandle,
    replays: watch::Receiver<()>,
    /// Set by [`Self::stop`].
    stopping: watch::Sender<bool>,
    /// Closed when the task ends.
    finished: watch::Receiver<()>,
}

impl Drop for Projection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Projection {
    /// Starts projecting `catalogue` into `store` and `index`, and telling
    /// `events` what changed.
    ///
    /// Returns as soon as the task is spawned, which is before the catalogue
    /// exists: a node that has just joined has not fetched the log yet, so the
    /// task waits for the document the same way everything else does.
    pub fn start(
        catalogue: Catalogue,
        store: Store,
        index: SearchIndex,
        membership: watch::Receiver<MembershipState>,
        events: broadcast::Sender<Event>,
    ) -> Self {
        let (reindex_tx, reindex_rx) = mpsc::channel(REINDEX_QUEUE);
        let (replays_tx, replays) = watch::channel(());
        let (not_projected_tx, not_projected) = watch::channel(BTreeSet::new());
        let (stopping, stop_asked) = watch::channel(false);
        let (finished_tx, finished) = watch::channel(());
        // Names the node on every line the projection logs, as the catalogue's
        // span does: a test runs several nodes in one process.
        let span =
            tracing::debug_span!(parent: None, "projection", me = %catalogue.me().fmt_short());
        let task = tokio::spawn(
            async move {
                let _finished = finished_tx;
                run(
                    Sources {
                        catalogue,
                        store,
                        index,
                        membership,
                        events,
                    },
                    Asked {
                        reindex: reindex_rx,
                        stop: stop_asked,
                    },
                    replays_tx,
                    not_projected_tx,
                )
                .await;
            }
            .instrument(span),
        );
        Self {
            task,
            handle: ProjectionHandle::new(reindex_tx, not_projected),
            replays,
            stopping,
            finished,
        }
    }

    /// Changes when a replay finishes. A replay rewrites items without
    /// publishing events, so whoever follows the items reads them all again.
    pub fn replays(&self) -> watch::Receiver<()> {
        self.replays.clone()
    }

    /// Stops projecting, for a clean stop (6g-8b2): what is not projected
    /// yet is kept for the next start, with what the start would otherwise
    /// replay to rebuild, once the catalogue's changes end — when its
    /// document closes. [`Self::stopped`] waits for that.
    pub fn stop(&self) {
        self.stopping.send_replace(true);
    }

    /// Waits up to `within` for the task to end after [`Self::stop`], then
    /// stops it where it is: the next start replays.
    pub async fn stopped(&self, within: Duration) {
        let mut finished = self.finished.clone();
        if tokio::time::timeout(within, finished.changed())
            .await
            .is_err()
        {
            tracing::warn!("the read model did not stop in time; the next start replays it");
            self.task.abort();
        }
    }

    /// Stops the task where it is, as a crash would: the next start replays.
    /// Dropping this does the same.
    ///
    /// **This alone does not free `index` for reuse.** `abort` drops the
    /// task's future from the outside, at whatever await point it happens to
    /// be paused on — a node that never joined a group is parked forever in
    /// `catalogue.ready()`, for instance, and only `abort` reaches that — so
    /// it cannot run a cleanup step of its own choosing, and a caller cannot
    /// wait for one that will never come. A restart within one process, which
    /// needs tantivy's index lock actually released before it reopens the
    /// same directory, calls [`SearchIndex::close`] for that — a shared
    /// handle's own close is not this task's responsibility.
    pub fn shutdown(&self) {
        self.task.abort();
    }

    /// See [`ProjectionHandle::reindex`].
    pub async fn reindex(&self) -> Reindexed {
        self.handle.reindex().await
    }

    /// A handle the local API can hold to ask for a reindex and read the
    /// task's status, independent of this task's own lifetime.
    pub fn handle(&self) -> ProjectionHandle {
        self.handle.clone()
    }
}

/// What the projection is asked to do besides follow the catalogue.
struct Asked {
    reindex: mpsc::Receiver<ReindexRequest>,
    stop: watch::Receiver<bool>,
}

/// What the projection reads from and writes to.
struct Sources {
    catalogue: Catalogue,
    store: Store,
    index: SearchIndex,
    membership: watch::Receiver<MembershipState>,
    events: broadcast::Sender<Event>,
}

async fn run(
    Sources {
        catalogue,
        store,
        index,
        mut membership,
        events,
    }: Sources,
    Asked {
        reindex: mut reindex_rx,
        stop: mut stop_asked,
    }: Asked,
    replays: watch::Sender<()>,
    not_projected: watch::Sender<BTreeSet<ItemId>>,
) {
    // First, whatever follows: a start that ends in no clean stop of its own
    // must leave none behind, however early it ends.
    let last_stop = store.take_clean_stop().await.unwrap_or_else(|error| {
        tracing::warn!(%error, "could not read the last clean stop; replaying");
        None
    });

    // A node with no group yet — freshly started, not founded or joined —
    // waits here indefinitely, which `distlib run` warns about on its own. A
    // reindex asked for in that window is answered at once rather than left
    // to block on a loop this function has not reached: there is no document
    // yet, so an empty catalogue reindexes to nothing, and `Ok` is the honest
    // answer. Without this, `admin.reindex` against such a node is not an
    // error — it is a request that never returns.
    loop {
        tokio::select! {
            () = catalogue.ready() => break,
            Some(done) = reindex_rx.recv() => {
                let _ = done.send(Ok(BTreeSet::new()));
            }
            // Nothing projected, so nothing to keep.
            () = asked_to_stop(&mut stop_asked) => return,
        }
    }

    // Before the replay. See the module docs: the other order loses whatever
    // arrives while the replay is running.
    let mut changes = match catalogue.changes() {
        Ok(changes) => changes,
        Err(error) => {
            tracing::error!(%error, "the read model could not watch the catalogue");
            return;
        }
    };

    // Cold start: the whole document, unless the last stop was clean. What a
    // replay costs is one read and one upsert per item, and what it buys is
    // that these tables are a function of the document rather than of
    // everything this node has ever seen — which is the difference between a
    // node that restarted and one that did not holding the same rows. A clean
    // stop kept what was not projected yet, so starting from it ends in the
    // same rows (6g-8b2). The members first, since the replay projects only
    // what they said.
    let members = project_members(&store, &mut membership).await;
    let mut writer = ReadModelWriter {
        catalogue,
        store,
        index,
        members,
        replays,
        not_projected,
        items_waiting_for_content: WaitingForContent::default(),
        items_with_bookmarks_waiting_for_content: WaitingForContent::default(),
        wishes_waiting_for_content: WaitingForContent::default(),
        stopping: stop_asked.clone(),
        carried: Batch::default(),
    };
    match writer.can_go_on_from(last_stop).await {
        Some(clean_stop) => writer.go_on_from(clean_stop).await,
        None => {
            if let Err(error) = writer.replay().await {
                tracing::error!(%error, "could not replay the catalogue into the read model; it waits for the next change");
            }
        }
    }

    loop {
        tokio::select! {
            // First: once asked to stop, nothing else is projected.
            biased;
            () = asked_to_stop(&mut stop_asked) => {
                writer.keep_for_the_next_start(changes).await;
                return;
            }
            batch = changes.take() => {
                let Some(batch) = batch else {
                    tracing::error!("the catalogue stopped reporting changes; the read model stays as it is");
                    return;
                };
                for event in writer.project_batch(batch).await {
                    // Nobody watching is the ordinary case. Never awaited: a
                    // watcher that falls behind is skipped past, and this task
                    // does not wait for it.
                    let _ = events.send(event);
                }
            }
            changed = membership.changed() => {
                if changed.is_err() {
                    tracing::error!("the membership log is gone; stopping the read model's projection");
                    return;
                }
                let current_members = project_members(&writer.store, &mut membership).await;
                writer.members_changed(current_members).await;
            }
            Some(done) = reindex_rx.recv() => {
                tracing::info!("reindexing the read model on request");
                // Dropped if the caller stopped waiting — a reindex that ran
                // is not undone by nobody being left to tell.
                let _ = done.send(writer.replay().await);
            }
        }
    }
}

/// What the projection writes with, and what it remembers between batches.
struct ReadModelWriter {
    catalogue: Catalogue,
    store: Store,
    index: SearchIndex,
    /// Whose ratings, reviews and bookmarks are projected (D9).
    members: BTreeSet<MemberId>,
    /// Counts each finished [`Self::replay`].
    replays: watch::Sender<()>,
    /// Items whose last projection failed; closed when this task stops.
    not_projected: watch::Sender<BTreeSet<ItemId>>,
    /// Items last projected with an entry missing its content.
    items_waiting_for_content: WaitingForContent<ItemId>,
    /// Items whose bookmarks were last projected with one missing its content.
    items_with_bookmarks_waiting_for_content: WaitingForContent<ItemId>,
    /// Wishes last projected with an entry or comment missing its content.
    wishes_waiting_for_content: WaitingForContent<WishId>,
    /// Set once the task is asked to stop.
    stopping: watch::Receiver<bool>,
    /// What was left unprojected because the task was asked to stop.
    carried: Batch,
}

/// What projecting a set of items came to.
#[derive(Debug, Default)]
struct ProjectedItems {
    /// What it wrote, as the events a watcher would be told.
    written: Vec<Event>,
    /// The items whose read, index or write failed.
    failed: BTreeSet<ItemId>,
    /// The items written to the search index, searchable once it commits.
    indexed: Vec<ItemId>,
}

impl ReadModelWriter {
    /// Projects what `batch` says changed, and says what it wrote.
    async fn project_batch(
        &mut self,
        Batch {
            mut items,
            mut items_with_changed_bookmarks,
            mut changed_wishes,
            content_landed,
        }: Batch,
    ) -> Vec<Event> {
        items.extend(self.items_waiting_for_content.waiting_on(&content_landed));
        items_with_changed_bookmarks.extend(
            self.items_with_bookmarks_waiting_for_content
                .waiting_on(&content_landed),
        );
        changed_wishes.extend(self.wishes_waiting_for_content.waiting_on(&content_landed));
        let mut written = self.project_changed_items(items).await;
        written.extend(self.project_bookmarks(items_with_changed_bookmarks).await);
        written.extend(self.project_wishes(changed_wishes).await);
        written
    }

    /// Whether the task was asked to stop: what is left is carried to the
    /// next start rather than projected.
    fn stopping(&self) -> bool {
        *self.stopping.borrow()
    }

    /// The last clean stop's record, if this start can go on from it: the
    /// same build, members that change no row, a search index that was
    /// kept, and every file of each item it held still kept.
    async fn can_go_on_from(&self, last_stop: Option<CleanStop>) -> Option<CleanStop> {
        let clean_stop = last_stop?;
        let kept = clean_stop.build == BUILD
            && !self.index.opened_empty()
            && !self.rows_change_with_members(&clean_stop.members).await
            && self.still_holds(&clean_stop.held).await;
        if !kept {
            tracing::info!(
                "the build, the members, the search index or the blob store changed since the last clean stop; replaying"
            );
        }
        kept.then_some(clean_stop)
    }

    /// Whether the blob store still keeps every file of each of `held`, as
    /// the read model lists them. One that cannot say is taken not to.
    async fn still_holds(&self, held: &BTreeSet<ItemId>) -> bool {
        let files = match self.store.files_of(held.iter().copied().collect()).await {
            Ok(files) => files,
            Err(error) => return cannot_tell_what_is_kept(&error),
        };
        // An item held with no file listed cannot be checked.
        let listed: BTreeSet<ItemId> = files.iter().map(|(item, _)| *item).collect();
        if listed != *held {
            return false;
        }
        self.catalogue
            .holdings()
            .all_files_still_kept(&files)
            .await
            .unwrap_or_else(|error| cannot_tell_what_is_kept(&error))
    }

    /// Takes `current` as the members, and replays if that changes a row.
    async fn members_changed(&mut self, current: BTreeSet<MemberId>) {
        if current == self.members {
            return;
        }
        let previous = std::mem::replace(&mut self.members, current);
        if !self.rows_change_with_members(&previous).await {
            tracing::info!(
                "members joined who have written nothing yet; not replaying the read model"
            );
            return;
        }
        tracing::info!("the group's members changed; replaying the read model");
        if let Err(error) = self.replay().await {
            tracing::error!(%error, "could not replay the catalogue into the read model; it waits for the next change");
        }
    }

    /// Whether going from `previous` to the current members changes a row: a
    /// member left, or one joined who has already written something — a
    /// member admitted again, say, whose ratings count again. A member who
    /// has written nothing has nothing to project. A document that cannot
    /// say is taken to have it.
    async fn rows_change_with_members(&self, previous: &BTreeSet<MemberId>) -> bool {
        if !previous.is_subset(&self.members) {
            return true;
        }
        for joined in self.members.difference(previous) {
            match self.catalogue.has_written(*joined).await {
                Ok(false) => {}
                Ok(true) => return true,
                Err(error) => {
                    tracing::warn!(member = %joined, %error, "could not tell whether a member who joined has written anything; replaying");
                    return true;
                }
            }
        }
        false
    }

    /// Goes on from where the last clean stop left the read model, instead of
    /// a replay (6g-8b2): what was held and waiting as it was, and what it had
    /// not projected projected now. Nothing is published, as by a replay.
    async fn go_on_from(&mut self, clean_stop: CleanStop) {
        let CleanStop {
            held,
            items_waiting_for_content,
            items_with_bookmarks_waiting_for_content,
            wishes_waiting_for_content,
            items,
            items_with_changed_bookmarks,
            changed_wishes,
            content_landed,
            ..
        } = clean_stop;
        tracing::info!(
            held = held.len(),
            items = items.len(),
            "going on from the last clean stop; not replaying the catalogue"
        );
        self.catalogue.holdings().restore(held);
        self.items_waiting_for_content = items_waiting_for_content;
        self.items_with_bookmarks_waiting_for_content = items_with_bookmarks_waiting_for_content;
        self.wishes_waiting_for_content = wishes_waiting_for_content;
        self.project_batch(Batch {
            items,
            items_with_changed_bookmarks,
            changed_wishes,
            content_landed,
        })
        .await;
        self.replays.send_replace(());
    }

    /// Keeps, for the next start, what was not projected, the items whose
    /// projection failed among them, and what it would otherwise replay to
    /// rebuild. Takes every change until `changes` ends,
    /// which is after the last one the document had.
    async fn keep_for_the_next_start(mut self, mut changes: Changes) {
        while let Some(batch) = changes.take().await {
            self.carry(batch);
        }
        // Tried again, as a replay would.
        let not_projected = self.not_projected.borrow().clone();
        self.carried.items.extend(not_projected);
        let Batch {
            items,
            items_with_changed_bookmarks,
            changed_wishes,
            content_landed,
        } = self.carried;
        let clean_stop = CleanStop {
            build: BUILD.to_owned(),
            members: self.members,
            held: self.catalogue.holdings().held().into_iter().collect(),
            items_waiting_for_content: self.items_waiting_for_content,
            items_with_bookmarks_waiting_for_content: self.items_with_bookmarks_waiting_for_content,
            wishes_waiting_for_content: self.wishes_waiting_for_content,
            items,
            items_with_changed_bookmarks,
            changed_wishes,
            content_landed,
        };
        match self.store.save_clean_stop(&clean_stop).await {
            Ok(()) => tracing::info!(
                items = clean_stop.items.len(),
                "kept the read model for the next start"
            ),
            Err(error) => {
                tracing::warn!(%error, "could not keep the read model for the next start; it replays");
            }
        }
    }

    fn carry(&mut self, batch: Batch) {
        self.carried.items.extend(batch.items);
        self.carried
            .items_with_changed_bookmarks
            .extend(batch.items_with_changed_bookmarks);
        self.carried.changed_wishes.extend(batch.changed_wishes);
        self.carried.content_landed.extend(batch.content_landed);
    }

    /// Projects `items`, changed since they were last projected, and keeps
    /// which of them did not project.
    async fn project_changed_items(&mut self, items: BTreeSet<ItemId>) -> Vec<Event> {
        let ProjectedItems {
            written, failed, ..
        } = self.project_items(&items).await;
        self.not_projected.send_if_modified(|not_projected| {
            items.iter().fold(false, |changed, id| {
                let changed_now = if failed.contains(id) {
                    not_projected.insert(*id)
                } else {
                    not_projected.remove(id)
                };
                changed || changed_now
            })
        });
        written
    }

    /// Re-reads each item and writes it over whatever the tables — and the
    /// search index — held, with what current members said about it. Read
    /// [`ITEMS_READ_AT_ONCE`] at a time, written one at a time as each read
    /// finishes.
    ///
    /// Failures are logged and counted per item rather than returned: one
    /// item that cannot be read must not stop the rest of a replay, and the
    /// next change to it — or the next start — reads it again. The index is
    /// committed once at the end, not once per item: a tantivy commit is a
    /// segment flush and an fsync, and a commit lost to a crash costs
    /// nothing — the next start replays again (P2-19). A failed commit fails
    /// every item it would have made searchable.
    ///
    /// Returns rather than publishes what it wrote, so that the caller
    /// decides whether this batch is news (see the module docs), and so that
    /// nothing is told before the commit at the end.
    async fn project_items(&mut self, items: &BTreeSet<ItemId>) -> ProjectedItems {
        let mut projected = ProjectedItems::default();
        let mut unread = items.iter().copied();
        let mut reads = JoinSet::new();
        for id in unread.by_ref().take(ITEMS_READ_AT_ONCE) {
            self.start_reading(&mut reads, id);
        }
        while let Some(joined) = reads.join_next().await {
            let (id, read) =
                joined.unwrap_or_else(|failed| std::panic::resume_unwind(failed.into_panic()));
            if self.stopping() {
                self.carried.items.insert(id);
                continue;
            }
            if let Some(next) = unread.next() {
                self.start_reading(&mut reads, next);
            }
            self.project_read(id, read, &mut projected).await;
        }

        // What a stop left unread.
        self.carried.items.extend(unread);

        // Skipped when nothing reached the index above: a commit is not free.
        if !projected.indexed.is_empty()
            && let Err(error) = self.index.commit().await
        {
            tracing::error!(%error, "could not commit the search index");
            projected
                .failed
                .extend(std::mem::take(&mut projected.indexed));
        }
        projected
    }

    /// Writes what the catalogue read of `id` into the search index and the
    /// tables, and counts it in `projected`.
    async fn project_read(&mut self, id: ItemId, read: ItemRead, projected: &mut ProjectedItems) {
        let mut read = match read {
            Ok(Some(read)) => read,
            // No entry of the item's own: a rating or review that arrived
            // before its item. Skipped rather than written as an empty row;
            // the item's own entries mark it again when they land.
            Ok(None) => return,
            Err(error) => {
                tracing::error!(%id, %error, "could not read a catalogue item to project it");
                projected.failed.insert(id);
                return;
            }
        };

        let content_missing = std::mem::take(&mut read.content_missing);
        let waiting_for = content_missing.len();
        self.items_waiting_for_content.wait(id, content_missing);
        // Not an item until its file list is here (P5-66).
        let Some(creator) = read.creator else {
            tracing::debug!(%id, waiting_for, "no file list here yet; not projected");
            return;
        };

        // Before the write below, so a row in the read model is never
        // newer than the holdings behind it.
        if let Err(error) = self.catalogue.holdings().recheck(&read.item).await {
            tracing::warn!(%id, %error, "could not work out whether this node holds an item");
        }

        if let Err(error) = self.index.index_item(read.item.clone()).await {
            tracing::error!(%id, %error, "could not write a catalogue item to the search index");
            projected.failed.insert(id);
        } else {
            projected.indexed.push(id);
        }

        read.ratings
            .retain(|member, _| self.members.contains(member));
        read.reviews
            .retain(|member, _| self.members.contains(member));
        match self
            .store
            .upsert_item(StoredItem {
                item: read.item,
                ratings: read.ratings,
                reviews: read.reviews,
                creator,
                last_modified: read.last_modified,
            })
            .await
        {
            Ok(upserted) => {
                tracing::debug!(%id, ?upserted, "projected");
                projected.written.push(match upserted {
                    Upserted::Created => Event::ItemAdded { item_id: id },
                    Upserted::Updated => Event::ItemChanged { item_id: id },
                });
            }
            Err(error) => {
                tracing::error!(%id, %error, "could not write a catalogue item to the read model");
                projected.failed.insert(id);
            }
        }
    }

    /// Reads `id` from the catalogue alongside the other reads in `reads`.
    fn start_reading(&self, reads: &mut JoinSet<(ItemId, ItemRead)>, id: ItemId) {
        let catalogue = self.catalogue.clone();
        reads.spawn(async move { (id, catalogue.read_item(id).await) });
    }

    /// Re-reads each item's bookmarks and writes them over what the table
    /// held, current members' only. Failures are logged per item, as in
    /// [`Self::project_items`], and what it wrote is returned as events.
    async fn project_bookmarks(&mut self, items: BTreeSet<ItemId>) -> Vec<Event> {
        let mut written = Vec::new();
        for item in items {
            if self.stopping() {
                self.carried.items_with_changed_bookmarks.insert(item);
                continue;
            }
            let read = match self.catalogue.read_bookmarks(item).await {
                Ok(read) => read,
                Err(error) => {
                    tracing::warn!(%item, %error, "could not read an item's bookmarks to project them");
                    continue;
                }
            };

            self.items_with_bookmarks_waiting_for_content
                .wait(item, read.content_missing);

            let bookmarks = read
                .bookmarks
                .into_iter()
                .filter(|bookmark| self.members.contains(&bookmark.member))
                .map(|bookmark| StoredBookmark {
                    member: bookmark.member,
                    id: bookmark.id,
                    bookmark: bookmark.bookmark,
                    last_modified: bookmark.last_modified,
                })
                .collect();
            match self.store.replace_bookmarks(item, bookmarks).await {
                Ok(()) => written.push(Event::BookmarkChanged { item_id: item }),
                Err(error) => {
                    tracing::warn!(%item, %error, "could not write an item's bookmarks to the read model");
                }
            }
        }
        written
    }

    /// Re-reads each wish and writes its entries and comments over what the
    /// tables held, current members' only; a wish with no entry is empty.
    /// Failures are logged per wish, as in [`Self::project_items`], and what
    /// it wrote is returned as events.
    async fn project_wishes(&mut self, wishes: BTreeSet<WishId>) -> Vec<Event> {
        let mut written = Vec::new();
        for wish in wishes {
            if self.stopping() {
                self.carried.changed_wishes.insert(wish);
                continue;
            }
            let mut read = match self.catalogue.read_wish(wish).await {
                Ok(read) => read,
                Err(error) => {
                    tracing::warn!(%wish, %error, "could not read a wish to project it");
                    continue;
                }
            };

            self.wishes_waiting_for_content
                .wait(wish, std::mem::take(&mut read.content_missing));
            read.entries
                .retain(|member, _| self.members.contains(member));
            read.comments
                .retain(|member, _| self.members.contains(member));
            // Comments alone are not a wish: they wait for a current
            // member's entry, which marks the wish again when it lands.
            if read.entries.is_empty() {
                read.comments.clear();
            }
            let stored = StoredWish {
                entries: read.entries,
                comments: read.comments,
            };
            match self.store.replace_wish(wish, stored).await {
                Ok(()) => written.push(Event::WishChanged { wish_id: wish }),
                Err(error) => {
                    tracing::warn!(%wish, %error, "could not write a wish to the read model");
                }
            }
        }
        written
    }

    /// Re-reads everything in the document into the read model: every item,
    /// every item's bookmarks and every wish.
    ///
    /// What a start does, and what [`Projection::reindex`] drives — one
    /// function, because they are the same operation. What it writes is not
    /// published: a replay is not news (see the module docs). Answers with
    /// the items that did not project, which are then all that is kept as
    /// not projected.
    async fn replay(&mut self) -> Reindexed {
        let (items, bookmarked_items, wishes) = tokio::try_join!(
            self.catalogue.item_ids(),
            self.catalogue.bookmarked_item_ids(),
            self.catalogue.wish_ids()
        )
        .map_err(StoreError::Replay)?;
        tracing::info!(
            items = items.len(),
            bookmarked_items = bookmarked_items.len(),
            wishes = wishes.len(),
            "replaying the catalogue into the read model"
        );
        let ProjectedItems { failed, .. } = self.project_items(&items).await;
        self.project_bookmarks(bookmarked_items).await;
        self.project_wishes(wishes).await;
        self.not_projected.send_replace(failed.clone());
        self.replays.send_replace(());
        Ok(failed)
    }
}

/// Returns once `stop` is set, or once nobody can set it.
async fn asked_to_stop(stop: &mut watch::Receiver<bool>) {
    // The guard is dropped here: held over an await, it would make the task
    // not `Send`.
    let _ = stop.wait_for(|stop| *stop).await;
}

/// Writes the group's membership as the log currently has it, and says who
/// the members are.
///
/// One look at the log for both, so the table and what the projection
/// filters by cannot be two different moments of it.
async fn project_members(
    store: &Store,
    membership: &mut watch::Receiver<MembershipState>,
) -> BTreeSet<MemberId> {
    // Collected before the await: the borrow guard is not `Send`, and holding
    // it across one would also hold the watch against whoever writes it next.
    let members = {
        let seen = membership.borrow_and_update();
        seen.members()
            .map(|record| StoredMember {
                member: record.member_id,
                display_name: record.display_name.clone(),
                pledge_bytes: record.pledge_bytes,
                is_core: seen.is_core(&record.member_id),
            })
            .collect::<Vec<_>>()
    };
    let ids = members.iter().map(|member| member.member).collect();
    if let Err(error) = store.set_members(members).await {
        tracing::warn!(%error, "could not write the group's members to the read model");
    }
    ids
}
