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
//! **Content arriving is handled by remembering what was left out.** An entry
//! and its bytes arrive separately, so an item can project with a field
//! missing; `ContentReady` then says only *that some* content landed, not whose.
//! Rather than index which items are waiting on which hashes — state to rebuild
//! after every restart and keep true through every overwrite — this keeps the
//! set of items it last projected incomplete. It is derived rather than
//! maintained, it is empty in the steady state, and re-reading an item that
//! turned out not to need it costs one read and writes the same rows.
//!
//! **That set is also what covers content this crate is never told about, and
//! the mechanism is worth stating because it is not obvious.**
//! `LiveEvent::ContentReady` is emitted from the live actor's `on_download_ready`
//! (`iroh-docs-0.101.0/src/engine/live.rs:645`) — that is, only for downloads
//! *iroh-docs itself* started. Bytes that reach the store by any other route
//! emit nothing, and the catalogue's own repair sweep (P2-18) is exactly such a
//! route: it drives the blobs `Downloader` directly, for content the docs
//! engine already gave up on. Without a second nudge, an item repaired by the
//! sweep would stay half-projected until something else happened to touch it.
//!
//! So the sweep gives that nudge itself: every fetch it completes sets
//! `content_arrived`, the same flag `ContentReady` sets, and an item it
//! repaired is re-read at once (phase 4's 4b-6). Until then a sync round did
//! it by accident — each one ends with `PendingContentReady`
//! (`live.rs:613-620`), and the catalogue used to re-offer its peers every
//! thirty seconds whether or not anything had changed. That timer is a
//! ten-minute backstop now, so a quiet group runs no rounds to lean on.

//! **It tells watchers what it wrote, and only when it is news** (phase 3's
//! D1). The projection is the one place that knows both that an item changed
//! and that the change is now readable, so it is the producer of catalogue
//! events — nothing else subscribes to the document for them, since a second
//! subscriber that awaited anything would stall this node's live actor
//! (`iroh-docs`' `Subscribers::send` waits on every subscriber). Two rules keep
//! the events honest. **They go out after the batch is committed**, index
//! included, so a page that reacts by searching finds what it was told about.
//! And **a replay publishes nothing**: it runs on every start and on every
//! `admin.reindex`, and a read model being rebuilt from a document it already
//! held is not news — publishing it would put every watcher into `resync` at
//! startup.
//!
//! **What an expelled member said stops counting here** (D9): an item's
//! ratings and reviews are projected only from whoever is a member now. So
//! when the *set* of members changes, everything is replayed — rare, and the
//! one operation this task already has for "make every row true again". A
//! membership change that leaves the set alone (a pledge, a proposal, an
//! approval) replays nothing.
//!
//! **It says what it could not project** (6g-3): the items whose last read,
//! index or write failed are kept, a replay answers `admin.reindex` with its
//! own, and status reads how many there are and whether this task stopped.

use std::collections::BTreeSet;

use distlib_consensus::MembershipState;
use distlib_core::{Event, ItemId, MemberId, WishId};
use distlib_sync::{Batch, Catalogue};
use tokio::{
    sync::{broadcast, mpsc, oneshot, watch},
    task::JoinHandle,
};
use tracing::Instrument as _;

use crate::{
    error::{Result, StoreError},
    index::SearchIndex,
    store::{Store, StoredBookmark, StoredItem, StoredMember, StoredWish, Upserted},
};

/// How many reindex requests can be queued while one is running.
///
/// One: a reindex already in flight makes every request behind it redundant,
/// since it will re-read whatever a queued request would have asked for too.
const REINDEX_QUEUE: usize = 1;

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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
        // Names the node on every line the projection logs, as the catalogue's
        // span does: a test runs several nodes in one process.
        let span =
            tracing::debug_span!(parent: None, "projection", me = %catalogue.me().fmt_short());
        let task = tokio::spawn(
            run(
                Sources {
                    catalogue,
                    store,
                    index,
                    membership,
                    events,
                },
                reindex_rx,
                replays_tx,
                not_projected_tx,
            )
            .instrument(span),
        );
        Self {
            task,
            handle: ProjectionHandle::new(reindex_tx, not_projected),
            replays,
        }
    }

    /// Changes when a replay finishes. A replay rewrites items without
    /// publishing events, so whoever follows the items reads them all again.
    pub fn replays(&self) -> watch::Receiver<()> {
        self.replays.clone()
    }

    /// Stops the task. Dropping this does the same.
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
    mut reindex_rx: mpsc::Receiver<ReindexRequest>,
    replays: watch::Sender<()>,
    not_projected: watch::Sender<BTreeSet<ItemId>>,
) {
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

    // Cold start: the whole document, every time. What this costs is one read
    // and one upsert per item, and what it buys is that these tables are a
    // function of the document rather than of everything this node has ever
    // seen — which is the difference between a node that restarted and one that
    // did not holding the same rows. The members first, since the replay
    // projects only what they said.
    let members = project_members(&store, &mut membership).await;
    let mut writer = ReadModelWriter {
        catalogue,
        store,
        index,
        members,
        replays,
        not_projected,
        items_waiting_for_content: BTreeSet::new(),
        items_with_bookmarks_waiting_for_content: BTreeSet::new(),
        wishes_waiting_for_content: BTreeSet::new(),
    };
    if let Err(error) = writer.replay().await {
        tracing::error!(%error, "could not replay the catalogue into the read model; it waits for the next change");
    }

    loop {
        tokio::select! {
            batch = changes.take() => {
                let Some(Batch {
                    mut items,
                    mut items_with_changed_bookmarks,
                    mut changed_wishes,
                    content_arrived,
                }) = batch else {
                    tracing::error!("the catalogue stopped reporting changes; the read model stays as it is");
                    return;
                };
                if content_arrived {
                    items.extend(writer.items_waiting_for_content.iter().copied());
                    items_with_changed_bookmarks
                        .extend(writer.items_with_bookmarks_waiting_for_content.iter().copied());
                    changed_wishes.extend(writer.wishes_waiting_for_content.iter().copied());
                }
                let mut written = writer.project_changed_items(items).await;
                written.extend(writer.project_bookmarks(items_with_changed_bookmarks).await);
                written.extend(writer.project_wishes(changed_wishes).await);
                for event in written {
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
                if current_members != writer.members {
                    writer.members = current_members;
                    tracing::info!("the group's members changed; replaying the read model");
                    if let Err(error) = writer.replay().await {
                        tracing::error!(%error, "could not replay the catalogue into the read model; it waits for the next change");
                    }
                }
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
    items_waiting_for_content: BTreeSet<ItemId>,
    /// Items whose bookmarks were last projected with one missing its content.
    items_with_bookmarks_waiting_for_content: BTreeSet<ItemId>,
    /// Wishes last projected with an entry or comment missing its content.
    wishes_waiting_for_content: BTreeSet<WishId>,
}

/// What projecting a set of items came to.
#[derive(Debug, Default)]
struct ProjectedItems {
    /// What it wrote, as the events a watcher would be told.
    written: Vec<Event>,
    /// The items whose read, index or write failed.
    failed: BTreeSet<ItemId>,
}

impl ReadModelWriter {
    /// Projects `items`, changed since they were last projected, and keeps
    /// which of them did not project.
    async fn project_changed_items(&mut self, items: BTreeSet<ItemId>) -> Vec<Event> {
        let ProjectedItems { written, failed } = self.project_items(&items).await;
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
    /// search index — held, with what current members said about it.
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
        let mut indexed = Vec::new();
        let mut projected = ProjectedItems::default();
        for &id in items {
            let mut read = match self.catalogue.read_item(id).await {
                Ok(Some(read)) => read,
                // No entry of the item's own: a rating or review that arrived
                // before its item. Skipped rather than written as an empty row;
                // the item's own entries mark it again when they land.
                Ok(None) => continue,
                Err(error) => {
                    tracing::error!(%id, %error, "could not read a catalogue item to project it");
                    projected.failed.insert(id);
                    continue;
                }
            };

            if read.waiting_for_content {
                self.items_waiting_for_content.insert(id);
            } else {
                self.items_waiting_for_content.remove(&id);
            }
            // Not an item until its file list is here (P5-66).
            let Some(creator) = read.creator else {
                tracing::debug!(%id, waiting_for_content = read.waiting_for_content, "no file list here yet; not projected");
                continue;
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
                indexed.push(id);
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

        // Skipped when nothing reached the index above: a commit is not free.
        if !indexed.is_empty()
            && let Err(error) = self.index.commit().await
        {
            tracing::error!(%error, "could not commit the search index");
            projected.failed.extend(indexed);
        }
        projected
    }

    /// Re-reads each item's bookmarks and writes them over what the table
    /// held, current members' only. Failures are logged per item, as in
    /// [`Self::project_items`], and what it wrote is returned as events.
    async fn project_bookmarks(&mut self, items: BTreeSet<ItemId>) -> Vec<Event> {
        let mut written = Vec::new();
        for item in items {
            let read = match self.catalogue.read_bookmarks(item).await {
                Ok(read) => read,
                Err(error) => {
                    tracing::warn!(%item, %error, "could not read an item's bookmarks to project them");
                    continue;
                }
            };

            if read.waiting_for_content {
                self.items_with_bookmarks_waiting_for_content.insert(item);
            } else {
                self.items_with_bookmarks_waiting_for_content.remove(&item);
            }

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
            let mut read = match self.catalogue.read_wish(wish).await {
                Ok(read) => read,
                Err(error) => {
                    tracing::warn!(%wish, %error, "could not read a wish to project it");
                    continue;
                }
            };

            if read.waiting_for_content {
                self.wishes_waiting_for_content.insert(wish);
            } else {
                self.wishes_waiting_for_content.remove(&wish);
            }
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
