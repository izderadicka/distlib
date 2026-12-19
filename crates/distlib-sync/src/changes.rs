//! What the read model is told to re-read.
//!
//! The projection stream §5.4 asks for, deferred out of 2a-2 to here on the
//! grounds that only its consumer could decide its shape. The consumer exists
//! now (`distlib-store`), and it decided two things.
//!
//! **It is a set of item ids, not a stream of entries.** An entry says a field
//! changed; the read model's unit of work is a whole item, because it projects
//! by re-reading one — which is what makes a replay idempotent by construction
//! rather than by argument. Ten writes to one item are therefore one re-read,
//! and the coalescing has to happen here, before a slow reader can see them.
//!
//! **It must never carry the entry's value.** The value is a blob that may not
//! have arrived, so a stream carrying values either blocks or lies. This
//! carries neither: it says *which* item to look at, and the reader asks the
//! document, which is the only thing that knows.
//!
//! **The pump below must stay trivial, and that is a hard constraint rather
//! than a preference.** `Doc::subscribe` is an `async_channel::bounded` written
//! with `sender.send(event).await` (`iroh-docs-0.101.0/src/engine.rs:212`,
//! `engine/live.rs:877`), so a subscriber that is slow does not drop events —
//! it **stalls iroh-docs' own live actor**, and with it the document's sync. So
//! the pump parses a key, touches a set or a `watch` or sends on an unbounded
//! channel, and goes back to the stream. Every
//! slow thing — reading entries, reading content, writing SQLite — happens on
//! the reader's side of this type.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::SystemTime,
};

use distlib_core::{CommunityKey, ContentHash, ItemId, Key, MemberId, WishId};
use futures_lite::stream::{Stream, StreamExt as _};
use iroh::EndpointId;
use iroh_blobs::Hash;
use iroh_docs::{
    ContentStatus,
    engine::{LiveEvent, SyncEvent},
};
use tokio::sync::{mpsc, watch};

/// Everything that has changed since the reader last looked.
///
/// Sets rather than a queue, because both questions the reader asks are
/// idempotent: "which items should I re-read" and "which content that was
/// missing is here now".
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Batch {
    /// Items with at least one entry written locally or arrived from a peer.
    pub items: BTreeSet<ItemId>,
    /// Items with at least one bookmark written or arrived.
    pub items_with_changed_bookmarks: BTreeSet<ItemId>,
    /// Wishes with at least one entry or comment written or arrived.
    pub changed_wishes: BTreeSet<WishId>,
    /// Content that landed for entries, by hash.
    ///
    /// **Not resolved to an item here.** The reader knows which items it
    /// projected with which content missing, because it is what left them
    /// out, so it re-reads only those waiting on these (6g-8g2).
    pub content_landed: BTreeSet<ContentHash>,
}

impl Batch {
    /// Whether there is nothing here to do.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
            && self.items_with_changed_bookmarks.is_empty()
            && self.changed_wishes.is_empty()
            && self.content_landed.is_empty()
    }
}

/// What the document's swarm looks like from here: who this node is directly
/// connected to for the catalogue, and how its last sync round with each peer
/// went (C14).
///
/// Kept by the pump from the events iroh-docs sends anyway, because iroh-docs
/// has no call that answers it: `Doc::get_sync_peers` is the peers it
/// *remembers*, not the ones it is connected to now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncState {
    /// The members this node is a gossip neighbour of for the catalogue —
    /// what live changes travel over, as opposed to sync rounds.
    pub neighbours: BTreeSet<MemberId>,
    /// The last sync round with each peer that has had one.
    pub last_sync: BTreeMap<MemberId, LastSync>,
}

/// How the last sync round with one peer ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LastSync {
    /// When it finished, by this node's clock.
    pub finished: SystemTime,
    /// Whether it succeeded.
    pub ok: bool,
}

/// The two halves of the one subscription to the document: the [`Pump`] that
/// reads it and the [`Feed`] that is read from.
///
/// Made when the catalogue starts and subscribed when the document opens —
/// **before** it starts syncing, so nothing it reports is missed. A
/// subscription made later, by whoever asks for [`Changes`] first, misses the
/// neighbours the document found while nobody was listening, and then shows
/// none while it has some (found in phase 4's 4.0).
pub(crate) fn feed() -> (Pump, Feed) {
    let pending = Arc::new(Mutex::new(Batch::default()));
    let (woke, woken) = watch::channel(0);
    let (sync, synced) = watch::channel(SyncState::default());
    let (probe_failures, probe_failures_changed) = watch::channel(());
    (
        Pump {
            news: News {
                pending: Arc::clone(&pending),
                woke,
                probe_failures,
            },
            sync,
            up_since: HashMap::new(),
            last_local_write: None,
        },
        Feed {
            pending,
            woken,
            synced,
            probe_failures_changed,
        },
    )
}

/// The reading end: what [`Changes`] and [`SyncState`] are read from.
#[derive(Debug)]
pub(crate) struct Feed {
    pending: Arc<Mutex<Batch>>,
    woken: watch::Receiver<u64>,
    synced: watch::Receiver<SyncState>,
    probe_failures_changed: watch::Receiver<()>,
}

impl Feed {
    /// The document's changes, from when it opened.
    ///
    /// **One reader**: every `Changes` drains the same batch, so two would
    /// each see some of the changes. The projection is the one.
    pub(crate) fn changes(&self) -> Changes {
        Changes {
            pending: Arc::clone(&self.pending),
            woken: self.woken.clone(),
        }
    }

    /// The swarm's state, kept current for as long as the document is open.
    pub(crate) fn sync_status(&self) -> watch::Receiver<SyncState> {
        self.synced.clone()
    }

    /// Changed whenever a probe failure may have: see [`News::probe_failures`].
    pub(crate) fn probe_failures_changed(&self) -> watch::Receiver<()> {
        self.probe_failures_changed.clone()
    }
}

/// A live view of what the document is changing, coalesced.
///
/// Take it *before* replaying the document, not after: anything landing
/// between a replay and the first [`Self::take`] is then in the set it
/// drains. Anything from before is there too, since the set has been kept
/// since the document opened — which costs one spare re-read of each, and a
/// re-read is idempotent.
#[derive(Debug)]
pub struct Changes {
    pending: Arc<Mutex<Batch>>,
    woken: watch::Receiver<u64>,
}

impl Changes {
    /// Waits until there is something to do, then takes all of it.
    ///
    /// `None` once the catalogue's task has ended — the pump and the content
    /// sweep both — which is shutdown.
    pub async fn take(&mut self) -> Option<Batch> {
        loop {
            // Marked seen *before* the set is looked at, so the two orderings
            // that matter both end well: news landing after this and before the
            // look is found in the set, and news landing after the look has
            // already moved the version past what was marked, so the wait below
            // returns at once instead of sleeping through it.
            self.woken.borrow_and_update();
            let taken = std::mem::take(
                &mut *self
                    .pending
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            if !taken.is_empty() {
                return Some(taken);
            }
            self.woken.changed().await.ok()?;
        }
    }
}

/// Where the read model's news is left, and what wakes it to read it.
///
/// The pump's, and cloned for the catalogue's content sweep (4b-6): bytes the
/// sweep fetches reach the store behind iroh-docs' back, so no `ContentReady`
/// ever says they landed. Every sync round used to say it anyway, with a
/// `PendingContentReady`, because the catalogue re-offered its peers every
/// thirty seconds. It is a ten-minute backstop now, and this does the second
/// job that timer was doing.
#[derive(Debug, Clone)]
pub(crate) struct News {
    pending: Arc<Mutex<Batch>>,
    woke: watch::Sender<u64>,
    /// Sent for each probe failure written, cleared or arrived, and for any
    /// content landing, which may be a failure's value. Not read model news:
    /// the failures are read from the catalogue.
    probe_failures: watch::Sender<()>,
}

impl News {
    /// `content` landed: the reader re-reads what it left out for want of it.
    pub(crate) fn content_landed(&self, content: ContentHash) {
        self.probe_failures.send_replace(());
        if self.mark_content_landed(content) {
            self.wake();
        }
    }

    /// Marks that `content` landed, answering whether that is news — once
    /// is enough until the reader has taken the batch.
    fn mark_content_landed(&self, content: ContentHash) -> bool {
        self.batch().content_landed.insert(content)
    }

    fn wake(&self) {
        self.woke.send_modify(|woke| *woke = woke.wrapping_add(1));
    }

    fn batch(&self) -> std::sync::MutexGuard<'_, Batch> {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// What the pump asks of the catalogue's other tasks.
#[derive(Debug)]
pub(crate) struct Asks {
    /// A neighbour to sync with once more (C31).
    pub(crate) sync_again: mpsc::UnboundedSender<EndpointId>,
    /// Content of an entry that arrived without it, for the repair task to
    /// look for (6f-3). Bounded: a hash that does not fit is dropped, and the
    /// repair task's full scan finds it.
    pub(crate) missing: mpsc::Sender<Hash>,
}

/// The writing end, run by the catalogue's task once the document is open.
#[derive(Debug)]
pub(crate) struct Pump {
    news: News,
    sync: watch::Sender<SyncState>,
    /// When each current neighbour was heard to come up, by this node's clock
    /// — see [`Pump::may_have_missed_a_write`].
    up_since: HashMap<EndpointId, SystemTime>,
    /// When this node's last write was heard, by its clock — see
    /// [`Pump::may_have_missed_a_write`].
    last_local_write: Option<SystemTime>,
}

impl Pump {
    /// A handle for news that does not come through the document's events.
    pub(crate) fn news(&self) -> News {
        self.news.clone()
    }

    /// Reads the document's events and records what they are about, until the
    /// stream ends.
    ///
    /// See the module docs for why there is nothing else in this loop: every
    /// arm is a lock or a `watch` update, and nothing awaits but the stream.
    ///
    /// A neighbour whose sync round may have missed something is sent on
    /// `asks.sync_again`, for the catalogue to sync with it once more, and
    /// content an entry arrived without on `asks.missing`.
    pub(crate) async fn run<S>(mut self, mut events: S, asks: &Asks)
    where
        S: Stream<Item = anyhow::Result<LiveEvent>> + Unpin,
    {
        while let Some(event) = events.next().await {
            let event = match event {
                Ok(event) => event,
                // One event failing to arrive is not the stream ending, and the
                // reader's own sweep is what covers the gap.
                Err(error) => {
                    tracing::warn!(%error, "a catalogue change could not be read");
                    continue;
                }
            };
            if self.note(event, asks) {
                self.news.wake();
            }
        }
    }

    /// Records one event, answering whether the read model has news.
    fn note(&mut self, event: LiveEvent, asks: &Asks) -> bool {
        match &event {
            LiveEvent::InsertLocal { .. } => self.last_local_write = Some(SystemTime::now()),
            LiveEvent::InsertRemote {
                entry,
                content_status,
                ..
            } if *content_status != ContentStatus::Complete && entry.content_len() > 0 => {
                let _ = asks.missing.try_send(entry.content_hash());
            }
            _ => {}
        }
        match event {
            LiveEvent::InsertLocal { entry } | LiveEvent::InsertRemote { entry, .. } => note(
                &mut self.news.batch(),
                &self.news.probe_failures,
                entry.key(),
            ),
            LiveEvent::ContentReady { hash } => {
                self.news.probe_failures.send_replace(());
                self.news
                    .mark_content_landed(ContentHash::from_bytes(*hash.as_bytes()))
            }
            // Says which sync's downloads are done, not what they were: each
            // of them was its own `ContentReady`.
            LiveEvent::PendingContentReady => {
                self.news.probe_failures.send_replace(());
                false
            }
            // Neighbours and sync rounds are the swarm's business, not the read
            // model's: what a sync *found* arrives as the inserts above.
            LiveEvent::NeighborUp(peer) => {
                tracing::debug!(%peer, "catalogue neighbour up");
                self.up_since.insert(peer, SystemTime::now());
                self.sync
                    .send_if_modified(|state| state.neighbours.insert(MemberId::from(peer)));
                false
            }
            LiveEvent::NeighborDown(peer) => {
                tracing::debug!(%peer, "catalogue neighbour down");
                self.up_since.remove(&peer);
                self.sync
                    .send_if_modified(|state| state.neighbours.remove(&MemberId::from(peer)));
                false
            }
            LiveEvent::SyncFinished(sync) => {
                tracing::debug!(
                    peer = %sync.peer,
                    origin = ?sync.origin,
                    error = sync.result.as_ref().err(),
                    "catalogue sync round finished",
                );
                if self.may_have_missed_a_write(&sync) {
                    // Unbounded so the pump never waits; at most one per round.
                    let _ = asks.sync_again.send(sync.peer);
                }
                self.sync.send_modify(|state| {
                    state.last_sync.insert(
                        MemberId::from(sync.peer),
                        LastSync {
                            finished: sync.finished,
                            ok: sync.result.is_ok(),
                        },
                    );
                });
                false
            }
        }
    }

    /// Whether a sync round with a neighbour began before it became one, with
    /// a write of this node's since, which neither the round nor the broadcast
    /// may have carried (C31).
    ///
    /// iroh-docs syncs with every new neighbour — but not while a round with
    /// that peer is already running: `start_connect` drops the request, and
    /// only a `SyncReport` queues another (`iroh-docs-0.101.0`
    /// `engine/state.rs:195-206`). A write made in that window is broadcast
    /// before the neighbour is there to hear it, and the running round compared
    /// the two sides before the write existed, so neither carries it: it waits
    /// for the next round with that peer, which may be the catalogue's
    /// ten-minute backstop.
    /// Found on macOS CI, with the write and the neighbour 0.1 ms apart. One
    /// round more, asked for once this one is over, is the round iroh-docs
    /// dropped.
    ///
    /// **Only for this node's own writes**: the neighbour's are its pump's
    /// to ask about, from its side of the same round. Without a write the
    /// round is not asked for, and it must not be: `start_sync` joins gossip
    /// with the peer too, which in a group past gossip's five neighbours makes
    /// room by dropping one, whose new neighbour comes up mid-round — a loop
    /// that kept an idle group of nine syncing ten rounds a second (C67).
    ///
    /// "Up" and the write are when the pump *heard* them, which is no earlier
    /// than they happened, so the comparison can cost one spare round and
    /// never a missed one. The round it asks for starts after that, so it
    /// never asks again for the same write.
    fn may_have_missed_a_write(&self, sync: &SyncEvent) -> bool {
        let began_before_neighbour = self
            .up_since
            .get(&sync.peer)
            .is_some_and(|up| sync.started < *up);
        let wrote_since = self
            .last_local_write
            .is_some_and(|wrote| sync.started < wrote);
        began_before_neighbour && wrote_since
    }
}

/// Records what an entry asks the read model to re-read, answering whether it
/// is news.
///
/// An item for one of its own keys, or a rating or review of it (D8). The
/// item a bookmark points into, for a bookmark: it is not part of that item.
/// The wish, for a wish entry or a comment on one. A probe failure is sent on
/// `probe_failures` instead. A key this build does not recognise is left
/// alone, for the reason [`Key::parse`] gives.
fn note(batch: &mut Batch, probe_failures: &watch::Sender<()>, key: &[u8]) -> bool {
    if let Some(parsed) = Key::parse(key) {
        return batch.items.insert(parsed.item());
    }
    match CommunityKey::parse(key) {
        Some(CommunityKey::Rating { item, .. } | CommunityKey::Review { item, .. }) => {
            batch.items.insert(item)
        }
        Some(CommunityKey::Bookmark { item, .. }) => {
            batch.items_with_changed_bookmarks.insert(item)
        }
        Some(CommunityKey::Wish { wish, .. } | CommunityKey::WishComment { wish, .. }) => {
            batch.changed_wishes.insert(wish)
        }
        Some(CommunityKey::ProbeFailure { .. }) => {
            probe_failures.send_replace(());
            false
        }
        None => false,
    }
}

/// The item ids a set of keys is about, for a reader replaying a document.
///
/// An item's own keys only: a rating with no item behind it is not an item.
/// Here rather than in the caller because it is the rule [`note`] applies to
/// those keys — a key this build does not recognise belongs to somebody else
/// — and one rule stated twice is one rule that drifts.
pub(crate) fn items_in<'a>(keys: impl Iterator<Item = &'a [u8]>) -> BTreeSet<ItemId> {
    keys.filter_map(Key::parse).map(|key| key.item()).collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

    use std::time::Duration;

    use distlib_core::BookmarkId;
    use iroh::SecretKey;
    use iroh_docs::{
        AuthorId, Entry, NamespaceId, Record, RecordIdentifier,
        engine::{Origin, SyncReason},
    };

    use super::*;

    fn round(peer: EndpointId, started: SystemTime) -> anyhow::Result<LiveEvent> {
        Ok(LiveEvent::SyncFinished(SyncEvent {
            peer,
            origin: Origin::Connect(SyncReason::DirectJoin),
            finished: SystemTime::now(),
            started,
            result: Err("only when it started matters here".to_owned()),
        }))
    }

    /// One write of this node's, as the document reports it.
    fn local_write() -> anyhow::Result<LiveEvent> {
        let id = RecordIdentifier::new(
            NamespaceId::from(&[1; 32]),
            AuthorId::from(&[2; 32]),
            b"rating/somebody",
        );
        Ok(LiveEvent::InsertLocal {
            entry: Entry::new_empty(id),
        })
    }

    /// What the pump asks of the catalogue, and the two ends asked on.
    fn asks() -> (
        Asks,
        mpsc::UnboundedReceiver<EndpointId>,
        mpsc::Receiver<Hash>,
    ) {
        let (sync_again, asked) = mpsc::unbounded_channel();
        let (missing, missed) = mpsc::channel(2);
        (
            Asks {
                sync_again,
                missing,
            },
            asked,
            missed,
        )
    }

    /// Who the pump asks to sync with again, after it has read `events`.
    async fn asked_after(events: Vec<anyhow::Result<LiveEvent>>) -> Vec<EndpointId> {
        let (pump, _feed) = feed();
        let (asks, mut asked, _missed) = asks();
        pump.run(futures_lite::stream::iter(events), &asks).await;
        drop(asks);
        let mut peers = Vec::new();
        while let Some(peer) = asked.recv().await {
            peers.push(peer);
        }
        peers
    }

    /// A member's rating or review is news of the item it is about, a
    /// bookmark news of that item's bookmarks, and a wish entry or comment
    /// news of its wish; a key this build does not read is news of nothing.
    #[test]
    fn each_community_entry_is_news_of_what_it_is_about() {
        let (probe_failures, _) = watch::channel(());
        let note = |batch: &mut Batch, key: &[u8]| note(batch, &probe_failures, key);
        let item = ItemId::from_bytes([3; 32]);
        let member = MemberId::from(SecretKey::generate().public());
        for key in [
            CommunityKey::Rating { item, member },
            CommunityKey::Review { item, member },
        ] {
            let mut batch = Batch::default();
            assert!(note(&mut batch, key.encode().as_bytes()));
            assert_eq!(batch.items, BTreeSet::from([item]));
        }
        assert!(!note(&mut Batch::default(), b"bookmark/somebody-elses"));
        let bookmark = CommunityKey::Bookmark {
            item,
            member,
            bookmark: BookmarkId::from_bytes([1; 16]),
        };
        let mut batch = Batch::default();
        assert!(note(&mut batch, bookmark.encode().as_bytes()));
        assert_eq!(
            batch,
            Batch {
                items_with_changed_bookmarks: BTreeSet::from([item]),
                ..Batch::default()
            },
            "a bookmark is news of its item's bookmarks, not of the item"
        );
        let wish = WishId::from_bytes([3; 32]);
        for key in [
            CommunityKey::Wish { wish, member },
            CommunityKey::WishComment { wish, member },
        ] {
            let mut batch = Batch::default();
            assert!(note(&mut batch, key.encode().as_bytes()));
            assert_eq!(
                batch,
                Batch {
                    changed_wishes: BTreeSet::from([wish]),
                    ..Batch::default()
                },
                "a wish entry or comment is news of its wish, whatever its id looks like"
            );
        }
    }

    /// A probe failure is no news to the read model, and is sent on its own.
    #[test]
    fn a_probe_failure_is_sent_apart_from_the_read_models_news() {
        let (probe_failures, mut changed) = watch::channel(());
        let key = CommunityKey::ProbeFailure {
            custodian: MemberId::from(SecretKey::generate().public()),
            item: ItemId::from_bytes([3; 32]),
            prober: MemberId::from(SecretKey::generate().public()),
        };
        let mut batch = Batch::default();
        assert!(!note(&mut batch, &probe_failures, key.encode().as_bytes()));
        assert!(batch.is_empty());
        assert!(changed.has_changed().unwrap());
        changed.mark_unchanged();
        let rating = CommunityKey::Rating {
            item: ItemId::from_bytes([3; 32]),
            member: MemberId::from(SecretKey::generate().public()),
        };
        note(&mut batch, &probe_failures, rating.encode().as_bytes());
        assert!(!changed.has_changed().unwrap(), "a rating is not one");
    }

    /// A probe failure's value may land after its key.
    #[tokio::test]
    async fn content_landing_in_the_document_may_be_a_probe_failure() {
        let (pump, feed) = feed();
        let _kept_open = pump.news();
        let probe_failures = feed.probe_failures_changed();
        let (asks, _asked, _missed) = asks();
        let events = vec![Ok(LiveEvent::PendingContentReady)];
        pump.run(futures_lite::stream::iter(events), &asks).await;
        assert!(probe_failures.has_changed().unwrap());
    }

    /// Content iroh-docs fetched is news of that content; that a sync's
    /// downloads are all done says nothing more (6g-8g2).
    #[tokio::test]
    async fn content_that_landed_is_named_by_its_hash() {
        let (pump, feed) = feed();
        let _kept_open = pump.news();
        let (asks, _asked, _missed) = asks();
        let hash = Hash::new([8]);
        let events = vec![
            Ok(LiveEvent::ContentReady { hash }),
            Ok(LiveEvent::PendingContentReady),
        ];
        pump.run(futures_lite::stream::iter(events), &asks).await;
        assert_eq!(
            *feed.pending.lock().unwrap(),
            Batch {
                content_landed: BTreeSet::from([ContentHash::from_bytes(*hash.as_bytes())]),
                ..Batch::default()
            }
        );
    }

    /// An entry from a peer, of `len` bytes, its content `status` here.
    fn remote_insert(content: u8, len: u64, status: ContentStatus) -> anyhow::Result<LiveEvent> {
        let id = RecordIdentifier::new(
            NamespaceId::from(&[1; 32]),
            AuthorId::from(&[2; 32]),
            [b'k', content],
        );
        Ok(LiveEvent::InsertRemote {
            from: SecretKey::generate().public(),
            entry: Entry::new(id, Record::new(content_hash(content, len), len, 1)),
            content_status: status,
        })
    }

    /// The hash of `content`, or of nothing for an entry of no length.
    fn content_hash(content: u8, len: u64) -> Hash {
        if len == 0 {
            Hash::EMPTY
        } else {
            Hash::new([content])
        }
    }

    /// What the pump queued for the content sweep after reading `events`.
    async fn missing_after(events: Vec<anyhow::Result<LiveEvent>>) -> Vec<Hash> {
        let (pump, _feed) = feed();
        let (asks, _asked, mut missed) = asks();
        pump.run(futures_lite::stream::iter(events), &asks).await;
        drop(asks);
        let mut hashes = Vec::new();
        while let Some(hash) = missed.recv().await {
            hashes.push(hash);
        }
        hashes
    }

    /// An entry that arrived without all of its content is queued for the
    /// sweep; one whose content is here, or that has none, is not.
    #[tokio::test]
    async fn an_entry_that_arrived_without_its_content_is_queued() {
        let queued = missing_after(vec![
            remote_insert(1, 10, ContentStatus::Missing),
            remote_insert(2, 10, ContentStatus::Incomplete),
            remote_insert(3, 10, ContentStatus::Complete),
            remote_insert(4, 0, ContentStatus::Missing),
        ])
        .await;
        assert_eq!(queued, [Hash::new([1]), Hash::new([2])]);
    }

    /// A full queue drops what does not fit rather than holding the pump,
    /// which would stall iroh-docs' live actor.
    #[tokio::test]
    async fn a_full_queue_drops_rather_than_waits() {
        let events = (1..=3)
            .map(|content| remote_insert(content, 10, ContentStatus::Missing))
            .collect();
        let queued = tokio::time::timeout(Duration::from_secs(5), missing_after(events))
            .await
            .expect("the pump does not wait for room");
        assert_eq!(queued, [Hash::new([1]), Hash::new([2])]);
    }

    /// The content sweep's nudge: one wake however often it is told, until
    /// the reader takes it.
    #[tokio::test]
    async fn content_landed_behind_the_documents_back_wakes_the_reader_once() {
        let (pump, feed) = feed();
        let news = pump.news();
        let mut changes = feed.changes();

        let probe_failures = feed.probe_failures_changed();
        let content = ContentHash::from_bytes([7; 32]);
        news.content_landed(content);
        news.content_landed(content);
        assert_eq!(*feed.woken.borrow(), 1, "the second was not news");
        assert!(
            probe_failures.has_changed().unwrap(),
            "the content may be a probe failure's"
        );
        assert_eq!(
            changes.take().await,
            Some(Batch {
                content_landed: BTreeSet::from([content]),
                ..Batch::default()
            })
        );

        news.content_landed(content);
        assert_eq!(*feed.woken.borrow(), 2, "taken, so news again");
    }

    #[tokio::test]
    async fn a_round_that_began_before_its_neighbour_came_up_is_run_again_after_a_write() {
        let peer = SecretKey::generate().public();
        let before = SystemTime::now() - Duration::from_secs(1);
        let after = SystemTime::now() + Duration::from_secs(3600);
        let up = || Ok(LiveEvent::NeighborUp(peer));

        assert_eq!(
            asked_after(vec![up(), local_write(), round(peer, before)]).await,
            vec![peer],
            "the round iroh-docs dropped for the new neighbour is asked for"
        );
        assert_eq!(
            asked_after(vec![up(), round(peer, before)]).await,
            Vec::new(),
            "without a write of this node's there is nothing to have missed (C67)"
        );
        assert_eq!(
            asked_after(vec![local_write(), up(), round(peer, after)]).await,
            Vec::new(),
            "a round that began once the neighbour was up already covers it"
        );
        assert_eq!(
            asked_after(vec![local_write(), round(peer, before)]).await,
            Vec::new(),
            "a peer that is not a neighbour has nothing it could have missed by broadcast"
        );
        assert_eq!(
            asked_after(vec![
                up(),
                local_write(),
                Ok(LiveEvent::NeighborDown(peer)),
                round(peer, before),
            ])
            .await,
            Vec::new(),
            "nor does one that has gone again"
        );
    }

    /// A write made before the round began is in the round.
    #[test]
    fn a_write_before_the_round_began_is_not_asked_about() {
        let peer = SecretKey::generate().public();
        let (mut pump, _feed) = feed();
        let (asks, mut asked, _missed) = asks();
        pump.note(local_write().unwrap(), &asks);
        let started = SystemTime::now() + Duration::from_secs(1);
        pump.up_since.insert(peer, started + Duration::from_secs(1));
        pump.note(round(peer, started).unwrap(), &asks);
        assert!(asked.try_recv().is_err());
    }
}
