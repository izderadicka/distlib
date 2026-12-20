//! The group's catalogue: one iroh-docs document, replicated between members.
//!
//! One document per group, and its identity is *derived* rather than
//! distributed. The alternative — generating a random namespace secret and
//! carrying it in the membership log — was built and then thrown away: a
//! secret every member can read out of the log is not a secret from any
//! member, and a non-member never gets far enough to use it, because the
//! allowlist refuses the connection (§5.1 says as much: the namespace secret
//! is a bearer token of convenience, not access control). What it bought was
//! an event, a stored-format break and a repair path for groups founded
//! before it existed. So the key is `blake3(domain || group_id)`, which every
//! member can compute from what it already has, and the log goes back to
//! carrying membership alone.
//!
//! Everything lives in this one document, under key prefixes (`item/...`, and
//! later `rating/...`). Separate documents only buy separate *audiences* —
//! syncing one without the other, or writing one without the other — and
//! nothing asks for that yet. A later phase that wants it derives a second
//! key beside this one; nothing here has to move.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use distlib_consensus::{MembershipState, gossip::reachable};
use distlib_core::{
    Absorbed, Bookmark, BookmarkId, Comment, CommunityKey, ContentHash, GroupId, Item, ItemId, Key,
    MemberId, ProbeFailure, Rating, Review, Wish, WishId, community::CLEARED,
};
use distlib_net::{Directory, Protocols, Transport};
use futures_lite::stream::StreamExt as _;
use iroh::{EndpointAddr, EndpointId, PublicKey, SecretKey};
use iroh_blobs::{
    BlobsProtocol, Hash, HashAndFormat,
    api::Store as BlobStore,
    api::TempTag,
    api::downloader::{Downloader, Shuffled},
    api::proto::BlobStatus,
    provider::events::EventSender,
};
use iroh_docs::{
    Author, AuthorId, Capability, Entry, NamespaceSecret,
    actor::SyncHandle,
    api::Doc,
    engine::{DefaultAuthorStorage, Engine},
    protocol::Docs,
    store::{FlatQuery, Query, QueryBuilder, SortBy, SortDirection, Store as DocumentStore},
};
use rand::seq::IndexedRandom as _;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::Instant,
};
use tracing::Instrument as _;

use crate::{
    availability::Holdings,
    changes::{self, Asks, Changes, Feed, News, Pump, SyncState},
    error::{Result, SyncError},
    protection::{CatalogueProtection, WritesSinceTheLastPass},
};

/// Domain tag for deriving the catalogue's document key, so it cannot collide
/// with a group id, an item id or any other BLAKE3 output in the system.
const CATALOGUE_TAG: &[u8] = b"distlib.catalogue.v1";

/// The replica database, inside the directory the caller names.
const REPLICAS: &str = "docs.redb";

/// What this subsystem needs advertised on the endpoint.
///
/// **Gossip is not in here, and the catalogue does not work without it.** A
/// document's live updates travel over the process's gossip swarm, so a node
/// that does not serve `iroh-gossip` gets whatever the first reconciliation
/// brought and then never hears another word — quietly, with no error on
/// either side. One ALPN has one owner (a router keeps the last handler
/// registered for one, silently), and gossip's owner is the membership node,
/// which needs it for the log. Anything assembling a process therefore serves
/// both lists, which is what `distlib::alpns` does.
///
/// Declared apart from the handlers for the same reason
/// [`distlib_consensus::alpns`] is: the endpoint is bound before any handler
/// exists, so the two lists are written separately and kept in step by being
/// compared — see the agreement test over the composed set.
pub fn alpns() -> Vec<Vec<u8>> {
    vec![iroh_docs::ALPN.to_vec(), iroh_blobs::ALPN.to_vec()]
}

/// The document key every member of `group` computes for its catalogue.
///
/// **A wire fact, like the group id derivation it is built on.** Two nodes
/// that compute this differently do not fail: they open different documents,
/// sync nothing, and each sees an empty catalogue with no error anywhere. So
/// it is domain-separated, fixed, and pinned by a golden value in the tests.
pub fn catalogue_key(group: GroupId) -> NamespaceSecret {
    let mut hasher = blake3::Hasher::new();
    hasher.update(CATALOGUE_TAG);
    hasher.update(group.as_bytes());
    NamespaceSecret::from_bytes(hasher.finalize().as_bytes())
}

/// One item as this node currently holds it, for a reader that projects it:
/// the item, its ratings and reviews, and two facts about them.
///
/// See [`Catalogue::read_item`] for why the two extra facts are here rather
/// than on [`Item`]: neither is written by anybody, and both are lost the
/// moment the entries are folded together.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadItem {
    pub item: Item,
    /// Every member's rating, each counted only if that member wrote it (D9)
    /// — whoever is still a member or not, which is the reader's to filter.
    pub ratings: BTreeMap<MemberId, Rating>,
    /// Every member's review, counted the same way.
    pub reviews: BTreeMap<MemberId, Review>,
    /// Who wrote the item's file list first (P5-66): of the lists that
    /// fingerprint to the id, the one with the earliest timestamp, then the
    /// lowest author. It added the item (phase 5's D1 and D8). `None` until a
    /// list is here, and until then this is not an item yet.
    pub creator: Option<MemberId>,
    /// The newest timestamp among the item's own entries, in microseconds
    /// since the epoch — iroh-docs' own clock for the record. A rating or a
    /// review is not a change to the item, so neither moves it.
    pub last_modified: u64,
    /// The content of the entries left out because it has not arrived — one
    /// of the item's own, or a rating or review.
    ///
    /// The item is still worth projecting: what is here is true, and §5.2's
    /// catalogue is grow-only, so the rest only adds. This says to come back
    /// once one of these lands (6g-8g2).
    pub content_missing: BTreeSet<ContentHash>,
}

/// What [`Catalogue::read_files`] found besides the files themselves.
#[derive(Debug, Default)]
struct ReadFiles {
    creator: Option<MemberId>,
    content_missing: BTreeSet<ContentHash>,
    /// When the list taken was written.
    last_modified: u64,
}

/// The content an entry's value is, as the rest of distlib names a blob.
fn content_hash(entry: &Entry) -> ContentHash {
    ContentHash::from_bytes(*entry.content_hash().as_bytes())
}

/// Folds `entry` into `item`, logging what this build cannot use.
fn absorb(item: &mut Item, entry: &Entry, value: &[u8]) -> Absorbed {
    let absorbed = item.absorb(entry.key(), value);
    let key = String::from_utf8_lossy(entry.key());
    match absorbed {
        Absorbed::Took | Absorbed::Unknown => {}
        // Both worth saying out loud and neither worth failing for: the first
        // means somebody wrote something this build cannot read, the second
        // means the prefix query answered with a key about another item, which
        // would be a bug in either the query or the key encoding.
        Absorbed::Unreadable => {
            tracing::warn!(%key, "a catalogue entry holds a value this build cannot read")
        }
        Absorbed::NotThisItem => {
            tracing::warn!(%key, id = %item.id, "a prefix search for one item answered with another")
        }
        Absorbed::WrongFingerprint => {
            tracing::warn!(%key, author = %entry.author(), "a file list that is not the item's own; leaving it out")
        }
    }
    absorbed
}

/// An item's bookmarks as this node holds them, for a reader that projects
/// them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemBookmarks {
    /// Each counted only if its member wrote it (D9), by member, then id.
    pub bookmarks: Vec<ReadBookmark>,
    /// The content of the bookmarks left out because it has not arrived.
    pub content_missing: BTreeSet<ContentHash>,
}

/// A wish as this node holds it, for a reader that projects it: every
/// member's entry and comment, each counted only if its member wrote it (D9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadWish {
    pub entries: BTreeMap<MemberId, Wish>,
    pub comments: BTreeMap<MemberId, Comment>,
    /// The content of the entries and comments left out because it has not
    /// arrived.
    pub content_missing: BTreeSet<ContentHash>,
}

/// One member's bookmark on an item, as this node holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadBookmark {
    pub member: MemberId,
    pub id: BookmarkId,
    pub bookmark: Bookmark,
    /// When its entry was last written, in microseconds since the epoch — the
    /// bookmark's "updated", which it does not store itself.
    pub last_modified: u64,
}

/// One community entry that counts — a rating, a review, a bookmark, a wish
/// entry or a comment: its parsed key, its decoded value, and when it was
/// written.
struct CommunityEntry<T> {
    key: CommunityKey,
    value: T,
    written: u64,
}

/// One prober's recorded failure of one custodian's copy of an item (phase
/// 5's D12).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordedFailure {
    pub custodian: MemberId,
    pub item: ItemId,
    pub prober: MemberId,
    pub failure: ProbeFailure,
    /// When the prober wrote it, in microseconds since the epoch.
    pub written: u64,
}

/// The community entries that count under one key prefix, and the content of
/// those that would have counted but have not arrived.
struct CommunityEntries<T> {
    entries: Vec<CommunityEntry<T>>,
    content_missing: BTreeSet<ContentHash>,
}

/// A local file imported into the blob store, kept from garbage collection
/// only while this is held: whoever imported it tags it before letting go.
#[derive(Debug)]
pub struct ImportedFile {
    pub hash: ContentHash,
    pub size: u64,
    _protected: TempTag,
}

/// Where the catalogue keeps what it holds.
#[derive(Debug)]
pub struct CatalogueStorage {
    /// The blob store entry values live in, shared with media.
    pub blobs: BlobStore,
    /// The directory for the documents; `None` keeps them in memory.
    pub documents: Option<PathBuf>,
    /// The other half of `blobs`' garbage collection callback, through which
    /// the documents protect every blob they reference, and this node's writes
    /// theirs until the next pass. `None` for a store that never collects.
    pub protect: Option<CatalogueProtection>,
    /// The provider events every blob this node serves goes through: see
    /// `distlib_net::blobs::serving_events`. `None` serves without any.
    pub serving_events: Option<EventSender>,
}

/// The catalogue subsystem: the document, the stores under it, and the task
/// that opens it once this node knows which group it is in.
#[derive(Debug, Clone)]
pub struct Catalogue {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    docs: Docs,
    /// The document store's actor, to put its writes on disk before a write
    /// returns: it commits them up to half a second later otherwise.
    document_store: SyncHandle,
    /// The document store's counts, of which [`Catalogue::store_requests_taken`].
    store_metrics: Arc<iroh_docs::metrics::Metrics>,
    blobs: BlobsProtocol,
    /// This node's key, as an iroh-docs author.
    ///
    /// The node's own key, so `AuthorId == MemberId` by construction and "who
    /// wrote this entry" needs nothing stored beside the entry. The cost,
    /// stated rather than buried: the same ed25519 key signs iroh's TLS
    /// handshakes and docs entries. The two are domain-separated by protocol
    /// and neither is an oracle for the other.
    author: AuthorId,
    /// The same key as a member: who this node's community entries name.
    me: MemberId,
    /// Where a write keeps its value until the next collection pass begins;
    /// `None` when nothing collects.
    writes_since_the_last_pass: Option<WritesSinceTheLastPass>,
    /// The document, once there is a group to derive it from.
    open: watch::Receiver<Option<Doc>>,
    /// What the document's one subscription reports, from when it opened.
    feed: Feed,
    /// Which items this node holds — see [`Catalogue::holdings`].
    holdings: Holdings,
    /// Waiting for the group, then opening and syncing. Aborted on shutdown.
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Catalogue {
    /// Starts the catalogue on `transport`, keeping what it holds in `storage`.
    ///
    /// Returns as soon as the engines are up, which is before there is a
    /// document: the catalogue's identity comes from the group id, and a node
    /// that has just joined has not fetched the log yet. The task this spawns
    /// waits for the group the way the gossip task does, then opens the
    /// document and starts syncing with the core group.
    pub async fn start(
        transport: Transport,
        storage: CatalogueStorage,
        key: &SecretKey,
        membership: watch::Receiver<MembershipState>,
    ) -> Result<Self> {
        // A directory rather than a file, because iroh-docs keeps its author
        // storage beside the replicas and later phases may keep more; the
        // caller names the directory and this owns what is in it.
        let CatalogueStorage {
            blobs,
            documents,
            protect,
            serving_events,
        } = storage;
        let replicas = match &documents {
            Some(dir) => {
                let failed = |source: std::io::Error| SyncError::DocumentStore {
                    path: dir.clone(),
                    source: source.into(),
                };
                std::fs::create_dir_all(dir).map_err(failed)?;
                DocumentStore::persistent(dir.join(REPLICAS)).map_err(|source| {
                    SyncError::DocumentStore {
                        path: dir.clone(),
                        source: source.into(),
                    }
                })?
            }
            None => DocumentStore::memory(),
        };

        // `Docs::persistent` would be the obvious call and is deliberately not
        // used: it pairs the replica store with
        // `DefaultAuthorStorage::Persistent`, a `default-author` file that is
        // a second copy of this node's identity and hard-errors when the two
        // disagree. The author is the node key, derived every start, so there
        // is nothing to persist and nothing to fall out of step.
        // Cloned rather than built twice: `downloader` spawns an actor, and a
        // second one would be a second pool of connections to the same peers.
        // The engine drives it for the content it knows to ask for; the task
        // below drives the same one for the content it never asked for.
        let downloader = blobs.downloader(&transport.endpoint);
        let (documents_protection, writes_since_the_last_pass) = protect
            .map(|protect| (protect.documents, protect.writes))
            .unzip();
        let engine = Engine::spawn(
            transport.endpoint.clone(),
            transport.gossip.clone(),
            replicas,
            blobs.clone(),
            downloader.clone(),
            DefaultAuthorStorage::Mem,
            documents_protection,
        )
        .await
        .map_err(SyncError::docs("started"))?;
        let store_metrics = Arc::clone(engine.metrics());
        let document_store = engine.sync.clone();
        let docs = Docs::new(engine);

        let author = Author::from(key.clone());
        let author_id = author.id();
        docs.author_import(author)
            .await
            .map_err(SyncError::docs("given this node's author key"))?;

        let (opened, open) = watch::channel(None);
        let (pump, feed) = changes::feed();
        let me = MemberId::from(key.public());
        // Names the node on every line the catalogue logs, which several nodes
        // in one test process otherwise share (C25's diagnosis). Debug, so the
        // default filter never builds it; a root, so it does not inherit
        // whichever node's span happened to be current when this was called.
        let span = tracing::debug_span!(parent: None, "catalogue", me = %me.fmt_short());
        let task = tokio::spawn(
            open_when_founded(Opening {
                docs: docs.clone(),
                blobs: blobs.clone(),
                downloader,
                membership,
                me,
                opened,
                pump,
                directory: transport.directory.clone(),
            })
            .instrument(span),
        );

        Ok(Self {
            inner: Arc::new(Inner {
                blobs: BlobsProtocol::new(&blobs, serving_events),
                holdings: Holdings::new(blobs),
                docs,
                document_store,
                store_metrics,
                author: author_id,
                me,
                writes_since_the_last_pass,
                open,
                feed,
                task: Mutex::new(Some(task)),
            }),
        })
    }

    /// What this subsystem needs the process's router to serve.
    ///
    /// Both handlers, because docs cannot work without blobs: an entry's value
    /// *is* a blob, so a node that served documents and not content would
    /// replicate the keys and none of the values.
    pub fn protocols(&self) -> Protocols {
        vec![
            (iroh_docs::ALPN.to_vec(), Box::new(self.inner.docs.clone())),
            (
                iroh_blobs::ALPN.to_vec(),
                Box::new(self.inner.blobs.clone()),
            ),
        ]
    }

    /// Whether the documents' store still answers: the first of its
    /// documents, iroh-docs' namespaces, of which a node has one, its
    /// group's catalogue. That stops for good once a write to its database
    /// fails, a full disk's for one (6e-0).
    ///
    /// **It may never return**: a request that reaches iroh-docs' store as it
    /// stops is never answered, nor dropped. The store replies to its
    /// shutdown before it lets go of its queue, and the queue keeps what is in
    /// it for as long as anyone can still send to it. How long to wait is the
    /// caller's to say (6g-8d).
    pub async fn check(&self) -> Result<()> {
        let mut documents = self
            .inner
            .docs
            .list()
            .await
            .map_err(SyncError::docs("listed"))?;
        documents
            .next()
            .await
            .transpose()
            .map_err(SyncError::docs("listed"))?;
        Ok(())
    }

    /// How many requests the document store has taken up since it started.
    /// It climbs while the store works, through a long sync whose entries it
    /// already holds too, and stops when the store does: what tells a store
    /// too busy to answer [`Self::check`] soon from one that stopped (6g-8g3).
    pub fn store_requests_taken(&self) -> u64 {
        self.inner.store_metrics.actor_tick_main.get()
    }

    /// Waits until this node has a catalogue to read and write.
    ///
    /// Which is to say: until it knows what group it is in. A founder reaches
    /// this immediately; a node that has just joined waits for its first
    /// fetch of the membership log.
    pub async fn ready(&self) {
        let mut open = self.inner.open.clone();
        // The borrow is dropped before the await, and a value that arrived
        // before this call is seen by the first check rather than waited for.
        while open.borrow_and_update().is_none() {
            if open.changed().await.is_err() {
                tracing::error!("the catalogue task ended before the catalogue opened");
                return;
            }
        }
    }

    /// Writes one entry, replacing whatever this node wrote there before, and
    /// returns once it is on disk.
    pub async fn put(&self, key: impl AsRef<[u8]>, value: impl Into<bytes::Bytes>) -> Result<()> {
        self.put_unflushed(key, value).await?;
        self.flush().await
    }

    /// Puts what this node has written and kept so far on disk. Both stores
    /// commit their writes up to half a second later by themselves, and a
    /// node killed in between loses them (#310). The blob store first, so the
    /// document never names a value the disk does not have.
    pub async fn flush(&self) -> Result<()> {
        self.inner
            .blobs
            .store()
            .sync_db()
            .await
            .map_err(SyncError::content("put on disk"))?;
        self.inner
            .document_store
            .flush_store()
            .await
            .map_err(SyncError::docs("put on disk"))
    }

    /// [`Self::put`], left for the stores to put on disk.
    ///
    /// Its value is kept until the next collection pass begins: see
    /// [`CatalogueProtection`].
    async fn put_unflushed(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<bytes::Bytes>,
    ) -> Result<()> {
        let doc = self.document()?;
        let value = value.into();
        let size = value.len() as u64;
        let imported = self
            .inner
            .blobs
            .store()
            .add_bytes(value)
            .temp_tag()
            .await
            .map_err(SyncError::content("stored a value to write"))?;
        doc.set_hash(
            self.inner.author,
            key.as_ref().to_vec(),
            imported.hash(),
            size,
        )
        .await
        .map_err(SyncError::docs("written to"))?;
        if let Some(writes) = &self.inner.writes_since_the_last_pass {
            writes.hold(imported);
        }
        Ok(())
    }

    /// Clears what this node wrote at `key`: writes [`CLEARED`] over it,
    /// which reads leave out.
    ///
    /// Never an iroh-docs delete: an older copy of the entry, synced back by a
    /// peer that had not seen the delete yet, replaces it (C58,
    /// `tests/iroh_docs.rs`); a newer value it cannot.
    async fn clear(&self, key: String) -> Result<()> {
        self.put(key, CLEARED).await
    }

    /// Reads one entry: the latest value any member wrote at `key`.
    ///
    /// `Ok(None)` means nobody has written that key.
    /// [`SyncError::MissingContent`] means somebody has and the bytes have not
    /// landed here yet — see `content` below for why those are two answers
    /// and not one. A caller polling for an entry to appear treats the second
    /// as "not yet" rather than as a failure.
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<bytes::Bytes>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_exact(key.as_ref());
        let Some(entry) = doc
            .get_one(query)
            .await
            .map_err(SyncError::docs("read from"))?
        else {
            return Ok(None);
        };
        self.content(&entry)
            .await?
            .ok_or_else(|| SyncError::MissingContent {
                hash: entry.content_hash().to_string(),
            })
            .map(Some)
    }

    /// The content of one entry, or `None` if it has not arrived here yet.
    ///
    /// **An entry and its content arrive separately.** Set reconciliation
    /// brings the key and the hash of its value, and the engine's downloader
    /// fetches the value afterwards — which is why `LiveEvent` has both
    /// `InsertRemote { content_status }` and a later `ContentReady`.
    ///
    /// So the store is *asked*, rather than the answer inferred from a failed
    /// read: `get_bytes` reports seven kinds of trouble and only one of them is
    /// "we do not have this yet", so a caller polling for content to arrive
    /// would wait for ever on the other six. `None` is that one state. Anything
    /// that goes wrong on the way stays an error, here as much as in
    /// [`Self::get`] — the two differ only in how they say "not yet", because
    /// reading a whole item treats a field still on its way as a field the item
    /// does not have, while reading one key by name has a caller waiting on it.
    async fn content(&self, entry: &Entry) -> Result<Option<bytes::Bytes>> {
        let blobs = self.inner.blobs.store().blobs();
        let hash = entry.content_hash();
        let status = blobs.status(hash).await.map_err(SyncError::content(
            "asked whether an entry's content is here",
        ))?;
        if !matches!(status, BlobStatus::Complete { .. }) {
            return Ok(None);
        }
        blobs
            .get_bytes(hash)
            .await
            .map(Some)
            .map_err(SyncError::content("reading an entry's content"))
    }

    /// Hashes and stores `path`'s bytes as one blob backing this catalogue,
    /// without writing any entry that points at it.
    ///
    /// **Copies the bytes in** (iroh-blobs' `ImportMode::Copy`, what
    /// [`iroh_blobs::api::blobs::Blobs::add_path`] defaults to) rather than
    /// referencing the file where it sits, so the caller's own copy can move
    /// or be deleted the moment this returns — a file `library.add` was
    /// pointed at is not this node's responsibility to keep in place.
    ///
    /// Into the *same* store [`Self::protocols`] serves
    /// [`iroh_blobs::ALPN`] from, which is what makes the result fetchable by
    /// anyone the moment an entry names it — there is only one blob store
    /// backing one catalogue, the one 2a-2 wired in at construction.
    ///
    /// Kept only while the returned [`ImportedFile`] is held, since the item
    /// it belongs to, and so the tag that keeps it, is not known until every
    /// file of the item is hashed.
    pub async fn add_file(&self, path: &Path) -> Result<ImportedFile> {
        let size = tokio::fs::metadata(path)
            .await
            .map_err(|source| SyncError::LocalFile {
                path: path.to_owned(),
                source,
            })?
            .len();
        let protected = self
            .inner
            .blobs
            .store()
            .blobs()
            .add_path(path)
            .temp_tag()
            .await
            .map_err(SyncError::content("importing a local file"))?;
        Ok(ImportedFile {
            hash: ContentHash::from_bytes(*protected.hash().as_bytes()),
            size,
            _protected: protected,
        })
    }

    /// Writes what `item` says, and only that.
    ///
    /// One entry per field the item has, so two members improving the same
    /// item at once do not clobber each other: iroh-docs resolves
    /// last-writer-wins per key, and a field nobody touched is a key nobody
    /// wrote. An `Item` with one field set is a one-key update — see
    /// [`Item::entries`].
    pub async fn write(&self, item: &Item) -> Result<()> {
        for (key, value) in item.entries() {
            self.put_unflushed(key, value).await?;
        }
        self.flush().await
    }

    /// Reads one item back out of the entries that make it up.
    ///
    /// `None` until this node holds the item's file list: an item is its
    /// files (P5-66). Otherwise the item as far as this node knows it: a field
    /// still arriving, or whose content has not landed yet, is left out. A
    /// caller that needs to know the difference watches for it to fill in.
    pub async fn item(&self, id: ItemId) -> Result<Option<Item>> {
        Ok(self
            .read_item(id)
            .await?
            .filter(|read| read.creator.is_some())
            .map(|read| read.item))
    }

    /// [`Self::item`], with what a read model needs beside it.
    ///
    /// Two extra facts, both of which the fold into an [`Item`] destroys and
    /// neither of which can be recovered from the result:
    ///
    /// * **when it last changed** — the newest timestamp among the entries it
    ///   was built from, which is §5.2's `last_modified`. It is not a field,
    ///   because nobody writes it: the document already records when each entry
    ///   was written, and a field would be a second answer able to disagree.
    /// * **whether anything was left out** — an item whose content is still
    ///   arriving reads as a smaller item, and the two are indistinguishable
    ///   afterwards. A reader that projected one needs to know to come back.
    ///
    /// And its ratings and reviews, read as [`Self::ratings`] and
    /// [`Self::reviews`] read them, since a re-read of the item is when they
    /// are projected. **They do not make an item**: an item nobody has
    /// written an entry of is still `None`, however many members rated it.
    pub async fn read_item(&self, id: ItemId) -> Result<Option<ReadItem>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_prefix(Key::prefix_of(id));
        let entries = doc
            .get_many(query)
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut item = Item::new(id);
        let mut last_modified = 0;
        let mut content_missing = BTreeSet::new();
        let mut found = false;
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            found = true;
            // Read per author below: the latest list may be somebody's stray.
            if matches!(Key::parse(entry.key()), Some(Key::Files { .. })) {
                continue;
            }
            last_modified = last_modified.max(entry.timestamp());
            let Some(value) = self.content(&entry).await? else {
                content_missing.insert(content_hash(&entry));
                tracing::debug!(
                    key = %String::from_utf8_lossy(entry.key()),
                    "the content of this entry has not arrived yet; leaving the field out"
                );
                continue;
            };
            absorb(&mut item, &entry, &value);
        }
        if !found {
            return Ok(None);
        }
        let files = self.read_files(&mut item).await?;

        let ratings = self
            .read_community_entries(CommunityKey::ratings_of(id), Rating::decode)
            .await?;
        let reviews = self
            .read_community_entries(CommunityKey::reviews_of(id), Review::decode)
            .await?;
        content_missing.extend(files.content_missing);
        content_missing.extend(ratings.content_missing);
        content_missing.extend(reviews.content_missing);
        Ok(Some(ReadItem {
            item,
            creator: files.creator,
            content_missing,
            ratings: values_by_member(ratings.entries),
            reviews: values_by_member(reviews.entries),
            last_modified: last_modified.max(files.last_modified),
        }))
    }

    /// Reads every author's file list of `item` and takes the first written
    /// of those that are the item's own: any two of them list the same files,
    /// and (timestamp, author) picks the same one on every node.
    async fn read_files(&self, item: &mut Item) -> Result<ReadFiles> {
        let doc = self.document()?;
        let key = Key::Files { item: item.id }.encode();
        let entries = doc
            .get_many(every_author_by_key().key_exact(&key))
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut read = ReadFiles::default();
        let mut first: Option<(u64, MemberId, Item)> = None;
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            let Some(value) = self.content(&entry).await? else {
                read.content_missing.insert(content_hash(&entry));
                tracing::debug!(%key, "the content of a file list has not arrived yet; leaving it out");
                continue;
            };
            let Ok(author) = PublicKey::from_bytes(entry.author().as_bytes()) else {
                tracing::warn!(author = %entry.author(), "a file list's author is not a member id");
                continue;
            };
            let author = MemberId::from(author);
            let mut listed = Item::new(item.id);
            if absorb(&mut listed, &entry, &value) != Absorbed::Took {
                continue;
            }
            let written = (entry.timestamp(), author);
            if first
                .as_ref()
                .is_none_or(|(at, by, _)| written < (*at, *by))
            {
                first = Some((written.0, written.1, listed));
            }
        }
        if let Some((at, by, listed)) = first {
            item.files = listed.files;
            read.creator = Some(by);
            read.last_modified = at;
        }
        Ok(read)
    }

    /// Rates `item` as this node's member, replacing its earlier rating.
    pub async fn rate(&self, item: ItemId, rating: Rating) -> Result<()> {
        let key = CommunityKey::Rating {
            item,
            member: self.inner.me,
        };
        self.put(key.encode(), rating.encode()).await
    }

    /// Reviews `item` as this node's member, replacing its earlier review.
    pub async fn review(&self, item: ItemId, review: &Review) -> Result<()> {
        let key = CommunityKey::Review {
            item,
            member: self.inner.me,
        };
        self.put(key.encode(), review.encode()).await
    }

    /// Clears this node's member's rating of `item`, if it has one.
    pub async fn clear_rating(&self, item: ItemId) -> Result<()> {
        let key = CommunityKey::Rating {
            item,
            member: self.inner.me,
        };
        self.clear(key.encode()).await
    }

    /// Clears this node's member's review of `item`, if it has one.
    pub async fn clear_review(&self, item: ItemId) -> Result<()> {
        let key = CommunityKey::Review {
            item,
            member: self.inner.me,
        };
        self.clear(key.encode()).await
    }

    /// Leaves bookmark `id` on `item` as this node's member, or replaces it.
    pub async fn bookmark(&self, item: ItemId, id: BookmarkId, bookmark: &Bookmark) -> Result<()> {
        let key = CommunityKey::Bookmark {
            item,
            member: self.inner.me,
            bookmark: id,
        };
        self.put(key.encode(), bookmark.encode()).await
    }

    /// Deletes this node's member's bookmark `id` on `item`, if there is one.
    pub async fn delete_bookmark(&self, item: ItemId, id: BookmarkId) -> Result<()> {
        let key = CommunityKey::Bookmark {
            item,
            member: self.inner.me,
            bookmark: id,
        };
        self.clear(key.encode()).await
    }

    /// Writes this node's member's entry for `wish`: creating it, or
    /// fulfilling it, or both (D10). Replaces this member's earlier entry.
    pub async fn wish(&self, wish: WishId, entry: &Wish) -> Result<()> {
        let key = CommunityKey::Wish {
            wish,
            member: self.inner.me,
        };
        self.put(key.encode(), entry.encode()).await
    }

    /// Comments on `wish` as this node's member, replacing its earlier comment.
    pub async fn wish_comment(&self, wish: WishId, comment: &Comment) -> Result<()> {
        let key = CommunityKey::WishComment {
            wish,
            member: self.inner.me,
        };
        self.put(key.encode(), comment.encode()).await
    }

    /// Clears this node's member's comment on `wish`, if it has one.
    pub async fn clear_wish_comment(&self, wish: WishId) -> Result<()> {
        let key = CommunityKey::WishComment {
            wish,
            member: self.inner.me,
        };
        self.clear(key.encode()).await
    }

    /// Records this node's member's latest failed probe of `custodian`'s copy
    /// of `item` (phase 5's D12), replacing the one before.
    pub async fn record_probe_failure(
        &self,
        custodian: MemberId,
        item: ItemId,
        failure: &ProbeFailure,
    ) -> Result<()> {
        let key = CommunityKey::ProbeFailure {
            custodian,
            item,
            prober: self.inner.me,
        };
        self.put(key.encode(), failure.encode()).await
    }

    /// Clears this node's member's failures of `custodian`'s copy of `item`,
    /// if it has any.
    pub async fn clear_probe_failure(&self, custodian: MemberId, item: ItemId) -> Result<()> {
        let key = CommunityKey::ProbeFailure {
            custodian,
            item,
            prober: self.inner.me,
        };
        self.clear(key.encode()).await
    }

    /// Every prober's failures of every custodian this node holds, each
    /// counted only if that prober wrote it, with when it was written.
    pub async fn probe_failures(&self) -> Result<Vec<RecordedFailure>> {
        let read = self
            .read_community_entries(CommunityKey::all_probe_failures(), ProbeFailure::decode)
            .await?;
        Ok(read
            .entries
            .into_iter()
            .filter_map(|entry| {
                // The prefix holds no other kind of key.
                let CommunityKey::ProbeFailure {
                    custodian,
                    item,
                    prober,
                } = entry.key
                else {
                    return None;
                };
                Some(RecordedFailure {
                    custodian,
                    item,
                    prober,
                    failure: entry.value,
                    written: entry.written,
                })
            })
            .collect())
    }

    /// Every member's rating of `item` this node holds, each counted only if
    /// that member wrote it (D9).
    pub async fn ratings(&self, item: ItemId) -> Result<BTreeMap<MemberId, Rating>> {
        Ok(values_by_member(
            self.read_community_entries(CommunityKey::ratings_of(item), Rating::decode)
                .await?
                .entries,
        ))
    }

    /// Every member's review of `item` this node holds, each counted only if
    /// that member wrote it (D9).
    pub async fn reviews(&self, item: ItemId) -> Result<BTreeMap<MemberId, Review>> {
        Ok(values_by_member(
            self.read_community_entries(CommunityKey::reviews_of(item), Review::decode)
                .await?
                .entries,
        ))
    }

    /// Every member's entry for `wish` this node holds, each counted only if
    /// that member wrote it (D9). Who created it, and whether it is
    /// fulfilled, is the reader's to resolve from these (D10).
    pub async fn wishes(&self, wish: WishId) -> Result<BTreeMap<MemberId, Wish>> {
        Ok(values_by_member(
            self.read_community_entries(CommunityKey::wish_entries_of(wish), Wish::decode)
                .await?
                .entries,
        ))
    }

    /// Every member's comment on `wish` this node holds, each counted only if
    /// that member wrote it (D9).
    pub async fn wish_comments(&self, wish: WishId) -> Result<BTreeMap<MemberId, Comment>> {
        Ok(values_by_member(
            self.read_community_entries(CommunityKey::comments_on(wish), Comment::decode)
                .await?
                .entries,
        ))
    }

    /// Every member's bookmarks on `item` this node holds, each counted only
    /// if that member wrote it (D9) — by member, then id.
    pub async fn bookmarks(&self, item: ItemId) -> Result<Vec<ReadBookmark>> {
        Ok(self.read_bookmarks(item).await?.bookmarks)
    }

    /// [`Self::bookmarks`], and the content of those left out because it has
    /// not arrived.
    pub async fn read_bookmarks(&self, item: ItemId) -> Result<ItemBookmarks> {
        let CommunityEntries {
            entries,
            content_missing,
        } = self
            .read_community_entries(CommunityKey::bookmarks_of(item), Bookmark::decode)
            .await?;
        let mut bookmarks: Vec<ReadBookmark> = entries
            .into_iter()
            .filter_map(|entry| {
                // The prefix holds bookmarks and nothing else.
                let CommunityKey::Bookmark {
                    member, bookmark, ..
                } = entry.key
                else {
                    return None;
                };
                Some(ReadBookmark {
                    member,
                    id: bookmark,
                    bookmark: entry.value,
                    last_modified: entry.written,
                })
            })
            .collect();
        bookmarks.sort_unstable_by_key(|read| (read.member, read.id));
        Ok(ItemBookmarks {
            bookmarks,
            content_missing,
        })
    }

    /// [`Self::wishes`] and [`Self::wish_comments`] together, and the content
    /// of those left out because it has not arrived.
    pub async fn read_wish(&self, wish: WishId) -> Result<ReadWish> {
        let entries = self
            .read_community_entries(CommunityKey::wish_entries_of(wish), Wish::decode)
            .await?;
        let comments = self
            .read_community_entries(CommunityKey::comments_on(wish), Comment::decode)
            .await?;
        Ok(ReadWish {
            content_missing: &entries.content_missing | &comments.content_missing,
            entries: values_by_member(entries.entries),
            comments: values_by_member(comments.entries),
        })
    }

    /// Whether `member` has written anything to the document: one lookup in
    /// its own author's range, not a pass over the document.
    pub async fn has_written(&self, member: MemberId) -> Result<bool> {
        let written = self
            .document()?
            .get_one(Query::author(AuthorId::from(member.as_bytes())))
            .await
            .map_err(SyncError::docs("read from"))?;
        Ok(written.is_some())
    }

    /// Every wish somebody has an entry for, for a reader replaying the
    /// document. A wish with comments and no entry is not one yet.
    pub async fn wish_ids(&self) -> Result<BTreeSet<WishId>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_prefix(CommunityKey::all_wish_entries());
        let entries = doc
            .get_many(query)
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut wishes = BTreeSet::new();
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            if let Some(CommunityKey::Wish { wish, .. }) = CommunityKey::parse(entry.key()) {
                wishes.insert(wish);
            }
        }
        Ok(wishes)
    }

    /// Every item somebody has bookmarked, for a reader replaying the
    /// document.
    pub async fn bookmarked_item_ids(&self) -> Result<BTreeSet<ItemId>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_prefix(CommunityKey::all_bookmarks());
        let entries = doc
            .get_many(query)
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut items = BTreeSet::new();
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            if let Some(CommunityKey::Bookmark { item, .. }) = CommunityKey::parse(entry.key()) {
                items.insert(item);
            }
        }
        Ok(items)
    }

    /// Reads the community entries under `prefix` that count, decoding each
    /// value with `decode`.
    ///
    /// **An entry counts only if its author is the member its key names**
    /// (D9). iroh-docs checks that an entry is signed by its author and
    /// nothing more, so carol can write `rating/X/bob`; read the way the
    /// item's own fields are, with `single_latest_per_key`, her newer entry
    /// would hide bob's real one (ground truth 9). So this reads every
    /// author's entry — a flat query, one per author and key — and keeps
    /// the one the key's own member wrote.
    ///
    /// Not filtered by who is still a member: that is the read model's
    /// business, and it re-projects when the membership changes. An entry
    /// whose content has not arrived, or which does not `decode`, is left out.
    async fn read_community_entries<T>(
        &self,
        prefix: String,
        decode: impl Fn(&[u8]) -> Option<T>,
    ) -> Result<CommunityEntries<T>> {
        let doc = self.document()?;
        let entries = doc
            .get_many(every_author_by_key().key_prefix(prefix))
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut entries_that_count = Vec::new();
        let mut content_missing = BTreeSet::new();
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            let key = String::from_utf8_lossy(entry.key());
            let Some(parsed) = CommunityKey::parse(entry.key()) else {
                tracing::debug!(%key, "not a community key this build reads; left alone");
                continue;
            };
            if entry.author().as_bytes() != parsed.member().as_bytes() {
                tracing::debug!(%key, author = %entry.author(), "written by someone other than the member it names; ignored");
                continue;
            }
            let Some(value) = self.content(&entry).await? else {
                tracing::debug!(%key, "the content of this entry has not arrived yet; leaving it out");
                content_missing.insert(content_hash(&entry));
                continue;
            };
            if value == CLEARED {
                continue;
            }
            let Some(value) = decode(&value) else {
                tracing::warn!(%key, "a community entry holds a value this build cannot read");
                continue;
            };
            entries_that_count.push(CommunityEntry {
                key: parsed,
                value,
                written: entry.timestamp(),
            });
        }
        Ok(CommunityEntries {
            entries: entries_that_count,
            content_missing,
        })
    }

    /// Every item this node holds an entry for.
    ///
    /// `single_latest_per_key` like every other read here, and it matters more
    /// than usual: the unfiltered query answers with every historical version
    /// of every key, so a replay would walk the document's whole history to
    /// arrive at the same set of ids.
    pub async fn item_ids(&self) -> Result<BTreeSet<ItemId>> {
        let doc = self.document()?;
        let query = Query::single_latest_per_key().key_prefix(Key::all_items());
        let entries = doc
            .get_many(query)
            .await
            .map_err(SyncError::docs("read from"))?;
        tokio::pin!(entries);

        let mut keys = Vec::new();
        while let Some(entry) = entries.next().await {
            let entry = entry.map_err(SyncError::docs("read from"))?;
            keys.push(entry.key().to_vec());
        }
        Ok(crate::changes::items_in(keys.iter().map(Vec::as_slice)))
    }

    /// Watches the catalogue for what a read model has to re-read.
    ///
    /// Take this **before** replaying the document: see [`Changes`]. One
    /// reader only — see [`Feed::changes`].
    pub fn changes(&self) -> Result<Changes> {
        self.document()?;
        Ok(self.inner.feed.changes())
    }

    /// Changed whenever [`Self::probe_failures`] may have: a failure written,
    /// cleared or arrived, or content landed. Take it before reading them.
    pub fn probe_failures_changed(&self) -> watch::Receiver<()> {
        self.inner.feed.probe_failures_changed()
    }

    /// Who this node is connected to for the catalogue, and how its last sync
    /// round with each peer went — the empty state until the document opens.
    pub fn sync_status(&self) -> watch::Receiver<SyncState> {
        self.inner.feed.sync_status()
    }

    /// Which items this node holds in full, kept by whoever changes it: the
    /// projection for every item it reads, and a download when it finishes.
    pub fn holdings(&self) -> &Holdings {
        &self.inner.holdings
    }

    /// This node's author id, which is its member id.
    pub fn author(&self) -> AuthorId {
        self.inner.author
    }

    /// This node's member id.
    pub fn me(&self) -> MemberId {
        self.inner.me
    }

    /// Stops the subsystem's own task. The engines stop with the router.
    pub fn shutdown(&self) {
        if let Some(task) = self
            .inner
            .task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            task.abort();
        }
    }

    fn document(&self) -> Result<Doc> {
        self.inner
            .open
            .borrow()
            .clone()
            .ok_or(SyncError::NoGroupYet)
    }
}

/// Each entry's value keyed by the member its key names — for the kinds of
/// entry a member writes once per key, as a rating of an item is.
fn values_by_member<T>(entries: Vec<CommunityEntry<T>>) -> BTreeMap<MemberId, T> {
    entries
        .into_iter()
        .map(|entry| (entry.key.member(), entry.value))
        .collect()
}

/// What opening the catalogue needs, gathered rather than passed one by one.
///
/// Seven values, and the two loops the task ends in want overlapping subsets of
/// them — which is the case the house rule on parameter counts names.
struct Opening {
    docs: Docs,
    blobs: BlobStore,
    downloader: Downloader,
    membership: watch::Receiver<MembershipState>,
    me: MemberId,
    opened: watch::Sender<Option<Doc>>,
    pump: Pump,
    directory: Directory,
}

/// What the content sweep fetches with, and whom it tells when it has.
struct Fetching {
    blobs: BlobStore,
    downloader: Downloader,
    news: News,
}

/// What the content sweep looks for content with: who may serve it, and
/// what the pump says arrived without it.
struct Repairing {
    membership: watch::Receiver<MembershipState>,
    me: MemberId,
    directory: Directory,
    missed: mpsc::Receiver<Hash>,
}

/// Opens the catalogue once the log says which group this node is in, and
/// starts syncing it with the core group.
///
/// The same shape as the gossip task next door: the identity of the thing to
/// join comes from the log, so the task waits for one rather than every
/// caller having to order startup around it.
async fn open_when_founded(opening: Opening) {
    let Opening {
        docs,
        blobs,
        downloader,
        mut membership,
        me,
        opened,
        pump,
        directory,
    } = opening;
    let learned = directory.learned();
    let (group, peers) = loop {
        let seen = membership.borrow_and_update().clone();
        if let Some(group) = seen.group_id() {
            break (group, sync_with(&seen, me, &directory));
        }
        if membership.changed().await.is_err() {
            return;
        }
    };

    let doc = match docs
        .import_namespace(Capability::Write(catalogue_key(group)))
        .await
    {
        Ok(doc) => doc,
        Err(error) => {
            tracing::error!(%error, %group, "could not open the catalogue");
            return;
        }
    };
    tracing::info!(%group, document = %doc.id(), "opened the catalogue");

    // Subscribed before syncing starts, so the first neighbours and rounds are
    // seen: iroh-docs reports them once and has no call to ask again. Without
    // it the read model has only what its first replay found, and the swarm's
    // state stays empty — worth saying, not worth stopping the catalogue for.
    let events = match doc.subscribe().await {
        Ok(events) => Some(events),
        Err(error) => {
            tracing::error!(%error, "could not watch the catalogue for changes; the read model will only have what the first replay found");
            None
        }
    };

    // The core group, because those are the members whose addresses the log
    // carries. Everyone else joins through the same gossip swarm iroh-docs
    // runs for the document, which is how a follower reaches another
    // follower without either being told where it is.
    if let Err(error) = doc.start_sync(peers).await {
        tracing::error!(%error, "could not start syncing the catalogue");
        return;
    }

    let _ = opened.send(Some(doc.clone()));

    // The peer set is not a one-off, and finding that out cost a day. A
    // document's peers are handed to gossip once, and **a peer that could not
    // be resolved at that moment is never retried** — iroh-docs has no timer
    // for it. At the moment a node opens its catalogue it knows where the core
    // group is and nowhere else, because a follower's address arrives later, by
    // announcement. So the followers named above were named and dropped.
    //
    // Offering the peer again once its address is learned is what closes that,
    // and `start_sync` is the only way to say it: it skips the open if the
    // document is already syncing and takes whatever peers it is given. What it
    // does *not* do is take only the new ones — it dials every peer in the list,
    // which is why what it is handed is kept narrow.
    //
    // All three arms run until shutdown, which only the re-offering one can
    // see: it holds `opened`, so when its receivers go it returns and the
    // others are dropped with it.
    let (sync_again, asked) = mpsc::unbounded_channel();
    let (missing, missed) = mpsc::channel(MISSING_QUEUED);
    let asks = Asks {
        sync_again,
        missing,
    };
    let news = pump.news();
    // A task of its own, which `Catalogue::shutdown` leaves running: it ends
    // when the document's events do, as the router closes the docs engine,
    // and so the reader's last batch has every change the document had
    // (6g-8b2). Nothing to read leaves the reader the content sweep's news.
    if let Some(events) = events {
        tokio::spawn(async move { pump.run(events, &asks).await }.in_current_span());
    }
    tokio::select! {
        () = offer_peers_as_they_are_learned(
            doc.clone(),
            membership.clone(),
            me,
            learned,
            opened,
            directory.clone(),
        ) => {}
        () = sync_again_when_asked(doc.clone(), asked) => {}
        () = fetch_content_nobody_offered(
            doc,
            Fetching { blobs, downloader, news },
            Repairing { membership, me, directory, missed },
        ) => {}
    }
}

/// Syncs once more with each neighbour the pump says may have missed
/// something — see `Pump::may_have_missed_a_write` (C31).
///
/// `start_sync` because it is the only way to ask iroh-docs for a round. It
/// dials the document's remembered peers too, at most five of them, and joins
/// gossip with them, so it is asked for only after this node wrote (C67).
///
/// **Not at once**: see [`SETTLE`].
async fn sync_again_when_asked(doc: Doc, mut asked: mpsc::UnboundedReceiver<EndpointId>) {
    while let Some(peer) = asked.recv().await {
        tracing::debug!(%peer, "syncing again with a neighbour that came up mid-round");
        tokio::time::sleep(SETTLE).await;
        if let Err(error) = doc.start_sync(vec![EndpointAddr::new(peer)]).await {
            tracing::warn!(%error, %peer, "could not sync again with a neighbour");
        }
    }
    // The pump has stopped, which is shutdown; ending here would end the rest.
    std::future::pending::<()>().await;
}

/// How long a round the pump asks for waits after the round before it (C33).
///
/// A round is over on this side before it is over on the other: the side that
/// accepted it still holds it as running for a few tens of milliseconds. A
/// round asked for at once reaches it then, and is refused as `AlreadySyncing`
/// — which iroh-docs reads as the other side dialling us at the same moment,
/// and so leaves its own round with that peer marked running, waiting for a
/// sync that never comes (`iroh-docs-0.101.0` `engine/live.rs:498`). From then
/// on every round between the two is refused, both ways, until one restarts.
/// Measured: `read_model`'s restart test failed one run in seven to twenty
/// with no wait, and passed sixty of sixty with this one.
const SETTLE: Duration = Duration::from_secs(1);

/// How often the document's peers are offered again regardless: the backstop.
///
/// **Ten minutes, and not the way anything normally travels** (phase 4's 4b-6,
/// Ivan's call). Changes travel over gossip and the rounds iroh-docs runs with
/// each new neighbour; a member is offered as soon as its address is heard,
/// and a few at random when the membership changes. This is for the split nothing
/// signals — a group of four that falls into two pairs, each still with a
/// neighbour.
///
/// It was thirty seconds, and that was a cost: an offer is not a local call.
/// iroh-docs dials every peer it is handed — and the ones it remembers — and
/// runs a set reconciliation with each, so a quiet group of N spent
/// N × (N − 1) rounds every interval finding nothing. The round had a second
/// job too: it ended with `PendingContentReady`, which is what made the read
/// model re-read an item whose bytes the content sweep fetched. The sweep now
/// says so itself (`News::content_landed`).
///
/// The longest between two repair rounds, rather than the longest the loop can
/// sit idle — which are the same thing only while every wake-up is a repair,
/// and one of them is not.
const BACKSTOP: Duration = Duration::from_secs(600);

/// How many members, chosen at random, a repair round offers (#282 item 7).
///
/// It offered every member, so each node dialled the whole group every
/// [`BACKSTOP`]: in an idle group of 32, much of a member's 21 kB/s. Three
/// at random still reach every member within a few rounds, as gossip does, and
/// iroh-docs adds the five peers it remembers as useful on top.
const REPAIR_PEERS: usize = 3;

/// The least time between two offers of the document's peers.
///
/// The learned-address signal fires once per member learned, and a node joining
/// a group learns several within a moment of each other. An offer makes
/// iroh-docs dial each peer it is handed, and when two nodes sync at each other
/// one aborts the other's incoming attempt — `AlreadySyncing`, handled there as
/// "do nothing, our outgoing sync is in progress". So an unthrottled burst
/// spends the group's time on handshakes that abort each other, which is worst
/// exactly where it is least affordable: a small, busy machine.
///
/// A floor coalesces the burst without losing it. The signal is a watch, which
/// keeps only its latest value, so what is waiting afterwards is "there was
/// news" — however much news there was.
///
/// Still needed now that a reaction offers only what it learned. It bounds the
/// *arrival* rate, not the size of one offer, and arrivals come in bursts by
/// their nature: a node joining a group of twenty hears about twenty members
/// inside a second.
const LEAST_BETWEEN_OFFERS: Duration = Duration::from_secs(2);

/// Re-offers the document's peers, promptly when there is news and every
/// [`BACKSTOP`] regardless.
///
/// **Two kinds of round, and they want different things.** Hearing where one
/// member is says nothing about the others, so it offers that member alone. A
/// membership change or the idle timer says the set itself may be wrong — the
/// node that introduced two members may have gone — so those offer
/// [`REPAIR_PEERS`] members at random, which is what repairs a stranded
/// document.
///
/// Ends when the node shuts down, which is when `opened`'s receivers go — the
/// same condition that used to hold this task open.
async fn offer_peers_as_they_are_learned(
    doc: Doc,
    mut membership: watch::Receiver<MembershipState>,
    me: MemberId,
    mut learned: watch::Receiver<u64>,
    opened: watch::Sender<Option<Doc>>,
    directory: Directory,
) {
    // Cleared if the directory goes away, which disables that arm rather than
    // stopping: a receiver whose sender is gone reports so immediately and for
    // ever, and selecting on it again would spin.
    let mut still_learning = true;

    let mut known = KnownPeers::default();

    // When the last repair was. The timer arm below is restarted by every other
    // arm, so on its own it measures an *idle* gap — and now that a learned
    // address offers only that address, a group whose members keep moving
    // would push the sweep out for ever and never repair anything. This makes
    // `BACKSTOP` what its own docs say it is: the longest between two repairs,
    // whatever else happens in between.
    let mut last_full = Instant::now();

    loop {
        // Whether this round is a repair or a reaction. The two arms that mean
        // "the set itself may be wrong" — a membership change, and the timer —
        // offer a few at random; learning one address offers that one.
        let mut repair = tokio::select! {
            // Held so the receivers stay open for the life of the node;
            // dropping the sender would make `ready()` return on a catalogue
            // that never opened.
            () = opened.closed() => return,
            heard = learned.changed(), if still_learning => {
                if heard.is_err() {
                    // Nothing fills the directory any more. The timer below
                    // still stands, so this is not a reason to stop.
                    still_learning = false;
                    tracing::debug!("no longer learning addresses; offering on the timer alone");
                }
                false
            }
            changed = membership.changed() => {
                if changed.is_err() {
                    return;
                }
                true
            }
            // Deadline rather than delay: a plain `sleep` is built afresh on
            // every iteration, so any other arm firing just before it came due
            // would push the sweep out by a whole interval, and the bound
            // would be twice what it says.
            () = tokio::time::sleep_until(last_full + BACKSTOP) => true,
        };
        // The deadline above can come due at the same moment as a learned
        // address, and `select!` picks between two ready arms at random. This
        // makes the sweep win that race rather than losing it half the time.
        repair |= last_full.elapsed() >= BACKSTOP;

        let reachable = sync_with(&membership.borrow_and_update().clone(), me, &directory);
        if repair {
            last_full = Instant::now();
        }
        let peers = known.peers_for_round(repair, reachable);

        if peers.is_empty() {
            // Nothing was learned that this document did not already have —
            // somebody else's address changed, or a core node moved and the log
            // is the authority on where those are. An empty offer is not a free
            // one: `start_sync` would still read the remembered peers out of the
            // store and dial them.
            tracing::trace!("nothing new to offer the catalogue");
        } else {
            tracing::debug!(
                repair,
                peers = ?peers.iter().map(|peer| peer.id).collect::<Vec<_>>(),
                "offering the catalogue's peers",
            );
            if let Err(error) = doc.start_sync(peers).await {
                // Not fatal: whatever was already syncing goes on, and the next
                // repair, within `BACKSTOP`, offers again. Not the next address
                // learned — that is a reaction, and these peers are already
                // written down as known.
                tracing::warn!(%error, "could not offer the catalogue's peers again");
            }
        }
        // Unconditional, including after a round that offered nothing. The floor
        // is there to coalesce a burst of arrivals, and a burst is exactly when
        // some of the rounds in it have nothing in them.
        tokio::time::sleep(LEAST_BETWEEN_OFFERS).await;
    }
}

/// Where each member was at the last round, so that learning where *one* member
/// is does not re-offer the rest. `start_sync` is not an add: it dials every
/// peer in the list it is given, new or not, and appends the document's own
/// remembered peers on top — so the cost of an offer follows the size of the
/// group rather than the size of the news.
#[derive(Debug, Default)]
struct KnownPeers(HashMap<EndpointId, EndpointAddr>);

impl KnownPeers {
    /// What a round offers: each peer whose address is new and, on a repair,
    /// [`REPAIR_PEERS`] of the rest at random.
    ///
    /// News goes into a repair too: an address learned while a repair was
    /// pending would otherwise be written down as known without being offered.
    fn peers_for_round(&mut self, repair: bool, reachable: Vec<EndpointAddr>) -> Vec<EndpointAddr> {
        let (news, already_known): (Vec<_>, Vec<_>) = reachable
            .into_iter()
            .partition(|peer| self.0.get(&peer.id) != Some(peer));
        if !repair {
            self.0
                .extend(news.iter().map(|peer| (peer.id, peer.clone())));
            return news;
        }
        // Rebuilt rather than extended, so a member that left and came back
        // is offered again without anything here knowing that it did.
        self.0 = news
            .iter()
            .chain(&already_known)
            .map(|peer| (peer.id, peer.clone()))
            .collect();
        news.into_iter()
            .chain(chosen_at_random(&already_known))
            .collect()
    }
}

/// [`REPAIR_PEERS`] of `peers` at random, or all of them if there are no more.
fn chosen_at_random(peers: &[EndpointAddr]) -> Vec<EndpointAddr> {
    peers
        .choose_multiple(&mut rand::rng(), REPAIR_PEERS)
        .cloned()
        .collect()
}

/// How long between one round of the content sweep and the next: the hashes
/// the pump queued and those waiting to be asked again are looked at.
///
/// **This used to be the only thing pacing the opposite case**, and the comment
/// here claimed that case cost one round of dials every five seconds. Measured,
/// it did not: two nodes holding entries whose bytes neither has produce a
/// round every `5s + K × 1.0s` for K stranded hashes — 6.0 s at one, 10.0 s at
/// five, 25.1 s at twenty. A download that fails against reachable members who
/// simply lack the bytes costs about a second, so [`FETCH_DEADLINE`] never came
/// into it and the loop was paced by how much it had already failed at. Which
/// is the worst shape a backoff can have: the more is stranded, the longer a
/// *newly* stranded entry waits behind it to be asked even once.
///
/// So the pacing is no longer here. It is each hash's own wait, [`Unanswered`],
/// and this is once again what it says it is: how often the round runs.
const FETCH_AGAIN: Duration = Duration::from_secs(5);

/// How long between two reads of the whole document for content not here
/// (6f-3, C3).
///
/// It was every round, and at 2,000 books that was nine tenths of an idle
/// group's CPU: every entry read and every hash asked of the store every five
/// seconds. An entry that arrives without its content is queued by the pump
/// instead, so this is the backstop for what the queue did not hold — a full
/// queue, or content lost after it arrived — and runs at once when the
/// membership changes. Every five minutes, at 100k items, it took 7 % of a
/// core: 21 s a read (6g-8h).
const SWEEP_EVERY: Duration = Duration::from_secs(30 * 60);

/// How many hashes the pump may queue for the sweep before it drops one,
/// which then waits for the next full read (Ivan: a hard cap rather than a
/// set). Half a megabyte at most.
const MISSING_QUEUED: usize = 10_000;

/// The longest a hash nobody could serve waits before it is asked about again.
///
/// A hash that could not be fetched is asked again after [`FETCH_AGAIN`], and
/// after twice as long at each failure, up to this. So a fetch that failed for
/// a moment, against a member a second behind, is retried within seconds; it
/// used to wait the whole five minutes (seen on CI as a node that never
/// projected a book). One nobody can serve still settles at one ask in five
/// minutes.
///
/// **The membership changing asks again at once**, because a member who has
/// just joined is the likeliest holder of bytes nobody here had. The waits
/// cover the other way the answer can arrive — a member who was already present
/// finishing their own download — which nothing tells this node about:
/// `Op::ContentReady` reaches direct neighbours once, which is the very gap
/// this sweep exists to paper over.
const ASK_AGAIN: Duration = Duration::from_secs(300);

/// The longest one download is waited on before the sweep moves past it.
///
/// Not a limit on how long a transfer may take — it is a limit on how long one
/// unreachable hash may hold up every other. Without it a single peer that
/// accepts a connection and then says nothing would stop this loop for good,
/// which would be a worse fault than the one it is here to repair.
const FETCH_DEADLINE: Duration = Duration::from_secs(20);

/// Asks for the content of entries this node holds and was never sent.
///
/// iroh-docs remembers no provider for an entry relayed by gossip, and the
/// `ContentReady` that should rescue it reaches direct neighbours once; without
/// this, such content never arrives. It works only because members announce
/// where they are (P2-15): the downloader is given bare ids.
///
/// Each round looks at what the pump queued and at what is waiting to be asked
/// again; the whole document is read every [`SWEEP_EVERY`] and when the
/// membership changes, the likeliest moment for somebody to have the bytes. A
/// hash that did not arrive waits longer at each failure, up to [`ASK_AGAIN`].
/// What it fetches it tells the read model about, since no `ContentReady`
/// follows (ground truth 12).
async fn fetch_content_nobody_offered(doc: Doc, fetching: Fetching, repairing: Repairing) {
    let Fetching {
        blobs,
        downloader,
        news,
    } = fetching;
    let Repairing {
        mut membership,
        me,
        directory,
        mut missed,
    } = repairing;
    let mut unanswered = Unanswered::default();
    let mut next_sweep = Instant::now();
    loop {
        if !wait_for_the_next_round(&mut membership, &mut unanswered, &mut next_sweep).await {
            tracing::error!("the membership log is gone; stopping the catalogue's repair task");
            return;
        }
        // The peers the document is offered to: a member this node cannot
        // reach cannot serve it content either.
        let providers: Vec<EndpointId> =
            sync_with(&membership.borrow_and_update().clone(), me, &directory)
                .into_iter()
                .map(|peer| peer.id)
                .collect();
        if providers.is_empty() {
            continue;
        }
        let mut looked_for: HashSet<Hash> = unanswered.hashes.keys().copied().collect();
        while let Ok(hash) = missed.try_recv() {
            looked_for.insert(hash);
        }
        if next_sweep <= Instant::now() {
            match content_not_here(&doc, &blobs).await {
                Ok(wanted) => {
                    // What the document wants now, and only that: a retry
                    // or a queued hash for an entry since overwritten is
                    // dropped, so it cannot outlive what it is about.
                    unanswered.hashes.retain(|hash, _| wanted.contains(hash));
                    looked_for = wanted;
                    next_sweep = Instant::now() + SWEEP_EVERY;
                }
                // Tried again next round.
                Err(error) => {
                    tracing::warn!(%error, "could not look for content that has not arrived");
                }
            }
        }
        let round = Instant::now();
        for hash in looked_for {
            if !unanswered.due(&hash, round) {
                continue;
            }
            if is_here(&blobs, hash).await || fetch_one(&downloader, hash, &providers, &news).await
            {
                unanswered.hashes.remove(&hash);
            } else {
                unanswered.failed(hash, Instant::now());
            }
        }
    }
}

/// Whether all of `hash` is in the store; a store that cannot say is taken to
/// lack it, so it is asked for.
async fn is_here(blobs: &BlobStore, hash: Hash) -> bool {
    matches!(
        blobs.blobs().status(hash).await,
        Ok(BlobStatus::Complete { .. })
    )
}

/// The hashes asked about that did not arrive, and when each may be asked
/// about again.
#[derive(Debug, Default)]
struct Unanswered {
    hashes: HashMap<Hash, Retry>,
}

/// When a hash may be asked about again, and how long it was made to wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Retry {
    at: Instant,
    waited: Duration,
}

impl Unanswered {
    /// Whether `hash` may be asked about at `now`: never asked, or waited out.
    fn due(&self, hash: &Hash, now: Instant) -> bool {
        self.hashes.get(hash).is_none_or(|retry| retry.at <= now)
    }

    /// `hash` did not arrive at `now`: it waits [`FETCH_AGAIN`] the first
    /// time, twice as long as before after that, and never more than
    /// [`ASK_AGAIN`].
    fn failed(&mut self, hash: Hash, now: Instant) {
        let waited = self
            .hashes
            .get(&hash)
            .map_or(FETCH_AGAIN, |retry| (retry.waited * 2).min(ASK_AGAIN));
        self.hashes.insert(
            hash,
            Retry {
                at: now + waited,
                waited,
            },
        );
    }

    /// Every hash may be asked about at once again.
    fn forget_all(&mut self) {
        self.hashes.clear();
    }
}

/// Waits [`FETCH_AGAIN`]; whenever the membership changes meanwhile, every
/// hash's wait is forgotten and the next round reads the whole document.
/// `false` once the membership log is gone. A deadline rather than a fresh
/// sleep, so a group whose membership keeps changing cannot hold the round
/// off for ever.
async fn wait_for_the_next_round(
    membership: &mut watch::Receiver<MembershipState>,
    unanswered: &mut Unanswered,
    next_sweep: &mut Instant,
) -> bool {
    let next_round = Instant::now() + FETCH_AGAIN;
    loop {
        tokio::select! {
            () = tokio::time::sleep_until(next_round) => return true,
            changed = membership.changed() => {
                if changed.is_err() {
                    return false;
                }
                tracing::debug!("the group changed; asking again for content that is missing");
                unanswered.forget_all();
                *next_sweep = Instant::now();
            }
        }
    }
}

/// Fetches one hash from `providers`, in a random order so that a group
/// repairing together does not all ask the same member. One at a time, and for
/// at most [`FETCH_DEADLINE`]: one peer that never answers must not hold up
/// every other hash.
///
/// Whether it arrived.
async fn fetch_one(
    downloader: &Downloader,
    hash: Hash,
    providers: &[EndpointId],
    news: &News,
) -> bool {
    let asked = tokio::time::timeout(
        FETCH_DEADLINE,
        downloader.download(HashAndFormat::raw(hash), Shuffled::new(providers.to_vec())),
    )
    .await;
    match asked {
        Ok(Ok(())) => {
            tracing::debug!(%hash, "fetched content nobody offered");
            news.content_landed(ContentHash::from_bytes(*hash.as_bytes()));
            true
        }
        // Ordinary rather than alarming: nobody reachable has it yet. Asked
        // again after a wait.
        Ok(Err(error)) => {
            tracing::debug!(%hash, %error, "no member had this content");
            false
        }
        // An entry's value is small, so this is a member that holds it but
        // does not send it, which is not ordinary: a download pool that hung did this for 80 minutes with
        // nothing at `info` (6g-8g1). Asked again after a wait.
        Err(_) => {
            tracing::warn!(%hash, "gave up waiting for this content for now");
            false
        }
    }
}

/// The hashes of entries this node holds whose bytes are not in its store.
///
/// A set rather than a list because the caller's first use of it is a
/// membership test — pruning what it has already asked about down to what is
/// still wanted — and a list would make that quadratic in the size of the
/// document.
///
/// Read from the document every time rather than remembered, so nothing has to
/// stay in step with it: an entry that arrived while this was not looking is
/// found on the next sweep, and one whose content landed drops out by itself.
///
/// Entries of zero length are skipped. Their hash is the hash of no bytes,
/// which every store can answer for without asking anybody — and a deletion
/// looks exactly like one, so asking for it would dial the group on behalf of
/// an entry that has no content by design.
async fn content_not_here(doc: &Doc, blobs: &BlobStore) -> Result<HashSet<Hash>> {
    let entries = doc
        .get_many(Query::all())
        .await
        .map_err(SyncError::docs("read from"))?;
    tokio::pin!(entries);

    let mut wanted = HashSet::new();
    while let Some(entry) = entries.next().await {
        let entry = entry.map_err(SyncError::docs("read from"))?;
        let hash = entry.content_hash();
        if entry.content_len() == 0 || wanted.contains(&hash) {
            continue;
        }
        let status = blobs
            .blobs()
            .status(hash)
            .await
            .map_err(SyncError::content(
                "asked whether an entry's content is here",
            ))?;
        if !matches!(status, BlobStatus::Complete { .. }) {
            wanted.insert(hash);
        }
    }
    Ok(wanted)
}

/// Every author's entries under a key or a key prefix, in key order.
///
/// A flat query sorts by author unless told otherwise, and iroh-docs answers
/// one that names no author by scanning the whole document (iroh-docs 0.101
/// `store/fs/query.rs:53`): reading one item cost as much as reading the
/// catalogue, and a replay grew with its square. In key order the same query
/// is a range of the key index. No reader depends on the order.
fn every_author_by_key() -> QueryBuilder<FlatQuery> {
    Query::all().sort_by(SortBy::KeyAuthor, SortDirection::Asc)
}

/// The members to start syncing with: everyone this node can actually reach.
///
/// The whole membership rather than the core group, because the core group is
/// not the shape of the catalogue: what one follower writes has to reach
/// another, and it used to do so only by passing through a core node. Handing
/// the document every member is what lets two followers find each other, and
/// what keeps them in touch when the node that introduced them goes away.
///
/// **But only members there is an address for**, which is the part that had to
/// be learned. iroh-docs will accept a peer named by id alone — it does that
/// with its own remembered peers — and passing one costs a dial that cannot
/// succeed, a gossip join that cannot complete, and the retries under both. At
/// the moment a node opens its catalogue that is *every* follower, since
/// addresses arrive by announcement afterwards. Handing them over anyway made
/// the group slower to converge at exactly the moment it had the most to do,
/// which showed up as a test that passed alone and failed on a loaded
/// two-core machine.
///
/// So the set grows instead: the core group at first, because the log carries
/// their addresses, and every other member as its address is heard. That is
/// what [`offer_peers_as_they_are_learned`] is for. The rule itself is
/// consensus's [`reachable`], since the membership topic has to follow it too.
fn sync_with(
    membership: &MembershipState,
    me: MemberId,
    directory: &Directory,
) -> Vec<EndpointAddr> {
    reachable(membership, me, directory)
        .filter_map(|(member, addr)| addr.to_endpoint_addr(member).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peers(count: usize) -> Vec<EndpointAddr> {
        (0..count)
            .map(|_| EndpointAddr::new(SecretKey::generate().public()))
            .collect()
    }

    /// A repair offers three different members, and over enough rounds every
    /// member is among them.
    #[test]
    fn a_repair_offers_three_members_at_random() {
        let group = peers(10);
        let mut ever_chosen = HashSet::new();
        for _ in 0..200 {
            let chosen = chosen_at_random(&group);
            let ids: HashSet<_> = chosen.iter().map(|peer| peer.id).collect();
            assert_eq!(ids.len(), 3, "three, and no one twice");
            assert!(chosen.iter().all(|peer| group.contains(peer)));
            ever_chosen.extend(ids);
        }
        assert_eq!(ever_chosen.len(), group.len());
    }

    /// `peer` at another address.
    fn moved(peer: &EndpointAddr) -> EndpointAddr {
        EndpointAddr::new(peer.id).with_ip_addr("127.0.0.1:4433".parse().expect("an address"))
    }

    /// Every address is offered once as it is learned; after that a repair
    /// offers three, and a reaction only an address that is new.
    #[test]
    fn a_reaction_offers_only_news_and_a_repair_three() {
        let group = peers(10);
        let mut known = KnownPeers::default();
        assert_eq!(known.peers_for_round(false, group.clone()), group);
        assert!(known.peers_for_round(false, group.clone()).is_empty());
        assert_eq!(known.peers_for_round(true, group.clone()).len(), 3);

        let mut now = group.clone();
        now[0] = moved(&group[0]);
        assert_eq!(known.peers_for_round(false, now), [moved(&group[0])]);
    }

    /// An address that changed before a repair is offered by it, whether or
    /// not it is among the three drawn (Codex on #301).
    #[test]
    fn a_repair_offers_news_beside_its_three() {
        let group = peers(10);
        let mut known = KnownPeers::default();
        known.peers_for_round(false, group.clone());

        let mut now = group.clone();
        now[0] = moved(&group[0]);
        let offered = known.peers_for_round(true, now);
        assert_eq!(offered.len(), 4, "the news and three others");
        assert!(offered.contains(&moved(&group[0])));
        assert!(!offered.contains(&group[0]), "where it was is not offered");
    }

    #[test]
    fn a_repair_in_a_small_group_offers_everyone() {
        let group = peers(2);
        let chosen: HashSet<_> = chosen_at_random(&group).into_iter().collect();
        assert_eq!(chosen, group.into_iter().collect());
    }

    /// A hash that keeps failing is asked again after 5 s, then 10 s, 20 s, …,
    /// never more than five minutes apart; a membership change asks at once.
    #[test]
    fn an_unanswered_hash_waits_longer_each_time_up_to_ask_again() {
        let hash = Hash::from_bytes([1; 32]);
        let start = Instant::now();
        let mut unanswered = Unanswered::default();
        assert!(unanswered.due(&hash, start), "never asked, so asked now");

        let mut now = start;
        let mut waits = Vec::new();
        for _ in 0..8 {
            unanswered.failed(hash, now);
            let retry = unanswered.hashes[&hash];
            assert!(!unanswered.due(&hash, retry.at - Duration::from_millis(1)));
            assert!(unanswered.due(&hash, retry.at));
            waits.push(retry.waited.as_secs());
            now = retry.at;
        }
        assert_eq!(waits, [5, 10, 20, 40, 80, 160, 300, 300]);

        unanswered.forget_all();
        assert!(unanswered.due(&hash, now));
    }

    /// The queries that read every author's entries under a key ask for key
    /// order: in author order iroh-docs scans the whole document for each.
    #[test]
    fn every_author_by_key_asks_for_key_order() {
        let query: Query = every_author_by_key().key_exact(b"some key").build();
        assert!(
            format!("{query:?}").contains("KeyAuthor"),
            "a whole-document scan per read: {query:?}"
        );
    }
}
