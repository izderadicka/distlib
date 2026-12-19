//! Everything a running node is made of, and the order it comes apart in.
//!
//! Until phase 2 the consensus node built its own router, because the only
//! other protocol in the process was ping and P1-11 had established that
//! `distlib-net` could not serve `distlib/raft/0`. That stops working here.
//! `iroh-docs` must be handed the same [`Gossip`] the memberlog announces on,
//! and docs, blobs and gossip must all be accepted on one router — so one
//! thing above consensus has to own the endpoint, the gossip and the router,
//! and hand each subsystem what it needs.
//!
//! This is that thing. It lives in the binary's crate rather than a new one
//! because everything it assembles already depends on the crates below it, and
//! a crate above `distlib-consensus` that consensus's own tests could not use
//! would have bought nothing.

use std::{
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::{Context as _, Result};
use distlib_api::{tasks::Tasks, uploads::Uploads};
use distlib_consensus::{MembershipNode, MembershipState, PROTOCOL_MAX, announce_protocol_support};
use distlib_core::{
    Config, ContentHash, DataDir, Event, MemberId, NodeAddr, TransferConfig, identity::member_id,
};
use distlib_custody::{
    COVERAGE_EVERY, CheckSources, Checks, Coverage, CoverageSources, Custody, CustodySources,
    DamageRecord, FreeSpace, PinManager, PinSources, PledgedOnly, ProbeSources, Probes,
    RepairSources, Repairs, Storage, StorageSources, withhold_recorded_damage,
};
use distlib_net::{
    AllowlistHooks, Blobs, BytePacer, NetError, Transport, allowlist, blobs::serving_events,
    build_endpoint,
};
use distlib_store::{Projection, SearchIndex, Store};
use distlib_sync::{
    Availability, COLLECTION_STOPPED_AFTER_INTERVALS, Catalogue, CatalogueProtection,
    CatalogueStorage, Sources, SyncError,
};
use iroh::{Endpoint, SecretKey, protocol::Router};
use iroh_blobs::{
    provider::events::EventSender,
    store::{
        GcConfig, ProtectCb,
        fs::{FsStore, options::Options},
    },
};
use tokio::{
    sync::{broadcast, mpsc, watch},
    task::JoinHandle,
};
use tracing::Instrument as _;

/// A node and the transport it is served on.
///
/// Holds the router so that dropping the runtime does not leave iroh
/// complaining about an endpoint nobody closed — see [`Self::shutdown`], which
/// is the way to stop one.
pub struct Runtime {
    node: Arc<MembershipNode>,
    /// Says in the log which group protocols this build speaks (5d-7).
    protocol_support: JoinHandle<()>,
    catalogue: Catalogue,
    /// The heartbeat, and who else is online.
    availability: Availability,
    /// Media in and out of the same store the catalogue hands iroh-docs and
    /// `BlobsProtocol` serves from — so what `library.download` fetches is
    /// held, and served, by this node from the moment the fetch returns.
    ///
    /// Built once and kept because it owns a connection pool; see
    /// [`Blobs`]'s own doc comment.
    blobs: Blobs,
    store: Store,
    search: SearchIndex,
    /// Held rather than detached: dropping it stops the task, so a runtime
    /// that goes away does not leave one writing to a database nobody reads.
    projection: Projection,
    /// Custody, the pin manager, the storage limit and coverage.
    keeping: Keeping,
    /// Sets the transfer limits once the group is known, each raised to the
    /// group's minimum; none without a limit.
    transfer_limits: Option<JoinHandle<()>>,
    /// When the last garbage collection pass began; `None` before the first.
    collections: watch::Receiver<Option<SystemTime>>,
    upkeep: StorageUpkeep,
    store_watch: StoreWatch,
    /// The downloads this node runs, and the bus that it and every other
    /// producer publish to — what this node tells whoever is watching it.
    /// Made here, by the thing that assembles the producers, so that each is
    /// handed a clone rather than reaching the bus through another's API.
    tasks: Tasks,
    /// `[library] download_dir`, resolved against the data directory.
    downloads: PathBuf,
    uploads: HeldUploads,
    router: Router,
}

impl Runtime {
    /// Binds the endpoint, starts consensus on it, and serves what it asks for.
    ///
    /// The order is forced and worth naming, because three of the four steps
    /// cannot move. The endpoint comes first because everything else is built
    /// on it; gossip before the node, because the node announces on it; the
    /// router last, because it needs the handlers and the node is what says
    /// which. Only the ALPNs the endpoint advertises are declared out of
    /// order — they have to be, since the endpoint exists before any handler
    /// does. That is the gap [`MembershipNode::protocols`] is tested against.
    #[expect(
        clippy::too_many_lines,
        reason = "the order of the steps is what this documents; each says why it comes where it does"
    )]
    pub async fn start(secret: &SecretKey, config: &Config, data_dir: &DataDir) -> Result<Self> {
        // `init` has usually done this, and `run` refuses a directory with no
        // identity in it — but a caller that starts a node from a key it holds
        // (a test, an embedder) has no reason to have created it first.
        data_dir.create()?;
        let (transport, node) = start_consensus(secret, config, data_dir).await?;

        // Content, and the catalogue that refers to it. The store comes first
        // because iroh-docs cannot be built without one: an entry's value is a
        // blob. Both are handed the transport the node already has — one
        // endpoint, one gossip, whatever the process grows next.
        let (protect, protected_by_catalogue) = CatalogueProtection::new(gc_interval(config));
        let (blobs, collections) = open_blobs(config, data_dir, protected_by_catalogue).await?;
        // One store, two users of it, and the sharing is the point rather
        // than an economy: `library.download` fetching a media blob has to
        // land it in the very store `Catalogue::protocols`' `BlobsProtocol`
        // answers from, or a node would download a file and still not be a
        // provider of it.
        let media = Blobs::new(&blobs, &transport.endpoint).with_files_in(&data_dir.blobs_dir());
        let (upload_pacer, transfer_limits) =
            limit_transfers(&config.transfer, &media, node.subscribe());
        // The read model before the catalogue it derives from: serving asks it.
        let (store, search) = open_read_model(data_dir).await?;
        let (serving_events, served) = serving_pledged_members(upload_pacer, &node, &store);
        let catalogue = Catalogue::start(
            transport.clone(),
            CatalogueStorage {
                blobs: (*blobs).clone(),
                documents: Some(data_dir.docs_dir()),
                protect: Some(protect),
                serving_events: Some(serving_events),
            },
            secret,
            node.subscribe(),
        )
        .await
        .context("could not start the catalogue")?;
        // The event bus, before anything that publishes into it.
        let tasks = Tasks::new(distlib_api::events::bus());
        // Before the heartbeat: a copy found damaged before a restart is not
        // announced again (#280).
        let damage = DamageRecord::load(data_dir.damaged_file());
        withhold_recorded_damage(&damage, &store, catalogue.holdings()).await;
        // On the same swarm, one topic the whole group shares, apart from the
        // membership and catalogue topics. It beats once this node knows its
        // group and where it is, and both arrive from the node.
        let availability = Availability::start(
            &transport,
            secret,
            Sources {
                membership: node.subscribe(),
                own_address: node.own_address(),
                holdings: catalogue.holdings().clone(),
            },
            Duration::from_secs(u64::from(config.availability.beat_interval_secs.get())),
            tasks.events().clone(),
        );

        // What fills the read model: after the catalogue, and before the
        // router so it watches before any peer sends changes — it replays the
        // document either way, but subscribing late is more work.
        let upkeep =
            StorageUpkeep::start(&store, &media, served, &collections, gc_interval(config));
        let store_watch = StoreWatch::start(&media, &catalogue);
        let uploads = open_uploads(config, data_dir).await?;
        let projection = Projection::start(
            catalogue.clone(),
            store.clone(),
            search.clone(),
            node.subscribe(),
            tasks.events().clone(),
        );
        // After the projection, whose read model and events custody follows.
        let keeping = start_keeping(
            member_id(secret),
            &CustodyInputs {
                node: &node,
                store: &store,
                projection: &projection,
                catalogue: &catalogue,
                availability: &availability,
                blobs: &media,
                events: tasks.events(),
                config,
                data_dir,
                damage: &damage,
            },
        );

        // Nothing is answered until here: the endpoint has been advertising
        // these ALPNs since it bound, and a peer arriving in the window
        // between gets no handler. That window is as short as the node's own
        // startup and is why `alpns` exists at all rather than being derived
        // from the handlers.
        let router = serve_protocols(transport.endpoint.clone(), &node, &catalogue);

        Ok(Self {
            protocol_support: spawn_protocol_support(&node, secret),
            node,
            catalogue,
            availability,
            blobs: media,
            store,
            search,
            projection,
            keeping,
            transfer_limits,
            collections,
            upkeep,
            store_watch,
            tasks,
            // `join` keeps an absolute path as it is.
            downloads: data_dir.root().join(&config.library.download_dir),
            uploads,
            router,
        })
    }

    /// The consensus node, for the API and the commands that drive it.
    pub fn node(&self) -> &Arc<MembershipNode> {
        &self.node
    }

    /// The group's catalogue.
    pub fn catalogue(&self) -> &Catalogue {
        &self.catalogue
    }

    /// The heartbeat, and who else is online.
    pub fn availability(&self) -> &Availability {
        &self.availability
    }

    /// Media transfer: what `library.download` fetches and exports with.
    pub fn blobs(&self) -> &Blobs {
        &self.blobs
    }

    /// The read model: what every query in §7.1 is answered from.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// The search index: what `library.search` ranks against.
    pub fn search(&self) -> &SearchIndex {
        &self.search
    }

    /// The task keeping the read model in step — `admin.reindex` drives it.
    pub fn projection(&self) -> &Projection {
        &self.projection
    }

    /// Which items this node keeps for the group.
    pub fn custody(&self) -> &Custody {
        &self.keeping.custody
    }

    /// How much of what this node holds each other custodian announces.
    pub fn coverage(&self) -> &Coverage {
        &self.keeping.coverage
    }

    /// This node's probes of the others obliged to hold what it holds.
    pub fn probes(&self) -> &Probes {
        &self.keeping.probes
    }

    /// What reads back the copies this node keeps.
    pub fn checks(&self) -> &Checks {
        &self.keeping.checks
    }

    /// What puts right a copy this node found damaged.
    pub fn repairs(&self) -> &Repairs {
        &self.keeping.repairs
    }

    /// What keeps this node's custody in its blob store.
    pub fn pins(&self) -> &PinManager {
        &self.keeping.pins
    }

    /// When the last garbage collection pass began; `None` before the first.
    pub fn collections(&self) -> watch::Receiver<Option<SystemTime>> {
        self.collections.clone()
    }

    /// The storage limit, and the cache's eviction to stay within it.
    /// Resolves once a store the node cannot run without has stopped
    /// answering for good; never, while they answer.
    pub async fn store_failed(&self) -> Arc<StoreFailed> {
        let mut failed = self.store_watch.failed.clone();
        match failed.wait_for(Option::is_some).await {
            Ok(failure) => Arc::clone(failure.as_ref().expect("waited for a failure")),
            // The watch was stopped, the runtime shut down.
            Err(_) => std::future::pending().await,
        }
    }

    pub fn storage(&self) -> &Storage {
        &self.keeping.storage
    }

    /// The event bus: what the projection publishes into, and what the local
    /// API streams to its watchers.
    pub fn events(&self) -> &broadcast::Sender<Event> {
        self.tasks.events()
    }

    /// The downloads this node is running or has run, for the API.
    pub fn tasks(&self) -> &Tasks {
        &self.tasks
    }

    /// Where the web UI's uploads wait for `library.add`.
    pub fn uploads(&self) -> &Uploads {
        &self.uploads.uploads
    }

    /// Where a download asked for without a destination is written.
    pub fn downloads(&self) -> &Path {
        &self.downloads
    }

    /// The endpoint everything in this process is served on.
    pub fn endpoint(&self) -> &Endpoint {
        self.router.endpoint()
    }

    /// Stops what runs on the node, says goodbye, closes the connections, then
    /// stops the rest.
    ///
    /// In this order: the tasks, everything that watches the membership among
    /// them; consensus; the heartbeat's goodbye and, at once after it, the
    /// endpoint's connections (P4-2); the rest of the node; and last the
    /// search index and the router, which shuts down its protocol handlers.
    /// Each step says below why it comes where it does.
    pub async fn shutdown(&self) {
        // **The tasks first, before the node**: those that watch the
        // membership take its end for a failure, and say so as an error. None
        // needs the network to stop.
        self.protocol_support.abort();
        // Before the catalogue, because it reads from it: a projection left
        // running against a closing document logs failures about a shutdown.
        // Asked rather than stopped, so that what it has not projected is
        // kept for the next start, which then need not replay (6g-8b2).
        self.projection.stop();
        self.keeping.coverage.shutdown();
        self.keeping.probes.shutdown();
        self.keeping.checks.shutdown();
        self.keeping.repairs.shutdown();
        self.keeping.pins.shutdown();
        self.keeping.custody.shutdown();
        if let Some(transfer_limits) = &self.transfer_limits {
            transfer_limits.abort();
        }
        // Before the router closes the blob store, which stops collection,
        // and the stores stop answering.
        self.upkeep.stop();
        self.store_watch.task.abort();
        self.uploads.expiry.abort();
        // **Then consensus, before the endpoint closes**: closing it takes
        // seconds, and Raft, left running, dials its peers through it and logs
        // every failure (5c-5b2).
        self.node.stop_consensus().await;
        // **The heartbeat's goodbye**, while there is still an endpoint to
        // carry it: the group then counts this node offline at once, not a
        // TTL later (D4). It is a goodbye on one gossip topic, and a peer
        // hearing it drops this node from *all* its topics' bookkeeping
        // without telling the others, so the catalogue's topic keeps a
        // neighbour that is gone until it next tries to send to it, about a
        // minute later — unless the connection closes before then. So **the
        // connections straight after**, with nothing slow between (P4-2): a
        // closed connection is reported to every topic at once.
        self.availability.leave().await;
        self.router.endpoint().close().await;
        // Only this subsystem's own task. The engines under it are protocol
        // handlers, and the router shuts those down itself — including the
        // blob store, which `BlobsProtocol::shutdown` closes.
        self.catalogue.shutdown();
        // Its gossip last: the membership topic, left to say goodbye on its
        // own, would be the same one-topic goodbye as the heartbeat's.
        self.node.shutdown().await;
        // The router has closed the documents, so the catalogue's changes have
        // ended and the projection keeps what it had not projected.
        if let Err(error) = self.router.shutdown().await {
            tracing::warn!(%error, "router did not shut down cleanly");
        }
        self.projection.stopped(PROJECTION_STOPS_WITHIN).await;
        // Explicit: tantivy's `IndexWriter` holds a lockfile for as long as it
        // is alive, and its own `Drop` does not wait for its merge thread to
        // actually exit — only `wait_merging_threads` does that, and `close`
        // is what calls it. A restart in this same process, which reopens
        // `index_dir()` right after this returns, is exactly what needs that
        // lock gone rather than merely on its way out.
        if let Err(error) = self.search.close().await {
            tracing::warn!(%error, "search index did not close cleanly");
        }
    }
}

/// How long a shutdown waits for the read model to keep what it has not
/// projected; past it, the next start replays (6g-8b2).
const PROJECTION_STOPS_WITHIN: Duration = Duration::from_secs(10);

/// Says in the log which group protocols this build speaks, for as long as
/// the node runs (5d-7).
fn spawn_protocol_support(node: &Arc<MembershipNode>, secret: &SecretKey) -> JoinHandle<()> {
    let (node, secret) = (Arc::clone(node), secret.clone());
    tokio::spawn(async move { announce_protocol_support(&node, &secret, PROTOCOL_MAX).await })
}

/// Every ALPN this process serves.
///
/// One declaration, used to bind the endpoint, because the endpoint exists
/// before any handler does and must already offer what the router will later
/// accept: an endpoint that negotiates a protocol nothing handles accepts the
/// connection and then refuses every stream (P1-11).
///
/// A subsystem therefore says what it serves twice — here, and through its own
/// `protocols()` — and the two are kept in step by being compared. **Adding a
/// subsystem means three places**: this list, the router below, and the
/// agreement test that would otherwise not know to look.
pub fn alpns() -> Vec<Vec<u8>> {
    distlib_consensus::alpns()
        .into_iter()
        .chain(distlib_sync::alpns())
        .collect()
}

/// Binds the endpoint and starts consensus on it, with the gossip both share.
async fn start_consensus(
    secret: &SecretKey,
    config: &Config,
    data_dir: &DataDir,
) -> Result<(Transport, Arc<MembershipNode>)> {
    let me = member_id(secret);
    // The bootstrap seed, and the last time configuration has anything to say
    // about who this node talks to. Once `GroupFounded` is applied the node
    // replaces it with the log's membership and never reads it again.
    let (writer, allowed) = allowlist(me, config.consensus.core.iter().map(|core| core.member));
    let hooks = AllowlistHooks::new(allowed);

    // What this node serves is the same on every node since 2.3-2: whether it
    // *answers* consensus is decided per connection by whether it has a Raft,
    // because a router's protocols are fixed when it spawns and a follower that
    // may be promoted has to be listening first.
    let endpoint = build_endpoint(secret.clone(), &config.net, hooks.clone(), alpns()).await?;

    tracing::info!(member = %me, "node started");
    for addr in endpoint.bound_sockets() {
        tracing::info!(%addr, "listening");
    }

    // One gossip for the process, shared by the memberlog and iroh-docs: two
    // would mean two swarms over one endpoint, and a topic joined on one is
    // invisible to the other.
    let swarm = distlib_net::spawn_gossip(&endpoint);

    // `Transport::new` installs the directory on the endpoint, so the thing
    // consensus fills and the thing iroh resolves against cannot be two
    // different objects.
    let transport =
        Transport::new(endpoint, swarm).context("could not install the address directory")?;
    let node = MembershipNode::start(
        transport.clone(),
        hooks,
        writer,
        data_dir.root(),
        core_group(config),
    )
    // Names the node on every line consensus logs: a test runs several nodes
    // in one process.
    .instrument(tracing::debug_span!(parent: None, "consensus", me = %me.fmt_short()))
    .await
    .context("could not start consensus")?;
    Ok((transport, Arc::new(node)))
}

/// The blob store, collecting every `[storage] gc_interval_secs` what neither
/// a tag nor `protected` keeps.
///
/// `protected` is the documents' half of the collection: every blob a
/// catalogue entry references. A pass whose callback cannot answer is
/// skipped, not run without it.
/// What custody, and the pin manager keeping it, are computed from.
struct CustodyInputs<'a> {
    node: &'a MembershipNode,
    store: &'a Store,
    projection: &'a Projection,
    catalogue: &'a Catalogue,
    availability: &'a Availability,
    blobs: &'a Blobs,
    events: &'a broadcast::Sender<Event>,
    /// For the storage limit and free space, the fetches at once, and the
    /// beat interval.
    config: &'a Config,
    /// Where the checks of kept copies save how far they have got.
    data_dir: &'a DataDir,
    /// The damaged copies recorded, withheld already, to repair.
    damage: &'a DamageRecord,
}

/// What keeps this node's custody: working it out, keeping it within the
/// storage limit, and watching its co-custodians keep theirs.
struct Keeping {
    /// Which items this node keeps for the group.
    custody: Custody,
    /// How much of what this node holds each other custodian announces.
    coverage: Coverage,
    /// Whether they hold it, a chunk at a time.
    probes: Probes,
    /// Damaged copies put right from the others.
    repairs: Repairs,
    /// Kept copies read back, a damaged one handed to `repairs`.
    checks: Checks,
    pins: PinManager,
    /// `[storage] limit_bytes`, and the cache's eviction to stay within it.
    storage: Storage,
}

/// The blobs protocol's events: each request judged by the requester's pledge
/// (phase 5's 5b-5b), each blob served paced by `pacer` and told.
fn serving_pledged_members(
    pacer: Option<Arc<BytePacer>>,
    node: &MembershipNode,
    store: &Store,
) -> (EventSender, mpsc::Receiver<ContentHash>) {
    serving_events(pacer, PledgedOnly::new(node.subscribe(), store.clone()))
}

/// Answers every protocol this node speaks: consensus's and the catalogue's.
fn serve_protocols(endpoint: Endpoint, node: &MembershipNode, catalogue: &Catalogue) -> Router {
    let protocols = node
        .protocols()
        .into_iter()
        .chain(catalogue.protocols())
        .collect();
    distlib_net::serve(endpoint, protocols)
}

/// The read model and its search index, from where `data_dir` keeps them.
async fn open_read_model(data_dir: &DataDir) -> Result<(Store, SearchIndex)> {
    let store = Store::open(Some(data_dir.db_dir()))
        .await
        .with_context(|| format!("could not open {}", data_dir.db_dir().display()))?;
    let search = SearchIndex::open(Some(data_dir.index_dir()))
        .await
        .with_context(|| format!("could not open {}", data_dir.index_dir().display()))?;
    Ok((store, search))
}

/// One of `[transfer]`'s limits, and the pacer that holds this node to it.
struct TransferLimit {
    key: &'static str,
    limit: NonZeroU64,
    pacer: Arc<BytePacer>,
}

/// Paces this node's downloads and uploads to `transfer`'s limits. Returns
/// the pacer for what the catalogue serves, and the task that sets the
/// limits.
fn limit_transfers(
    transfer: &TransferConfig,
    media: &Blobs,
    membership: watch::Receiver<MembershipState>,
) -> (Option<Arc<BytePacer>>, Option<JoinHandle<()>>) {
    let download = transfer.max_download_rate.map(|limit| TransferLimit {
        key: "max_download_rate",
        limit,
        pacer: Arc::clone(media.download_pacer()),
    });
    let upload = transfer.max_upload_rate.map(|limit| TransferLimit {
        key: "max_upload_rate",
        limit,
        pacer: Arc::new(BytePacer::new(None)),
    });
    let upload_pacer = upload.as_ref().map(|upload| Arc::clone(&upload.pacer));
    let limits = [download, upload].into_iter().flatten().collect();
    (
        upload_pacer,
        set_once_the_group_is_known(limits, membership),
    )
}

/// Sets each of `limits`, raised to the group's `min_transfer_rate`, once the
/// group is known: until then its settings are only the defaults, and a node
/// moves no media before it knows its group. They never change after
/// founding, so the task ends there. None without a limit.
fn set_once_the_group_is_known(
    limits: Vec<TransferLimit>,
    mut membership: watch::Receiver<MembershipState>,
) -> Option<JoinHandle<()>> {
    if limits.is_empty() {
        return None;
    }
    Some(tokio::spawn(async move {
        let Ok(state) = membership
            .wait_for(|state| state.group_id().is_some())
            .await
        else {
            return;
        };
        for TransferLimit { key, limit, pacer } in limits {
            let raised = state.settings().at_least_the_minimum(limit);
            if raised != limit {
                tracing::warn!(key, %limit, %raised, "a transfer limit is below the group's min_transfer_rate; raised to it");
            }
            pacer.set_rate(Some(raised));
        }
    }))
}

/// Starts following `me`'s custody, and keeping it in the blob store within
/// the storage limit.
fn start_keeping(me: MemberId, inputs: &CustodyInputs<'_>) -> Keeping {
    // Names the node on every line custody's tasks log, which they inherit
    // from here: a test runs several nodes in one process.
    let _custody = tracing::debug_span!(parent: None, "custody", me = %me.fmt_short()).entered();
    let storage = Storage::new(
        inputs.config.storage.limit_bytes,
        FreeSpace {
            dir: inputs.data_dir.blobs_dir(),
            min_free: inputs.config.storage.min_free_percent,
        },
        StorageSources {
            me,
            blobs: inputs.blobs.clone(),
            store: inputs.store.clone(),
            holdings: inputs.catalogue.holdings().clone(),
            availability: inputs.availability.clone(),
            membership: inputs.node.subscribe(),
        },
    );
    let custody = Custody::start(
        me,
        CustodySources {
            membership: inputs.node.subscribe(),
            store: inputs.store.clone(),
            events: inputs.events.subscribe(),
            replays: inputs.projection.replays(),
        },
    );
    let pins = PinManager::start(
        me,
        &custody,
        PinSources {
            membership: inputs.node.subscribe(),
            store: inputs.store.clone(),
            blobs: inputs.blobs.clone(),
            availability: inputs.availability.clone(),
            holdings: inputs.catalogue.holdings().clone(),
            events: inputs.events.subscribe(),
            storage: storage.clone(),
            catalogue: inputs.catalogue.clone(),
            upgrade_required: inputs.node.subscribe_upgrade_required(),
        },
        inputs.config.transfer.max_fetches,
    );
    let coverage = Coverage::start(
        CoverageSources {
            custody: custody.clone(),
            membership: inputs.node.subscribe(),
            store: inputs.store.clone(),
            availability: inputs.availability.clone(),
            holdings: inputs.catalogue.holdings().clone(),
        },
        coverage_every(inputs.config),
    );
    let probes = Probes::start(ProbeSources {
        me,
        custody: custody.clone(),
        coverage: coverage.clone(),
        membership: inputs.node.subscribe(),
        store: inputs.store.clone(),
        blobs: inputs.blobs.clone(),
        availability: inputs.availability.clone(),
        holdings: inputs.catalogue.holdings().clone(),
        catalogue: inputs.catalogue.clone(),
    });
    let (repairs, checks) = start_repairs(me, inputs, &storage);
    Keeping {
        custody,
        coverage,
        probes,
        repairs,
        checks,
        pins,
        storage,
    }
}

/// What puts this node's damaged copies right, and what reads its kept
/// copies back to find them.
fn start_repairs(me: MemberId, inputs: &CustodyInputs<'_>, storage: &Storage) -> (Repairs, Checks) {
    let repairs = Repairs::start(RepairSources {
        me,
        membership: inputs.node.subscribe(),
        store: inputs.store.clone(),
        blobs: inputs.blobs.clone(),
        availability: inputs.availability.clone(),
        holdings: inputs.catalogue.holdings().clone(),
        storage: storage.clone(),
        damage: inputs.damage.clone(),
    });
    let checks = Checks::start(CheckSources {
        blobs: inputs.blobs.clone(),
        repairs: repairs.clone(),
        progress_file: inputs.data_dir.checks_file(),
        percent_per_week: inputs.config.storage.check_percent_per_week,
    });
    (repairs, checks)
}

async fn open_blobs(
    config: &Config,
    data_dir: &DataDir,
    protected: ProtectCb,
) -> Result<(FsStore, watch::Receiver<Option<SystemTime>>)> {
    let root = data_dir.blobs_dir();
    let (protected, collections) = stamp_each_collection(protected);
    // What `FsStore::load` does, with collection switched on.
    let mut options = Options::new(&root);
    remove_leftover_temp_files(&options.path.temp_path).await?;
    options.gc = Some(GcConfig {
        interval: gc_interval(config),
        add_protected: Some(protected),
    });
    let store = FsStore::load_with_opts(root.join("blobs.db"), options)
        .await
        .with_context(|| format!("could not open {}", root.display()))?;
    Ok((store, collections))
}

/// Empties `temp`, where the blob store writes an import before moving it
/// into place: iroh-blobs leaves the copy of an import that failed, and
/// never removes it (6e-0). Only while no store has it open, and after the
/// membership database is, whose lock keeps out another node on this data
/// directory.
async fn remove_leftover_temp_files(temp: &Path) -> Result<()> {
    match tokio::fs::remove_dir_all(temp).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("could not empty {}", temp.display())),
    }
}

/// `[storage] gc_interval_secs`.
/// How often coverage is worked out: every thirty seconds, or every beat
/// interval if that is shorter, since it changes only as beats arrive.
fn coverage_every(config: &Config) -> Duration {
    let beats = Duration::from_secs(u64::from(config.availability.beat_interval_secs.get()));
    COVERAGE_EVERY.min(beats)
}

fn gc_interval(config: &Config) -> Duration {
    Duration::from_secs(u64::from(config.storage.gc_interval_secs.get()))
}

/// `protected`, stamping the time on the receiver each time a collection pass
/// asks it what to keep, at the start of the pass.
fn stamp_each_collection(protected: ProtectCb) -> (ProtectCb, watch::Receiver<Option<SystemTime>>) {
    let (stamp, collections) = watch::channel(None);
    let stamped: ProtectCb = Arc::new(move |live| {
        stamp.send_replace(Some(SystemTime::now()));
        protected(live)
    });
    (stamped, collections)
}

/// The tasks that look after the blob store while the node runs.
struct StorageUpkeep {
    /// Records when this node serves an item, as a use of it.
    served_recorder: JoinHandle<()>,
    /// Reports garbage collection once it stops (C42).
    collection_watch: JoinHandle<()>,
    /// Counts what is kept, once, for `node.status` (6g-8b1).
    first_count: JoinHandle<()>,
}

impl StorageUpkeep {
    fn start(
        store: &Store,
        media: &Blobs,
        served: mpsc::Receiver<ContentHash>,
        collections: &watch::Receiver<Option<SystemTime>>,
        gc_interval: Duration,
    ) -> Self {
        Self {
            served_recorder: tokio::spawn(record_served(store.clone(), served)),
            collection_watch: tokio::spawn(report_stopped_collection(
                collections.clone(),
                gc_interval,
            )),
            first_count: tokio::spawn(count_kept(media.clone())),
        }
    }

    fn stop(&self) {
        self.served_recorder.abort();
        self.collection_watch.abort();
        self.first_count.abort();
    }
}

async fn count_kept(media: Blobs) {
    let started = tokio::time::Instant::now();
    match media.count_kept().await {
        Ok(()) => tracing::info!(took = ?started.elapsed(), "counted what this node keeps"),
        Err(error) => {
            tracing::error!(%error, "could not count what this node keeps; node.status shows no storage use until a restart");
        }
    }
}

/// Checks that the stores still answer, and says when one stops for good.
struct StoreWatch {
    task: JoinHandle<()>,
    /// A store that stopped answering for good, once one has.
    failed: watch::Receiver<Option<Arc<StoreFailed>>>,
}

impl StoreWatch {
    fn start(blobs: &Blobs, catalogue: &Catalogue) -> Self {
        let (failed, failed_receiver) = watch::channel(None);
        let (blobs, catalogue) = (blobs.clone(), catalogue.clone());
        let task = tokio::spawn(async move {
            let failure = until_a_store_fails(STORES_CHECKED_EVERY, || {
                let (blobs, catalogue) = (blobs.clone(), catalogue.clone());
                async move { check_stores(&blobs, &catalogue).await }
            })
            .await;
            tracing::error!(
                %failure,
                cause = %error_chain(&failure),
                "a store has stopped answering, and the node stops: one that cannot write \
                 would announce what it cannot serve"
            );
            failed.send_replace(Some(Arc::new(failure)));
        });
        Self {
            task,
            failed: failed_receiver,
        }
    }
}

/// How often the stores are asked whether they still answer.
const STORES_CHECKED_EVERY: Duration = Duration::from_secs(10);
/// How many checks in a row a store fails before it counts as failed for
/// good: a store that stopped once a write failed never answers again, and
/// one slow moment is not that.
const FAILED_CHECKS_TO_STOP: u32 = 3;
/// How long a store takes to answer before that is warned of. A store busy
/// with large writes is slow, not failed: the documents' store answered in
/// 4.7 s at 6e-4's worst.
const STORE_SLOW_AFTER: Duration = Duration::from_secs(10);
/// How long a store gives no answer, and shows no progress, before it counts
/// as failed for good: iroh-docs' store, stopped, keeps a request without
/// ever answering it. Busy with a newcomer's first syncs it answered after
/// 176 s, inserting entries all the while (6g-8g3).
const STORE_SILENT_FOR: Duration = Duration::from_secs(120);

/// A store the node cannot run without stopped answering, so the node stops
/// (6e-0). A restart reopens it, once what made it fail, a full disk say, is
/// put right.
#[derive(Debug, thiserror::Error)]
pub enum StoreFailed {
    #[error("the blob store stopped answering")]
    Blobs(#[source] NetError),
    #[error("the catalogue's store stopped answering")]
    Catalogue(#[source] SyncError),
    #[error("the {store} gave no answer for {silent_for:?}")]
    Silent {
        store: &'static str,
        silent_for: Duration,
    },
}

async fn check_stores(blobs: &Blobs, catalogue: &Catalogue) -> Result<(), StoreFailed> {
    answered_in_time(
        "blob store",
        async { blobs.check().await.map_err(StoreFailed::Blobs) },
        None::<fn() -> u64>,
    )
    .await?;
    answered_in_time(
        "catalogue's store",
        async { catalogue.check().await.map_err(StoreFailed::Catalogue) },
        Some(|| catalogue.store_requests_taken()),
    )
    .await
}

/// `store`'s answer, warned of once it takes [`STORE_SLOW_AFTER`], and
/// [`StoreFailed::Silent`] once a [`STORE_SILENT_FOR`] passes with no answer
/// and, for a store that counts them, no more `requests_taken`. They are
/// looked at once each period, so a store that stops is failed within two.
async fn answered_in_time(
    store: &'static str,
    answer: impl Future<Output = Result<(), StoreFailed>>,
    requests_taken: Option<impl Fn() -> u64>,
) -> Result<(), StoreFailed> {
    let started = tokio::time::Instant::now();
    tokio::pin!(answer);
    if let Ok(answered) = tokio::time::timeout(STORE_SLOW_AFTER, &mut answer).await {
        return answered;
    }
    tracing::warn!(store, after = ?STORE_SLOW_AFTER, "a store is slow to answer; still waiting");
    let taken = || requests_taken.as_ref().map(|count| count());
    let mut taken_before = taken();
    let mut period_started = started;
    loop {
        let period_ends = period_started + STORE_SILENT_FOR;
        if let Ok(answered) = tokio::time::timeout_at(period_ends, &mut answer).await {
            tracing::info!(store, took = ?started.elapsed(), "a slow store answered");
            return answered;
        }
        let taken_now = taken();
        if taken_now.is_none() || taken_now == taken_before {
            return Err(StoreFailed::Silent {
                store,
                silent_for: STORE_SILENT_FOR,
            });
        }
        tracing::info!(store, waited = ?started.elapsed(), "a slow store is still working; waiting on");
        taken_before = taken_now;
        period_started = period_ends;
    }
}

/// Runs `check` every `every` until it fails [`FAILED_CHECKS_TO_STOP`] times
/// in a row, or a store is [`StoreFailed::Silent`], and returns that failure.
async fn until_a_store_fails<Checked: Future<Output = Result<(), StoreFailed>>>(
    every: Duration,
    mut check: impl FnMut() -> Checked,
) -> StoreFailed {
    let mut checks = tokio::time::interval(every);
    checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut failed_in_a_row = 0;
    loop {
        checks.tick().await;
        match check().await {
            Ok(()) => failed_in_a_row = 0,
            Err(failure @ StoreFailed::Silent { .. }) => return failure,
            Err(failure) => {
                failed_in_a_row += 1;
                if failed_in_a_row == FAILED_CHECKS_TO_STOP {
                    return failure;
                }
                tracing::warn!(%failure, cause = %error_chain(&failure), "a store did not answer; asking again");
            }
        }
    }
}

/// `error`'s causes, each after the one it caused.
fn error_chain(error: &dyn std::error::Error) -> String {
    std::iter::successors(error.source(), |cause| cause.source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}

/// Logs an error, once, when no collection pass begins for
/// [`COLLECTION_STOPPED_AFTER_INTERVALS`] times `interval`.
/// iroh-blobs stops collecting after a pass fails, and only a restart starts
/// it again (C42). Stopped before the blob store closes, so the store letting
/// go of its collection callback while this runs is an error too.
async fn report_stopped_collection(
    mut collections: watch::Receiver<Option<SystemTime>>,
    interval: Duration,
) {
    let overdue_after = interval * COLLECTION_STOPPED_AFTER_INTERVALS;
    while let Ok(began) = tokio::time::timeout(overdue_after, collections.changed()).await {
        if began.is_err() {
            tracing::error!(
                "the blob store let go of garbage collection; collection is no longer watched"
            );
            return;
        }
    }
    tracing::error!(
        ?overdue_after,
        "garbage collection has stopped, so nothing released is deleted; restart the node to start it again"
    );
}

/// Records each blob in `served` as a use of the items it is a file of.
/// Stopped before the blob store closes, so `served` ending while this runs
/// is an error.
async fn record_served(store: Store, mut served: mpsc::Receiver<ContentHash>) {
    while let Some(blob) = served.recv().await {
        if let Err(error) = store.mark_used_by_blob(blob, SystemTime::now()).await {
            tracing::warn!(%blob, %error, "could not record that a blob was served");
        }
    }
    tracing::error!("serving stopped telling what it serves; serving no longer counts as a use");
}

/// What the web UI uploads, held for `library.add`, and the task that removes
/// what it never took.
struct HeldUploads {
    uploads: Uploads,
    expiry: JoinHandle<()>,
}

/// Where the web UI's uploads wait for `library.add`.
///
/// Opening clears what a previous run was sent and never added — which can be
/// a large file's worth of removal, so off the async threads.
async fn open_uploads(config: &Config, data_dir: &DataDir) -> Result<HeldUploads> {
    let dir = data_dir.root().join("uploads");
    let max = config.api.max_upload_bytes;
    let uploads = tokio::task::spawn_blocking(move || Uploads::open(dir, max))
        .await
        .context("the upload directory's clean-up did not finish")?
        .context("could not clear the web UI's upload directory")?;
    Ok(HeldUploads {
        expiry: tokio::spawn(uploads.clone().expire_unclaimed()),
        uploads,
    })
}

/// The configured core group, with an address for each.
///
/// Decides two things, and only until the log can decide them instead:
/// whether this node votes, and who it speaks to before it has a log.
fn core_group(config: &Config) -> Vec<(MemberId, NodeAddr)> {
    config
        .consensus
        .core
        .iter()
        .map(|member| (member.member, member.addr()))
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

    use std::{
        collections::HashSet,
        sync::atomic::{AtomicU64, Ordering},
    };

    use iroh_blobs::{Hash, store::ProtectOutcome};

    use super::*;

    /// A pass's start is stamped, and what the documents protect still is.
    #[tokio::test]
    async fn each_collection_pass_is_stamped_and_still_asks_the_documents() {
        let referenced = Hash::from_bytes([7; 32]);
        let documents: ProtectCb = Arc::new(move |live| {
            live.insert(referenced);
            Box::pin(async { ProtectOutcome::Continue })
        });
        let (protected, collections) = stamp_each_collection(documents);
        assert_eq!(*collections.borrow(), None);

        let mut live = HashSet::new();
        let outcome = protected(&mut live).await;

        assert!(matches!(outcome, ProtectOutcome::Continue));
        assert_eq!(live, HashSet::from([referenced]));
        assert!(collections.borrow().is_some());
    }

    /// A store counts as failed for good only after three failed checks in
    /// a row: one that answers between failures starts the count again.
    #[tokio::test(start_paused = true)]
    async fn a_store_fails_for_good_after_three_failed_checks_in_a_row() {
        let answers = [false, true, false, false, true, false, false, false, true];
        let mut asked = 0;
        let started = tokio::time::Instant::now();

        let failure = until_a_store_fails(Duration::from_secs(10), || {
            let answered = answers[asked];
            asked += 1;
            std::future::ready(if answered {
                Ok(())
            } else {
                Err(StoreFailed::Blobs(NetError::NotAnswering {
                    source: "gone".into(),
                }))
            })
        })
        .await;

        assert!(matches!(failure, StoreFailed::Blobs(_)), "{failure}");
        assert_eq!(asked, 8, "the third failure in a row, not before");
        assert_eq!(
            started.elapsed(),
            Duration::from_secs(70),
            "a check every ten seconds"
        );
    }

    /// A slow answer is waited for, and counts as the answer it is.
    #[tokio::test(start_paused = true)]
    async fn a_slow_store_is_waited_for() {
        let slow_failure = async {
            tokio::time::sleep(STORE_SILENT_FOR - Duration::from_secs(1)).await;
            Err(StoreFailed::Blobs(NetError::NotAnswering {
                source: "gone".into(),
            }))
        };

        let answer = answered_in_time("test store", slow_failure, None::<fn() -> u64>).await;

        assert!(matches!(answer, Err(StoreFailed::Blobs(_))), "{answer:?}");
    }

    /// A store with no answer for [`STORE_SILENT_FOR`] fails the node at
    /// once, without the failures in a row an error needs.
    #[tokio::test(start_paused = true)]
    async fn a_silent_store_fails_for_good_at_once() {
        let started = tokio::time::Instant::now();
        let mut asked = 0;

        let failure = until_a_store_fails(Duration::from_secs(10), || {
            asked += 1;
            answered_in_time("test store", std::future::pending(), None::<fn() -> u64>)
        })
        .await;

        assert!(matches!(failure, StoreFailed::Silent { .. }), "{failure}");
        assert_eq!(asked, 1);
        assert_eq!(started.elapsed(), STORE_SILENT_FOR);
    }

    /// A store that answers late but keeps taking requests all the while is
    /// waited for, however long past [`STORE_SILENT_FOR`] (6g-8g3).
    #[tokio::test(start_paused = true)]
    async fn a_store_that_keeps_working_is_waited_for() {
        let taken = Arc::new(AtomicU64::new(0));
        let working = tokio::spawn({
            let taken = Arc::clone(&taken);
            async move {
                loop {
                    tokio::time::sleep(STORE_SILENT_FOR / 2).await;
                    taken.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        let late_answer = async {
            tokio::time::sleep(STORE_SILENT_FOR * 4).await;
            Ok(())
        };

        let answer = answered_in_time(
            "test store",
            late_answer,
            Some(|| taken.load(Ordering::Relaxed)),
        )
        .await;

        assert!(answer.is_ok(), "{answer:?}");
        working.abort();
    }

    /// A store that stops taking requests, and never answers, is silent once
    /// a whole [`STORE_SILENT_FOR`] passes without one.
    #[tokio::test(start_paused = true)]
    async fn a_store_that_stops_working_is_silent() {
        let started = tokio::time::Instant::now();
        let taken = Arc::new(AtomicU64::new(0));
        let working = tokio::spawn({
            let taken = Arc::clone(&taken);
            async move {
                tokio::time::sleep(STORE_SILENT_FOR / 2).await;
                taken.fetch_add(1, Ordering::Relaxed);
            }
        });

        let answer = answered_in_time(
            "test store",
            std::future::pending(),
            Some(|| taken.load(Ordering::Relaxed)),
        )
        .await;

        assert!(
            matches!(answer, Err(StoreFailed::Silent { .. })),
            "{answer:?}"
        );
        assert_eq!(started.elapsed(), STORE_SILENT_FOR * 2);
        working.abort();
    }

    /// Passes on time are quiet; none for two intervals is reported.
    #[tokio::test(start_paused = true)]
    async fn collection_is_reported_stopped_after_two_intervals_without_a_pass() {
        let interval = Duration::from_secs(60);
        let (stamp, collections) = watch::channel(None);
        let watching = tokio::spawn(report_stopped_collection(collections, interval));
        for _ in 0..5 {
            tokio::time::sleep(interval).await;
            stamp.send_replace(Some(SystemTime::now()));
        }
        tokio::time::sleep(interval * 2 - Duration::from_secs(1)).await;
        assert!(
            !watching.is_finished(),
            "reported while passes were on time"
        );

        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(watching.is_finished(), "never reported");
    }
}
