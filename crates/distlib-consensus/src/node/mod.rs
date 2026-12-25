//! A node that runs consensus: Raft, its stores, and the membership it derives.
//!
//! This is where the phase 1 claim becomes true — the connection allowlist stops
//! being configuration and starts being a projection of the committed log. Two
//! background tasks make that so: one carries every membership change from the
//! state machine to the allowlist, and one closes connections the change
//! invalidates (§4.4).

mod enforcement;
mod proposals;
mod roles;
mod topic;

pub use proposals::announce_protocol_support;

use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use distlib_core::{GroupSettings, MemberId, NodeAddr, RawMemberId, SignedAddress};
use distlib_net::{
    AddressBook, AllowlistHooks, AllowlistWriter, Connections, Directory, Protocols, Transport,
    alpn, ping::PingProtocol,
};
use iroh::{Endpoint, SecretKey};
use iroh_gossip::net::{GOSSIP_ALPN, Gossip};
use openraft::{Config, Raft, ServerState, error::Fatal};
use redb::Database;
use tokio::{sync::watch, task::JoinHandle};
use tracing::Instrument as _;

use self::{
    enforcement::enforce_membership,
    roles::{Role, RoleTask, new_raft, serve_role, start_first_role, starts_as_core, stop},
    topic::spawn_join_topic,
};
use crate::{
    error::ConsensusError,
    event::{MemberProfile, MembershipEvent, Timestamp},
    gossip,
    raft::{
        LogStore, MemberlogClient, MemberlogProtocol, ProposeError, RaftNetworkFactoryImpl,
        RaftProtocol, Seat, StateMachineStore, TypeConfig,
        catch_up::CatchUp,
        follower::{self, SharedSources, Sources, UpgradeRequired},
        network::TrustedCore,
    },
    state::MembershipState,
};

/// The file holding a node's whole Raft state, under its data directory.
pub const RAFT_DB: &str = "raft.redb";

/// The ALPNs a [`MembershipNode`] serves, which its endpoint must advertise.
/// Wider than [`alpn::registered`], which covers only what `distlib-net` can
/// serve alone.
///
/// The same on every node, voter or not: a router's protocols are fixed once it
/// is built, so a follower that may be promoted has to be listening already.
/// Handlers ask `Seat` whether there is a Raft to answer with; a
/// node without one still serves the log's history, refers a follower to the
/// core, and acknowledges retirement.
pub fn alpns() -> Vec<Vec<u8>> {
    vec![
        alpn::PING.to_vec(),
        // Gossip on every node: a core node announces on the topic and a
        // follower listens on it, and you have to be joined to a topic to
        // broadcast on it at all.
        GOSSIP_ALPN.to_vec(),
        // Consensus on every node too, answered only by one that votes.
        alpn::RAFT.to_vec(),
        alpn::MEMBERLOG.to_vec(),
    ]
}

/// The longest Raft waits without hearing from a leader before it stands for
/// election itself, in milliseconds. See [`raft_config`].
pub(crate) const ELECTION_TIMEOUT_MAX: u64 = 2_000;

/// Raft's timing, in milliseconds: a heartbeat every quarter second, and an
/// election after one to two seconds without one.
///
/// openraft's defaults, 50 ms and 150–300 ms, suit voters on one LAN. These may
/// reach each other through a relay or on a busy machine, and one stall past
/// the timeout deposes the leader and fails the proposals in flight (P3-4). The
/// price is a second or two before a dead leader is replaced.
///
/// **Nothing is ever purged** (C43): every node keeps the signed log from the
/// founding entry, so a follower can always read it from there.
fn raft_config() -> Config {
    Config {
        heartbeat_interval: 250,
        election_timeout_min: 1_000,
        election_timeout_max: ELECTION_TIMEOUT_MAX,
        max_in_snapshot_log_to_keep: u64::MAX,
        ..Config::default()
    }
}

/// How long founding waits for the first election to settle.
///
/// Generous: it covers a real election among founders who have to reach each
/// other over the network, and it only ever runs once per group.
const LEADERSHIP_TIMEOUT: Duration = Duration::from_secs(30);

/// This node's Raft stopped for good while it ran: a panic in openraft's core,
/// say (C70). A restart builds a new Raft from the same log, so the node
/// reports it and whoever started the node restarts it.
#[derive(Debug, Clone, thiserror::Error)]
#[error("this node's raft stopped")]
pub struct RaftStopped(#[source] Fatal<RawMemberId>);

/// Why a node could not start, or could not commit what it was asked to.
///
/// Separate from [`ConsensusError`], which is about the rules an event has to
/// satisfy and stays comparable so tests can assert on it. These are failures
/// of the machinery underneath — disk, or Raft itself — and openraft's errors
/// are large and not comparable, so they are boxed behind `Display`.
#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    /// The Raft database could not be opened.
    #[error("could not open the raft database at {path}")]
    Database {
        path: std::path::PathBuf,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Raft failed: starting it, initialising the group, or committing.
    #[error("consensus failed")]
    Raft(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// The event itself was not valid.
    #[error(transparent)]
    Event(#[from] ConsensusError),

    /// A leader was known but could not be got to commit, on every attempt.
    #[error("could not get {leader} to commit the proposal")]
    Forward {
        leader: RawMemberId,
        #[source]
        source: ProposeError,
    },

    /// No leader emerged in time, so there was nobody able to commit.
    #[error("no leader is available to commit the proposal")]
    NoLeader,

    /// A voters-only operation was asked of a node that does not vote.
    #[error("this node is not part of the core group")]
    NotCore,

    /// The endpoint was closed before the node could be set up.
    #[error("the endpoint is closed")]
    EndpointClosed,

    /// This node could not catch up to the membership the group is at.
    ///
    /// Distinct from [`NodeError::NoLeader`]: a leader exists and answered —
    /// it refused the proposal as being made against a superseded membership —
    /// and this node then failed to reach that membership itself.
    #[error("this node did not catch up to the membership at index {changed_at}")]
    BehindTheGroup { changed_at: u64 },

    /// A proposal committed, but this node did not apply it in time to say
    /// what became of it.
    ///
    /// Not a failure of the proposal — the group has it — so it is not
    /// [`NodeError::BehindTheGroup`], which is about a proposal that never got
    /// that far.
    #[error("committed at index {index}, but this node has not caught up with it yet")]
    NotYetApplied { index: u64 },
}

/// The result of starting or driving a node.
pub type Result<T> = std::result::Result<T, NodeError>;

fn raft_failed(source: impl std::error::Error + Send + Sync + 'static) -> NodeError {
    NodeError::Raft(Box::new(source))
}

/// The three handles on this node's Raft database.
struct Stores {
    /// What openraft writes, through a voter's Raft.
    log: LogStore,
    /// A second handle on the same log, for serving followers. redb readers
    /// see a consistent snapshot without blocking the writer, so serving
    /// cannot slow consensus.
    served_log: LogStore,
    state_machine: StateMachineStore,
}

fn open_stores(data_dir: &Path) -> Result<Stores> {
    let path = data_dir.join(RAFT_DB);
    let db = Arc::new(
        Database::create(&path).map_err(|source| NodeError::Database {
            path,
            source: Box::new(source),
        })?,
    );
    Ok(Stores {
        log: LogStore::from_database(Arc::clone(&db)).map_err(raft_failed)?,
        served_log: LogStore::from_database(Arc::clone(&db)).map_err(raft_failed)?,
        state_machine: StateMachineStore::from_database(db).map_err(raft_failed)?,
    })
}

/// Whether this node has to be upgraded, as what is stored says (#183).
///
/// Set before anything reads it: custody keeps every copy while it is set, so
/// a node stopped at a raise before a restart is stopped from its first
/// moment, not once a fetch has come back.
fn upgrade_required_from_storage(
    state_machine: &StateMachineStore,
    me: MemberId,
) -> watch::Sender<Option<UpgradeRequired>> {
    let (upgrade_required, _) = watch::channel(None);
    if let Some(why) = follower::needs_an_upgrade(state_machine, me) {
        follower::stop_until_upgraded(&upgrade_required, why);
    }
    upgrade_required
}

/// Prefer persisted core addresses on restart, retaining applied voters while
/// a transition is unfinished. Configuration is only the pre-founding seed.
fn initial_sources(
    state_machine: &StateMachineStore,
    core: Vec<(MemberId, NodeAddr)>,
) -> Vec<(MemberId, NodeAddr)> {
    if state_machine.membership().group_id().is_some() {
        let mut known = state_machine.membership().core().clone();
        let applied = state_machine.raft_membership().borrow().clone();
        for voter in applied.voter_ids() {
            if let (Ok(id), Some(addr)) = (
                MemberId::try_from(voter),
                applied.membership().get_node(&voter),
            ) {
                known.entry(id).or_insert_with(|| addr.clone());
            }
        }
        known.into_iter().collect()
    } else {
        core
    }
}

/// Where the group is, for anything that dials by id alone, and the client
/// that dials the core group with it.
///
/// Our own protocols carry a `NodeAddr` beside every member and never need the
/// book; iroh-gossip subscribes with bare ids and cannot. Seeded from the
/// configured core group — which is also a ticket's core group — and added to
/// as the log and the core nodes say more.
fn install_address_book_and_client(
    endpoint: &Endpoint,
    connections: &Connections,
    directory: &Directory,
    core: &[(MemberId, NodeAddr)],
) -> Result<(AddressBook, MemberlogClient)> {
    let addresses = AddressBook::install(endpoint).map_err(|_| NodeError::EndpointClosed)?;
    addresses.learn_all(core.iter().map(|(member, addr)| (*member, addr)));
    let client = MemberlogClient::new(
        endpoint.clone(),
        connections.clone(),
        addresses.clone(),
        directory.clone(),
    );
    Ok((addresses, client))
}

/// What answers this node's peers.
///
/// Built once, at the same moment as the seat they read, rather than in
/// [`MembershipNode::protocols`].
fn protocols_for(
    role: &Role,
    served_log: LogStore,
    directory: &Directory,
    memberlog: &MemberlogClient,
) -> (RaftProtocol, MemberlogProtocol) {
    let raft = RaftProtocol::new(
        role.seat.clone(),
        role.state_machine.clone(),
        role.trusted.clone(),
        role.catch_up.clone(),
    );
    let memberlog = MemberlogProtocol::new(
        role.seat.clone(),
        served_log,
        role.state_machine.clone(),
        directory.clone(),
        memberlog.clone(),
    );
    (raft, memberlog)
}

/// A core node asks another core node where the group is, once, at startup: it
/// has missed what was announced while it was down (C4), and unlike a follower
/// it runs no follow loop to ask from.
///
/// Best effort: with nobody to ask it is no worse off than before.
async fn ask_once_for_the_directory(me: MemberId, client: MemberlogClient, sources: SharedSources) {
    if !follower::ask_for_the_directory(me, &client, &sources).await {
        tracing::debug!("no other core node said where the group is");
    }
}

/// A running consensus node.
///
/// Owns the router serving its peers, the tasks that keep the allowlist in step
/// with the log, and — depending on whether it votes — either a Raft or the
/// task that follows one. Dropping it does not stop those; call
/// [`Self::shutdown`].
pub struct MembershipNode {
    id: MemberId,
    /// The Raft this node votes with, if it votes.
    ///
    /// The single answer to "is this node a voter", and the reason it is a
    /// cell rather than a field: promotion fills it while the node runs, and
    /// the protocols the router was built with have to see that happen.
    seat: Seat,
    /// Where to fetch the log from, and who last claimed to be leader.
    ///
    /// Kept on every node, not only a follower. A node that starts as a voter
    /// never reads it — but it costs a `Vec` of the core group, and the
    /// alternative is an `Option` whose `None` arm is unreachable.
    sources: SharedSources,
    state_machine: StateMachineStore,
    /// The membership as this node enforces it: published by the allowlist
    /// task once the allowlist admits what it says.
    enforced: watch::Receiver<MembershipState>,
    endpoint: Endpoint,
    /// Where members have said they can be reached.
    ///
    /// Held so the node can report it. Nothing here reads it to dial with —
    /// it is installed on the endpoint and iroh consults it — but "who can
    /// this node actually reach" is a question worth being able to answer,
    /// and the only way to answer it is to ask.
    known_addresses: Directory,
    /// The address statement this node last announced — see
    /// [`Self::own_address`].
    own_address: watch::Receiver<Option<SignedAddress>>,
    /// The handlers this node needs served, kept so [`Self::protocols`] can
    /// hand them out after the node exists. All three are cheap clones over
    /// the state they answer from.
    raft_protocol: RaftProtocol,
    memberlog_protocol: MemberlogProtocol,
    /// The gossip this node was given, for [`Self::protocols`] and for the
    /// task that joins the group's topic.
    swarm: Gossip,
    /// Held, not detached: it is the only thing keeping the allowlist writable,
    /// and dropping it would freeze membership at whatever was last applied.
    allowlist_updates: JoinHandle<()>,
    evictions: JoinHandle<()>,
    /// Speaks `distlib/memberlog/0`, for handing a proposal to the leader.
    ///
    /// Kept rather than built per forward so a forwarded proposal travels over
    /// the connection this node already has to that peer, rather than opening a
    /// second one for the purpose.
    memberlog: MemberlogClient,
    /// Every connection this node holds, across protocols.
    connections: Connections,
    /// Announcing the log, or listening for announcements of it.
    ///
    /// Started only once a group exists, since the topic is the group's id.
    /// Held so shutdown can stop it.
    gossip: JoinHandle<()>,

    /// Pulling the log over `distlib/memberlog/0`. Held, not detached: dropping
    /// it would leave the node frozen at whatever membership it last fetched,
    /// still enforcing it. Empty on a voter, and emptied when one is promoted.
    follow: RoleTask,

    /// Putting the log's core group into effect in Raft. Empty on a follower,
    /// which has no Raft to change, and filled when one is promoted.
    core_group: RoleTask,

    /// Watching the log for a change of role, and making it true when one
    /// comes. Every node has one: a follower's is waiting to be promoted, a
    /// voter's to be demoted, and a promoted follower's goes on to the second
    /// once it has done the first.
    role: JoinHandle<()>,

    /// Whether this node has been expelled from its group.
    ///
    /// Only a follower can find this out — it is told by being refused — and it
    /// is a fact about the group rather than about this task, so it lives on
    /// the node rather than inside the follow loop.
    expelled: watch::Sender<bool>,

    /// Why this node stopped reading the log until it is upgraded, once it
    /// has (5d-8). A fact about the node, like `expelled`, so it lives here.
    upgrade_required: watch::Sender<Option<UpgradeRequired>>,

    /// Why this node's Raft stopped for good, once it has.
    raft_stopped: watch::Sender<Option<RaftStopped>>,

    /// The follow loop's wake-up, shared with the gossip listener.
    ///
    /// Held so a follower's own proposal can wake it: the core node that
    /// committed the entry has just said how far the log reaches, and waiting
    /// for gossip to say it again would put [`Self::propose`]'s answer behind
    /// the idle poll whenever gossip is not getting through.
    hints: watch::Sender<gossip::Hint>,
}

// `openraft::Raft` does not implement `Debug`, and there is nothing useful to
// print here anyway: what a reader wants is the membership or Raft's metrics,
// both of which have their own accessors.
impl std::fmt::Debug for MembershipNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MembershipNode")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl MembershipNode {
    /// Starts consensus on `endpoint`, storing state under `data_dir`.
    ///
    /// The caller owns the [`Transport`] and the router, which other subsystems
    /// share. Nothing is answered until it has handed [`Self::protocols`], with
    /// theirs, to [`distlib_net::serve`].
    ///
    /// `hooks` must be the instance installed on the endpoint, which has its
    /// connections, and `allowlist` the write half of the pair it reads, seeded
    /// with the configured members: a core node cannot get the log before it
    /// may connect. Once a `GroupFounded` is applied, the log replaces the
    /// seed.
    ///
    /// `core` is `[consensus] core`, with addresses. Until the log says better,
    /// it decides whether this node votes and whom it speaks to; after that, a
    /// node the group was founded without is a follower whatever its
    /// configuration says.
    pub async fn start(
        transport: Transport,
        hooks: AllowlistHooks,
        allowlist: AllowlistWriter,
        data_dir: &Path,
        core: Vec<(MemberId, NodeAddr)>,
    ) -> Result<Self> {
        let Transport {
            endpoint,
            gossip: swarm,
            directory,
        } = transport;
        let id = MemberId::from(endpoint.id());
        let Stores {
            log,
            served_log,
            state_machine,
        } = open_stores(data_dir)?;

        // The node's connections, shared by everything it speaks: openraft's
        // replication, forwarded proposals, following the log, and whatever
        // protocols come later. All of them draw on the same set.
        let connections = Connections::new();

        let (addresses, memberlog) =
            install_address_book_and_client(&endpoint, &connections, &directory, &core)?;

        let upgrade_required = upgrade_required_from_storage(&state_machine, id);
        let is_core = starts_as_core(&state_machine, id, &core);

        // The gossip listener sends on this and the follow loop waits on it.
        // Seeded with `MayHaveMissed` because that is true at startup: this
        // node has heard nothing yet and has no idea how far the log reaches.
        let (hints, listens) = watch::channel(gossip::Hint::MayHaveMissed);

        // Set only by a follower that finds every core node refusing it. Held
        // here for the life of the node so that `expelled` never observes a
        // closed channel and mistakes it for an answer.
        let (expelled, _) = watch::channel(false);
        let (raft_stopped, _) = watch::channel(None);

        // Configuration, until the log can say better. A follower being
        // promoted replaces this with what the log said, in the moment before
        // it blanks itself — see `TrustedCore`.
        let trusted = TrustedCore::new(core.iter().map(|(member, _)| *member).collect());
        let core = initial_sources(&state_machine, core);
        let sources: SharedSources = Arc::new(Mutex::new(Sources { core, leader: None }));

        // Watching the log for a change of role, and making it true when one
        // comes. Built first because a voter's Raft is built from it, exactly
        // as a promoted node's is later.
        let role = Role {
            me: id,
            config: Arc::new(raft_config().validate().map_err(raft_failed)?),
            // For Raft's own replication between voters: a proposal goes over
            // `distlib/memberlog/0`, which every member may speak.
            network: RaftNetworkFactoryImpl::new(endpoint.clone(), connections.clone()),
            log,
            state_machine: state_machine.clone(),
            client: memberlog.clone(),
            sources: Arc::clone(&sources),
            expelled: expelled.clone(),
            upgrade_required: upgrade_required.clone(),
            raft_stopped: raft_stopped.clone(),
            listens,
            seat: Seat::empty(),
            trusted,
            catch_up: CatchUp::default(),
            follow: Arc::new(Mutex::new(None)),
            core_group: Arc::new(Mutex::new(None)),
        };
        if is_core {
            role.seat.take(new_raft(&role).await.map_err(raft_failed)?);
        }

        let (raft_protocol, memberlog_protocol) =
            protocols_for(&role, served_log, &directory, &memberlog);
        let (gossip, own_address) =
            spawn_join_topic(&role, swarm.clone(), &endpoint, &directory, &hints);

        let (allowlist_updates, enforced) =
            enforce_membership(&role, allowlist, addresses, hooks.clone());
        let evictions = tokio::spawn(hooks.evict_expelled().in_current_span());

        start_first_role(&role);
        Ok(Self {
            id,
            seat: role.seat.clone(),
            sources,
            state_machine,
            enforced,
            endpoint,
            // Where members have said they can be reached; see
            // `distlib_net::Directory`.
            known_addresses: directory,
            own_address,
            raft_protocol,
            memberlog_protocol,
            swarm,
            allowlist_updates,
            evictions,
            memberlog,
            connections,
            gossip,
            follow: Arc::clone(&role.follow),
            core_group: Arc::clone(&role.core_group),
            // Last of the role's fields: it hands the role over.
            role: tokio::spawn(serve_role(role).in_current_span()),
            expelled,
            upgrade_required,
            raft_stopped,
            hints,
        })
    }

    /// This node's identity.
    pub fn id(&self) -> MemberId {
        self.id
    }

    /// The endpoint this node serves and dials on.
    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// What this node needs the caller's router to serve, and with what:
    /// exactly the ALPNs [`alpns`] names, since an endpoint advertising a
    /// protocol nothing handles would refuse its every stream (P1-11). The two
    /// are declared apart, as the endpoint is built first, and a test compares
    /// them.
    pub fn protocols(&self) -> Protocols {
        vec![
            (alpn::PING.to_vec(), Box::new(PingProtocol) as Box<_>),
            (GOSSIP_ALPN.to_vec(), Box::new(self.swarm.clone())),
            (alpn::RAFT.to_vec(), Box::new(self.raft_protocol.clone())),
            (
                alpn::MEMBERLOG.to_vec(),
                Box::new(self.memberlog_protocol.clone()),
            ),
        ]
    }

    /// The connections this node holds, for any protocol added alongside Raft.
    pub fn connections(&self) -> &Connections {
        &self.connections
    }

    /// The core group with an address for each.
    ///
    /// What a join ticket is made of, and what a follower rotates around.
    pub fn core_addresses(&self) -> Vec<(MemberId, NodeAddr)> {
        self.state_machine.core_addresses()
    }

    /// The membership derived from the log so far, as this node enforces it.
    ///
    /// Behind the log by the moment it takes to rewrite the allowlist, so a
    /// member this reports is one this node already admits.
    pub fn membership(&self) -> MembershipState {
        self.enforced.borrow().clone()
    }

    /// Watches [`Self::membership`], for whoever has to react to it changing.
    ///
    /// A running node holds the database exclusively, so this is the only way
    /// anything outside the process can see the group: `distlib run` logs each
    /// change rather than leaving observers to poll a file they cannot open.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<MembershipState> {
        self.enforced.clone()
    }

    /// The Raft, for callers that need to inspect it.
    ///
    /// `None` on a follower, which has none: it holds the same log but takes no
    /// part in deciding it. **Owned rather than borrowed**, because the answer
    /// can change while the node runs — a promoted follower takes its seat —
    /// so there is nothing stable here to lend a reference to.
    pub fn raft(&self) -> Option<Raft<TypeConfig>> {
        self.seat.raft()
    }

    /// Where members have announced they can be reached.
    ///
    /// Distinct from the core group's addresses, which come from the log: this
    /// is what members said about *themselves*, and it is the only source for
    /// a follower's address — see [`distlib_net::Directory`] and P2-14.
    pub fn known_addresses(&self) -> &Directory {
        &self.known_addresses
    }

    /// Where this node last told the group it is, as it signed it — `None`
    /// until it has said so once.
    ///
    /// For the availability heartbeat, which carries the same statement
    /// (phase 4's D1): signed at this node's log position, so a receiver's
    /// directory weighs it exactly as it weighs the announcement.
    pub fn own_address(&self) -> watch::Receiver<Option<SignedAddress>> {
        self.own_address.clone()
    }

    /// Asks a core node, once, where the group's members are, and answers
    /// whether one replied.
    ///
    /// For a caller that finds a member [`Self::known_addresses`] cannot place,
    /// as `library.download` may. One question of one core node, not a retry
    /// loop.
    pub async fn refresh_addresses(&self) -> bool {
        follower::ask_for_the_directory(self.id, &self.memberlog, &self.sources).await
    }

    /// Whether this node votes on the log it holds.
    ///
    /// Read from the seat rather than remembered: a follower promoted a moment
    /// ago votes, and nothing restarted.
    pub fn is_core(&self) -> bool {
        self.seat.is_taken()
    }

    /// Why this node stopped reading the log until it is upgraded, or `None`
    /// while it follows (5d-8). Only a follower stops: the group is raised
    /// only once every core member speaks the new protocol.
    pub fn upgrade_required(&self) -> Option<UpgradeRequired> {
        *self.upgrade_required.borrow()
    }

    /// Watches [`Self::upgrade_required`], for whoever has to act on it.
    pub fn subscribe_upgrade_required(&self) -> watch::Receiver<Option<UpgradeRequired>> {
        self.upgrade_required.subscribe()
    }

    /// Resolves if this node's Raft stops for good while it votes.
    ///
    /// Callers are expected to shut down, as for [`Self::expelled`]: a node
    /// whose consensus is gone would otherwise run on as a voter that never
    /// answers.
    pub async fn raft_stopped(&self) -> RaftStopped {
        let mut watcher = self.raft_stopped.subscribe();
        let stopped = watcher
            .wait_for(Option::is_some)
            .await
            .expect("the node holds the sender for as long as it runs")
            .clone();
        stopped.expect("waited for until it was set")
    }

    /// Resolves if this node discovers it has been expelled from its group;
    /// never on a core node, which holds the log itself. A follower learns it
    /// when every core node that answers turns it away, and stops following.
    ///
    /// Shutting down is for the caller to decide.
    pub async fn expelled(&self) {
        let mut watcher = self.expelled.subscribe();
        loop {
            if *watcher.borrow_and_update() {
                return;
            }
            if watcher.changed().await.is_err() {
                // Unreachable while this node holds the sender, and a closed
                // channel is not an expulsion — so wait forever rather than
                // reporting one.
                std::future::pending::<()>().await;
            }
        }
    }

    /// How far this node has followed a log it does not vote on.
    ///
    /// Zero on a node that has only ever voted: it has the log pushed to it
    /// and tracks its position through Raft instead. A node the log *demotes*
    /// is pointed at what it had applied, so its follow loop picks up where
    /// its Raft left off — see [`StateMachineStore::resume_following`].
    pub fn followed_upto(&self) -> u64 {
        self.state_machine.followed_upto()
    }

    /// Founds a group with `founders`, of whom this node must be one.
    ///
    /// Initialises Raft with the founding voters and commits the `GroupFounded`
    /// event, so the first thing in the log is the thing every later entry is
    /// checked against.
    pub async fn init_group(
        &self,
        founders: Vec<(MemberProfile, NodeAddr)>,
        settings: GroupSettings,
        secret_key: &SecretKey,
    ) -> Result<()> {
        let voters: BTreeMap<_, _> = founders
            .iter()
            .map(|(record, addr)| (RawMemberId::from(record.member_id), addr.clone()))
            .collect();

        // Raft's voters first, then the event: `client_write` needs a leader,
        // and there is none until the cluster is initialised.
        let raft = self.as_core()?;
        raft.initialize(voters).await.map_err(raft_failed)?;

        // `initialize` returns before an election has happened. With a single
        // founder that is instant, but with several the write below would be
        // refused with `ForwardToLeader { leader_id: None }` — there is simply
        // nobody to forward to yet. Wait for this node to become leader, since
        // it is the one holding the event to propose.
        raft.wait(Some(LEADERSHIP_TIMEOUT))
            .state(ServerState::Leader, "founding node becomes leader")
            .await
            .map_err(raft_failed)?;

        // The same pairs Raft was initialised with, so the log records the
        // addressing rather than leaving `raft.initialize` as its only home.
        self.propose(
            MembershipEvent::found(founders, settings, Timestamp::now())?,
            secret_key,
        )
        .await
        // Founding is entry one and takes no approvals; the index says nothing
        // the caller does not already know.
        .map(|_| ())
    }

    /// Stops consensus and this node's background tasks. Not the router or the
    /// endpoint, which the caller owns and shuts down after this returns: see
    /// `distlib::Runtime::shutdown` for the order.
    pub async fn shutdown(&self) {
        self.allowlist_updates.abort();
        self.evictions.abort();
        self.stop_consensus().await;
        self.gossip.abort();
    }

    /// Stops Raft and following the log, and leaves the membership's gossip
    /// to [`Self::shutdown`]. For a caller that closes the endpoint between
    /// the two: Raft, left running, dials its peers through a closed endpoint
    /// and logs every failure, while the gossip topic, dropped before, says a
    /// goodbye of its own (see `distlib::Runtime::shutdown`). Calling it again
    /// does nothing.
    pub async fn stop_consensus(&self) {
        // Before anything can change role out from under the rest of this.
        self.role.abort();
        // Before Raft stops, so a change in flight is abandoned rather than
        // outliving the thing it was changing.
        stop(&self.core_group);
        // Aborting is safe: the follow loop's only durable step commits inside
        // `spawn_blocking`, which tokio does not cancel, so it runs whole or
        // not at all, and the next start reads the database.
        stop(&self.follow);

        // Out of its seat, so that a second call has nothing to stop; closed,
        // not vacated, so a leader asking does not take this for retirement.
        if let Some(raft) = self.seat.close()
            && let Err(error) = raft.shutdown().await
        {
            tracing::warn!(%error, "raft did not shut down cleanly");
        }
    }
}
