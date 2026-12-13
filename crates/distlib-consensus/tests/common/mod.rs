//! The pieces every multi-node test needs.
//!
//! Shared rather than copied because these tests are about what a *group* does,
//! and a harness that drifted between files would have two ideas of what a node
//! is — which is exactly the thing under test.

#![allow(dead_code)] // each test file uses a different part of this

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use distlib_consensus::{MemberProfile, MembershipNode, MembershipState};
use distlib_core::{MemberId, NodeAddr};
use distlib_net::{AllowlistHooks, Transport, allowlist, endpoint::configure};
use iroh::{
    Endpoint, SecretKey,
    endpoint::{RelayMode, presets},
    protocol::Router,
};
use tempfile::TempDir;

/// Logs to this test's output, filtered by `RUST_LOG`.
///
/// CI sets `RUST_LOG`, and nextest shows a test's output only when it fails,
/// so a failure that will not reproduce arrives with the log of what led to
/// it. Unset, only errors are logged. One subscriber serves every node in the
/// process: the first call installs it and the rest do nothing.
pub fn init_logging() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
}

/// A member, its endpoint and its running consensus.
pub struct Peer {
    pub secret: SecretKey,
    pub id: MemberId,
    pub node: MembershipNode,
    pub addr: NodeAddr,
    /// Kept so a test can ask what this node would actually admit, which is the
    /// thing being enforced — not just what the log says.
    pub hooks: AllowlistHooks,
    /// What serves this node's protocols, which the node no longer owns.
    ///
    /// Held for the same reason production holds it: nothing answers without
    /// it, and closing the endpoint is its job — see [`Peer::shutdown`].
    router: Router,
    _dir: TempDir,
}

impl Peer {
    /// Starts a node whose allowlist is seeded with `bootstrap`.
    /// Starts a node seeded with `bootstrap` that will found with `bootstrap`.
    ///
    /// The common case: everyone this node talks to before there is a log is
    /// somebody it is founding with.
    pub async fn start(secret: SecretKey, bootstrap: Vec<MemberId>) -> Self {
        let core = founding_core(&secret, &bootstrap);
        Self::start_with(secret, bootstrap, core).await
    }

    /// Stops this node and starts it again on the same data directory, with
    /// the configuration [`Peer::start`] gives it.
    pub async fn restart(self, bootstrap: Vec<MemberId>) -> Self {
        let (dir, secret) = self.stop_keeping_data().await;
        let core = founding_core(&secret, &bootstrap);
        Self::start_in(dir, secret, bootstrap, core, any_port()).await
    }

    /// [`Peer::restart`] on the socket address it had, so peers that dial the
    /// address they knew reach it again.
    pub async fn restart_in_place(self, bootstrap: Vec<MemberId>) -> Self {
        self.restart_in_place_after(bootstrap, |_| {}).await
    }

    /// [`Peer::restart_in_place`], running `while_stopped` on the data
    /// directory between the stop and the start: a backup taken, or restored.
    pub async fn restart_in_place_after(
        self,
        bootstrap: Vec<MemberId>,
        while_stopped: impl FnOnce(&std::path::Path),
    ) -> Self {
        let bind = self
            .addr
            .direct
            .iter()
            .copied()
            .find(SocketAddr::is_ipv4)
            .expect("bound on IPv4 localhost");
        let (dir, secret) = self.stop_keeping_data().await;
        while_stopped(dir.path());
        let core = founding_core(&secret, &bootstrap);
        Self::start_in(dir, secret, bootstrap, core, bind).await
    }

    /// Restarts with an explicitly selected core, preserving storage.
    pub async fn restart_with_core(self, core: Vec<(MemberId, NodeAddr)>) -> Self {
        let (dir, secret) = self.stop_keeping_data().await;
        let bootstrap = core.iter().map(|(id, _)| *id).collect();
        Self::start_in(dir, secret, bootstrap, core, any_port()).await
    }

    /// Stops this node and answers what a restart starts it again with.
    async fn stop_keeping_data(self) -> (TempDir, SecretKey) {
        self.shutdown().await;
        let Self {
            secret,
            _dir,
            node,
            router,
            ..
        } = self;
        // Dropped as well as shut down: the node holds the Raft database open
        // for as long as it is alive, and a second start would be refused it.
        drop((node, router));
        until_released(&_dir.path().join(distlib_consensus::RAFT_DB)).await;
        (_dir, secret)
    }

    /// Starts a node whose founding core group is stated separately.
    ///
    /// The two sets are not the same thing, and a node that conflates them
    /// serves consensus to anyone it would talk to. A member with an empty
    /// founding core is one that is not founding anything — it should speak
    /// `distlib/raft/0` with nobody.
    pub async fn start_with(
        secret: SecretKey,
        bootstrap: Vec<MemberId>,
        core: Vec<(MemberId, NodeAddr)>,
    ) -> Self {
        Self::start_in(TempDir::new().unwrap(), secret, bootstrap, core, any_port()).await
    }

    /// Starts a node on a data directory the test has already written to.
    pub async fn start_in_dir(
        dir: TempDir,
        secret: SecretKey,
        bootstrap: Vec<MemberId>,
        core: Vec<(MemberId, NodeAddr)>,
    ) -> Self {
        Self::start_in(dir, secret, bootstrap, core, any_port()).await
    }

    async fn start_in(
        dir: TempDir,
        secret: SecretKey,
        bootstrap: Vec<MemberId>,
        core: Vec<(MemberId, NodeAddr)>,
        bind: SocketAddr,
    ) -> Self {
        init_logging();
        let id = MemberId::from(secret.public());

        // The bootstrap seed and the hooks share one channel; the node gets the
        // write half. Exactly the arrangement production uses.
        let (writer, reader) = allowlist(id, bootstrap);
        let hooks = AllowlistHooks::new(reader);

        let endpoint = configure(
            Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled),
            secret.clone(),
            hooks.clone(),
            distlib_consensus::alpns(),
        )
        .bind_addr(bind)
        .unwrap()
        .bind()
        .await
        .unwrap();

        let addr = NodeAddr {
            relay: None,
            direct: endpoint.bound_sockets().into_iter().collect(),
        };
        // The same assembly production does, in the same order: gossip before
        // the node that announces on it, the router after the node that says
        // what it serves. See `distlib::Runtime`.
        let swarm = distlib_net::spawn_gossip(&endpoint);
        let node = MembershipNode::start(
            Transport::new(endpoint.clone(), swarm).unwrap(),
            hooks.clone(),
            writer,
            dir.path(),
            core,
        )
        .await
        .unwrap();
        let router = distlib_net::serve(endpoint, node.protocols());

        Self {
            secret,
            id,
            node,
            addr,
            hooks,
            router,
            _dir: dir,
        }
    }

    /// Stops this node and the transport under it, in production's order.
    pub async fn shutdown(&self) {
        self.node.shutdown().await;
        let _ = self.router.shutdown().await;
    }

    /// Where this node keeps its data.
    pub fn dir(&self) -> &std::path::Path {
        self._dir.path()
    }

    pub fn profile(&self, name: &str) -> MemberProfile {
        MemberProfile {
            member_id: self.id,
            display_name: name.to_owned(),
        }
    }
}

/// Any free port on localhost.
fn any_port() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

/// Waits until nothing holds the Raft database at `path` open.
///
/// Dropping a node is not enough on its own: its aborted tasks hold clones of
/// the database until the runtime gets round to dropping them, which on a slow
/// runner is after the next start has been refused the file.
async fn until_released(path: &std::path::Path) {
    tokio::time::timeout(SOON, async {
        while matches!(
            redb::Database::create(path),
            Err(redb::DatabaseError::DatabaseAlreadyOpen)
        ) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the old node to let go of its database");
}

/// `bootstrap` and this node, all in the founding core group.
///
/// Addresses are empty because a core node never dials from this list — Raft
/// carries its own addressing, and only a follower fetches from it.
fn founding_core(secret: &SecretKey, bootstrap: &[MemberId]) -> Vec<(MemberId, NodeAddr)> {
    bootstrap
        .iter()
        .copied()
        .chain([MemberId::from(secret.public())])
        .map(|member| (member, NodeAddr::default()))
        .collect()
}

/// The default bound: long enough for anything gossip or Raft does promptly.
///
/// Deliberately *shorter* than [`PATIENTLY`], so a test that waits on something
/// prompt fails quickly when it breaks.
const SOON: Duration = Duration::from_secs(15);

/// For waiting on something whose guarantee is the follower's own timer.
///
/// Gossip announcements are best-effort (P1-33) — one made before a follower's
/// subscription is live is simply lost — and the guarantee behind them is
/// `follower::IDLE_POLL`, which is thirty seconds. Anything a follower has to
/// learn *without being told directly* must therefore be bounded above that, or
/// the test is asserting a promptness the design does not offer. That is not
/// hypothetical: it is why the acceptance test failed under a parallel runner.
pub const PATIENTLY: Duration = Duration::from_secs(45);

/// Waits for a node's derived membership to satisfy `predicate`.
pub async fn wait_for(peer: &Peer, what: &str, predicate: impl Fn(&MembershipState) -> bool) {
    wait_for_upto(peer, SOON, what, predicate).await;
}

/// [`wait_for`] with the bound named, for waits that outlast [`SOON`].
pub async fn wait_for_upto(
    peer: &Peer,
    bound: Duration,
    what: &str,
    predicate: impl Fn(&MembershipState) -> bool,
) {
    tokio::time::timeout(bound, async {
        loop {
            if predicate(&peer.node.membership()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    // Naming the node matters: every failure of this so far has been one node
    // out of five, and a message that does not say which one costs a rerun.
    .unwrap_or_else(|_| {
        panic!(
            "timed out after {bound:?} waiting for {what}, on {}",
            peer.id.fmt_short()
        )
    });
}

/// Waits for a proposal to be pending on `peer`, and answers with the log index
/// [`distlib_consensus::MembershipEvent::Approved`] names it by.
///
/// Waited for on the node that is about to approve it, not read from the one
/// that proposed it: an approval names an index its own node has to have applied
/// before it can sign against the membership that index produced.
pub async fn pending_on(peer: &Peer, what: &str) -> u64 {
    wait_for(peer, what, |membership| {
        membership.pending().next().is_some()
    })
    .await;
    let (proposal, _) = peer
        .node
        .membership()
        .pending()
        .next()
        .expect("just waited for one");
    proposal
}

/// Waits until `condition` holds, or gives up and says what it was waiting for.
///
/// For the things a test cannot see through the membership: each node derives
/// what it will talk to in a task of its own, subscribed to the same watch a
/// test waits on, so "node A applied the entry" does not yet mean "node B will
/// accept a connection". Waiting on the thing itself is the difference between
/// a test that is deterministic and one that passes when the machine is idle.
///
/// Retrying the *assertion* would be the other way to write this, and it is
/// worse: it lets a second mechanism satisfy the test while the one under test
/// does nothing — which is exactly what happened here, gossip supplying an
/// address the address book had failed to learn.
pub async fn until(what: &str, condition: impl Fn() -> bool) {
    until_upto(SOON, what, condition).await;
}

/// [`until`] with the bound named, for waits that outlast [`SOON`].
pub async fn until_upto(bound: Duration, what: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(bound, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}
