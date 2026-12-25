//! Which role this node has, a voter's or a follower's, and changing it
//! while the node runs.

use std::sync::{Arc, Mutex};

use distlib_core::{MemberId, NodeAddr, RawMemberId, lock};
use openraft::{Config, Raft, RaftMetrics, RaftNetworkFactory as _, error::Fatal};
use tokio::{sync::watch, task::JoinHandle};
use tracing::Instrument as _;

use super::{RaftStopped, ask_once_for_the_directory};
use crate::{
    gossip,
    raft::{
        LogStore, MemberlogClient, RaftNetworkFactoryImpl, Seat, StateMachineStore, TypeConfig,
        catch_up::{self, CatchUp},
        core_group,
        follower::{self, SharedSources, Sources, UpgradeRequired},
        network::TrustedCore,
    },
    state::MembershipState,
};

/// Whether this node votes from the start.
///
/// The log decides, once there is one. Before that, configuration does — the
/// same rule the allowlist follows, and for the same reason: a node cannot
/// read a log it has no way to reach.
///
/// **The projection alone is not enough (#194).** A follower that crashed
/// after following its promotion and before preparing it has a projection
/// naming it core, and no Raft that knows it: seated so, it would refuse
/// every leader for good. Unless Raft's own membership lists it, it starts
/// as a follower, and its first pass prepares the promotion.
pub(super) fn starts_as_core(
    state_machine: &StateMachineStore,
    me: MemberId,
    core: &[(MemberId, NodeAddr)],
) -> bool {
    // A node its group has passed cannot apply what the group decides (#183),
    // and one that said it speaks more than its build could vote a raise in
    // that it cannot follow (#211).
    if follower::needs_an_upgrade(state_machine, me).is_some() {
        return false;
    }
    if state_machine.promotion().is_some() {
        return true;
    }
    let membership = state_machine.membership();
    if membership.group_id().is_some() {
        let raft_membership = state_machine.raft_membership();
        let raft_membership = raft_membership.borrow();
        let raw = RawMemberId::from(me);
        raft_membership.voter_ids().any(|id| id == raw)
            || (membership.is_core(&me) && raft_membership.nodes().any(|(id, _)| *id == raw))
    } else {
        core.iter().any(|(member, _)| *member == me)
    }
}

/// Starts what the node's role at startup runs.
///
/// A voter reconciles the log's core group into Raft, which is what makes
/// `CoreGroupChanged` mean anything; the task works out for itself whether it
/// is the leader that may. A follower fetches the log instead.
pub(super) fn start_first_role(role: &Role) {
    let Some(raft) = role.seat.raft() else {
        if retired_and_expelled(&role.state_machine, role.me) {
            return;
        }
        start(
            &role.follow,
            tokio::spawn(
                follower::follow(role.following(), role.listens.clone()).in_current_span(),
            ),
        );
        return;
    };
    let asking =
        ask_once_for_the_directory(role.me, role.client.clone(), Arc::clone(&role.sources));
    let enacting = role.voting(raft);
    start(
        &role.core_group,
        // Joined rather than spawned beside it, so the one-shot ask lives and
        // dies with the task that is already tracked here. `enact` never
        // returns, so the join's only effect is to hold both under one handle.
        tokio::spawn(
            async move {
                tokio::join!(enacting, asking);
            }
            .in_current_span(),
        ),
    );
}

/// A task this node runs only while it has a particular role.
///
/// Shared and replaceable, because a role now changes while the node runs: a
/// promoted follower stops following and starts reconciling the core group,
/// and both handles have to be reachable from the task that does the promoting
/// *and* from [`MembershipNode::shutdown`].
pub(super) type RoleTask = Arc<Mutex<Option<JoinHandle<()>>>>;

/// Stops and forgets a role's task, if it is running.
pub(super) fn stop(task: &RoleTask) {
    if let Some(handle) = lock(task).take() {
        handle.abort();
    }
}

/// Hands a role's task over to be held for the life of the node.
fn start(task: &RoleTask, handle: JoinHandle<()>) {
    *lock(task) = Some(handle);
}

/// Everything a node needs in order to change role without restarting.
///
/// Held by the task rather than by the node: nothing here is any use to a node
/// whose role is not changing.
pub(super) struct Role {
    pub(super) me: MemberId,
    pub(super) config: Arc<Config>,
    pub(super) network: RaftNetworkFactoryImpl,
    /// The Raft log store, for each Raft this node builds on being promoted.
    ///
    /// A clone of the one a voter's openraft writes. Promotion preserves it:
    /// the leader may still remember entries this node acknowledged as a
    /// retained learner before its previous seat was vacated.
    pub(super) log: LogStore,
    pub(super) state_machine: StateMachineStore,
    pub(super) client: MemberlogClient,
    pub(super) sources: SharedSources,
    pub(super) expelled: watch::Sender<bool>,
    pub(super) upgrade_required: watch::Sender<Option<UpgradeRequired>>,
    pub(super) raft_stopped: watch::Sender<Option<RaftStopped>>,
    pub(super) listens: gossip::Hints,
    pub(super) seat: Seat,
    pub(super) trusted: TrustedCore,
    pub(super) catch_up: CatchUp,
    pub(super) follow: RoleTask,
    pub(super) core_group: RoleTask,
}

impl Role {
    /// What a seated node runs for as long as it holds `raft`: putting the
    /// log's core group into effect, reading the log itself whenever it hears
    /// from no leader, and reporting the Raft stopping for good. One task, so
    /// that standing down stops all three.
    fn voting(&self, raft: Raft<TypeConfig>) -> impl Future<Output = ()> + use<> {
        let catching = catch_up::catch_up_when_unheard(catch_up::Catching {
            me: self.me,
            raft: raft.clone(),
            state_machine: self.state_machine.clone(),
            client: self.client.clone(),
            sources: Arc::clone(&self.sources),
            catch_up: self.catch_up.clone(),
        });
        let reporting = report_when_raft_stops(raft.metrics(), self.raft_stopped.clone());
        let enacting = core_group::enact(raft, self.state_machine.clone(), self.network.clone());
        async move {
            tokio::join!(enacting, catching, reporting);
        }
    }

    /// What the follow loop is started with, built fresh each time: a node can
    /// be started as a follower, promoted, and demoted back again, and the
    /// loop is a new task on each pass.
    fn following(&self) -> follower::Following {
        follower::Following {
            me: self.me,
            state_machine: self.state_machine.clone(),
            client: self.client.clone(),
            sources: Arc::clone(&self.sources),
            expelled: self.expelled.clone(),
            upgrade_required: self.upgrade_required.clone(),
        }
    }
}

/// Sets `stopped` once the Raft these are the metrics of stops for good, and
/// ends; ends quietly when it is shut down, by standing down or by the node
/// stopping.
///
/// openraft publishes why its core quit, `Fatal::Stopped` for a shutdown,
/// before it closes the metrics; a panic closes them with nothing published.
async fn report_when_raft_stops(
    mut metrics: watch::Receiver<RaftMetrics<RawMemberId, NodeAddr>>,
    stopped: watch::Sender<Option<RaftStopped>>,
) {
    while metrics.changed().await.is_ok() {
        if metrics.borrow().running_state.is_err() {
            break;
        }
    }
    let fatal = match &metrics.borrow().running_state {
        Err(Fatal::Stopped) => return,
        Err(fatal) => fatal.clone(),
        Ok(()) => Fatal::Panicked,
    };
    tracing::error!(%fatal, "this node's raft stopped; the node stops so that it can be restarted");
    stopped.send_replace(Some(RaftStopped(fatal)));
}

/// Follows the log's answer to "does this node vote", for the life of the node.
///
/// One task rather than two because the two directions are mutually exclusive
/// and strictly alternating: a node is never waiting to be promoted and to be
/// demoted at the same time, and each transition is what makes the other one
/// reachable. Writing it as a sequence is also what keeps the ordering
/// guarantees each half needs — nothing can promote a node midway through
/// standing it down.
///
/// **As many times as the log says**, which was C12: this used to promote at
/// most once and demote at most once, and a node demoted and promoted again
/// stayed a follower while the log called it a voter. Going round again is
/// sound because promotion puts the node back exactly where a follower that
/// never voted starts for projection replay. Its existing Raft log is kept,
/// and the seating boundary protects the new seat during historical replay.
///
/// **Either half giving up ends the task**, so the loop never goes round on a
/// transition that did not happen. Today neither half can see its channel
/// close — the sender lives in the store this task holds a clone of, and
/// shutdown aborts the task rather than closing anything — but a `stand_down`
/// that returned without emptying the seat would otherwise be called again at
/// once, for ever.
pub(super) async fn serve_role(role: Role) {
    if role.seat.raft().is_none() && retired_and_expelled(&role.state_machine, role.me) {
        finish_expulsion(&role).await;
        return;
    }
    // Stopped at a raise when it started: nothing it reads can seat it.
    if role.upgrade_required.borrow().is_some() {
        return;
    }
    let mut seated_at = role.state_machine.promotion().map_or_else(
        || role.state_machine.membership().changed_at(),
        |promotion| promotion.at,
    );
    loop {
        if role.seat.raft().is_none() {
            let Some(at) = take_the_seat(&role).await else {
                return;
            };
            seated_at = at;
        }
        if !stand_down(&role, seated_at).await {
            return;
        }
    }
}

/// Waits for both application intent and a durable, uniform Raft removal
/// before standing down. Until then the old quorum still needs this node.
///
/// **Ordered, like its mirror, and for the same kind of reason:**
///
/// 1. **Stop reconciling**, before the Raft it reconciles goes away.
/// 2. **Empty the seat, then shut the Raft down.** In that order, so that the
///    moment a peer can no longer be answered is the moment this node stops
///    being a voter, rather than a window in which it answers with errors.
///    Shutting down matters on its own: a Raft left running campaigns for a
///    group that no longer counts its vote. **Not mutation-checked, and it
///    cannot be**: the handle is gone from the seat either way, so a Raft
///    that was shut down and one that was merely dropped look identical from
///    anywhere a test can stand. Deleting the call breaks nothing visible,
///    which is the reason to say so here rather than to delete it.
/// 3. **Point the follow cursor at what is already applied**, so the loop
///    picks up where the Raft left off instead of re-fetching the whole log.
/// 4. **Start following**, which is the part that matters — a demoted node
///    that does not follow freezes at the membership it held and goes on
///    enforcing that allowlist indefinitely.
///
/// The projection is *not* blanked, which is the asymmetry with promotion. It
/// is right already, having been built from the same log, and there is no
/// P1-22 window to climb back out of: a follower needs no consensus served to
/// it.
///
/// Expect this to take up to `follower::POLL` to have visible effect, because
/// gossip does not change sides — a demoted node keeps the announcing half it
/// had as a voter, so nothing pokes its new follow loop and the timer is what
/// it waits on.
///
/// Only a membership at least as new as `seated_at`, the one that seated this node,
/// can unseat it. A node catching up after promotion passes through older
/// ones — from a snapshot, or entries applied in more than one batch — and
/// those do not name it as core. Acting on one would stand it down, follow,
/// be promoted again and loop. It also covers a founder, which is not core
/// until it has founded.
///
/// Returns `true` once it has done it; `false` if the state machine went away,
/// as its mirror does.
async fn stand_down(role: &Role, seated_at: u64) -> bool {
    let mut memberships = role.state_machine.subscribe();
    let mut applied = role.state_machine.raft_membership();
    loop {
        {
            let seen = memberships.borrow_and_update();
            if may_retire(&seen, &applied.borrow_and_update(), role.me, seated_at) {
                break;
            }
        }
        let changed = tokio::select! {
            changed = memberships.changed() => changed,
            changed = applied.changed() => changed,
        };
        if changed.is_err() {
            tracing::error!(
                "the log stopped reporting membership; this node's role is no longer followed"
            );
            return false;
        }
    }
    tracing::info!("the log says this node no longer votes; standing down");

    stop(&role.core_group);
    if let Some(raft) = role.seat.vacate()
        && let Err(error) = raft.shutdown().await
    {
        // Kept going deliberately. The seat is already empty, so this node has
        // stopped being reachable as a voter whatever openraft's own task did
        // on the way out; refusing to start following on top of that would
        // leave it frozen, which is the failure being fixed.
        tracing::warn!(%error, "consensus did not shut down cleanly after demotion");
    }
    if let Err(error) = role.state_machine.resume_following().await {
        // Also not fatal: the cursor stays at zero and the first poll re-fetches
        // the log, which the fold refuses entry by entry and converges anyway.
        tracing::warn!(%error, "could not point the follow cursor at what is applied");
    }

    // The new group may be disjoint from startup configuration. Follow the
    // voters whose committed configuration authorized this retirement.
    let membership = role.state_machine.raft_membership().borrow().clone();
    let core = membership
        .voter_ids()
        .filter_map(|id| {
            Some((
                MemberId::try_from(id).ok()?,
                membership.membership().get_node(&id)?.clone(),
            ))
        })
        .collect();
    *lock(&role.sources) = Sources { core, leader: None };

    if !role.state_machine.membership().is_member(&role.me) {
        finish_expulsion(role).await;
        return false;
    }

    let listens = role.listens.clone();
    start(
        &role.follow,
        tokio::spawn(follower::follow(role.following(), listens).in_current_span()),
    );
    tracing::info!("this node is now a follower");
    true
}

/// Keep the retirement responder alive until a voter confirms cleanup. In
/// particular, do not start the ordinary follower loop: its application-level
/// refusal would tell the CLI to exit before the leader could acknowledge it.
async fn finish_expulsion(role: &Role) {
    let mut network = role.network.clone();
    tracing::warn!(member = %role.me, "this node was expelled; waiting for a voter to confirm Raft learner cleanup before exiting");
    loop {
        for (id, addr) in follower::read(&role.sources).candidates(role.me) {
            let client = network.new_client(RawMemberId::from(id), &addr).await;
            if tokio::time::timeout(core_group::RETRY, client.forget_me()).await == Ok(true) {
                role.expelled.send_replace(true);
                return;
            }
        }
        tracing::debug!(member = %role.me, "no voter confirmed Raft learner cleanup; retrying");
        tokio::time::sleep(core_group::RETRY).await;
    }
}

/// Whether `me` once voted and the log has expelled it: on a restart it
/// waits for its cleanup to be confirmed rather than following.
fn retired_and_expelled(state_machine: &StateMachineStore, me: MemberId) -> bool {
    let membership = state_machine.membership();
    membership.group_id().is_some()
        && !membership.is_member(&me)
        && state_machine.raft_membership().borrow().log_id().is_some()
}

/// Application intent alone is insufficient. Both views must have reached
/// the seating boundary, and the durable Raft configuration must be uniform
/// and exclude this node. Joint configurations still require the old quorum.
fn may_retire(
    wanted: &MembershipState,
    applied: &openraft::StoredMembership<RawMemberId, NodeAddr>,
    me: MemberId,
    seated_at: u64,
) -> bool {
    wanted.group_id().is_some()
        && wanted.changed_at() >= seated_at
        && !wanted.is_core(&me)
        && applied.log_id().is_some_and(|id| id.index >= seated_at)
        && applied.membership().get_joint_config().len() == 1
        && !applied.voter_ids().any(|id| id == RawMemberId::from(me))
}

/// A Raft for this node, over its stores, as a voter starts one or a promoted
/// node does.
pub(super) async fn new_raft(
    role: &Role,
) -> std::result::Result<Raft<TypeConfig>, Box<openraft::error::Fatal<RawMemberId>>> {
    Raft::new(
        RawMemberId::from(role.me),
        Arc::clone(&role.config),
        role.network.clone(),
        role.log.clone(),
        role.state_machine.clone(),
    )
    .await
    .map_err(Box::new)
}

/// Waits for the log to say this node votes, and then makes that true.
///
/// The other half of promotion; the first is [`crate::raft::core_group`] on
/// the leader, which adds this node as a learner and then as a voter. Neither
/// half can go first: openraft will not make a node a voter until it is a
/// learner it can replicate to, and this node cannot be replicated to until it
/// has a Raft. So the *log* is the rendezvous — the leader enacts what the
/// committed `CoreGroupChanged` says, and this node reads the same entry and
/// sits down.
///
/// **Ordered, and the order is the whole of it:**
///
/// 1. **Stop following.** The follow loop and a Raft both write the state
///    machine; leaving both running would interleave two pictures of the log.
/// 2. **Persist who to trust during replay**, from the signed desired core and
///    the core immediately before this node was promoted — step 3 resets that
///    projection, and step 4
///    leaves a node with no voters of its own for as long as it takes to be
///    caught up. See [`TrustedCore`].
/// 3. **Blank the state machine, preserving the Raft log.** The leader may
///    still track this node as a retained learner, so acknowledged entries
///    cannot disappear. The projection is replayed from the preserved log and
///    subsequent replication. `seated_at` prevents historical demotions from
///    unseating this promotion. See [`StateMachineStore::reset_for_promotion`].
/// 4. **Build the Raft and sit down.** `Raft::new` reads the applied state
///    once, at construction, which is why step 3 cannot come after it.
/// 5. **Start reconciling**, so this node does its share of putting later
///    core-group changes into effect once it is leader material.
///
/// Returns the `changed_at` of the membership that seated it; `None` if it
/// could not, or if the state machine went away.
async fn take_the_seat(role: &Role) -> Option<u64> {
    let Role {
        me,
        state_machine,
        seat,
        trusted,
        follow,
        core_group,
        ..
    } = role;

    let mut memberships = state_machine.subscribe();
    let seated_at = loop {
        let core_at = {
            let seen = memberships.borrow_and_update();
            seen.is_core(me).then(|| seen.changed_at())
        };
        if let Some(at) = core_at {
            break at;
        }
        if memberships.changed().await.is_err() {
            tracing::error!("membership channel closed");
            return None;
        }
    };
    tracing::info!("the log says this node votes now; taking a seat in consensus");

    stop(follow);
    // A disjoint replacement still needs its old leader, but referrals only
    // locate log sources. Authority comes exclusively from the signed fold:
    // the desired core and the core immediately before this node's promotion.
    let promotion = match state_machine.prepare_promotion(*me).await {
        Ok(promotion) => promotion,
        Err(error) => {
            // Left a follower, and a working one: the seat stays empty, so the
            // protocols go on refusing and the projection is whatever was last
            // written. What is lost is the follow loop, which has already been
            // stopped — so this node is frozen at the membership it holds until it
            // is restarted, which is the honest outcome of a disk that will not
            // take a write.
            tracing::error!(%error, "could not clear this node's state to be promoted");
            return None;
        }
    };
    trusted.replace(promotion.voters);

    let raft = match new_raft(role).await {
        Ok(raft) => raft,
        Err(error) => {
            tracing::error!(%error, "could not start consensus after being promoted");
            return None;
        }
    };

    seat.take(raft.clone());
    start(
        core_group,
        tokio::spawn(role.voting(raft).in_current_span()),
    );
    tracing::info!("this node is now a voter");
    Some(seated_at)
}

#[cfg(test)]
mod raft_stop_tests {
    use super::*;

    /// Runs the reporter over `published`, then closes the metrics as
    /// openraft does when its core quits; answers what was reported.
    async fn reported_after(published: Option<Fatal<RawMemberId>>) -> Option<RaftStopped> {
        let (metrics, watched) = watch::channel(RaftMetrics::new_initial(RawMemberId::from(1)));
        let (stopped, _) = watch::channel(None);
        let reporting = tokio::spawn(report_when_raft_stops(watched, stopped.clone()));
        if let Some(fatal) = published {
            metrics.send_modify(|current| current.running_state = Err(fatal));
        }
        drop(metrics);
        reporting.await.expect("the reporter does not panic");
        stopped.borrow().clone()
    }

    #[tokio::test]
    async fn a_shutdown_is_not_reported() {
        assert!(reported_after(Some(Fatal::Stopped)).await.is_none());
    }

    #[tokio::test]
    async fn metrics_closed_with_nothing_published_are_reported_as_a_panic() {
        let reported = reported_after(None).await.expect("reported");
        assert_eq!(reported.0, Fatal::Panicked);
    }

    #[tokio::test]
    async fn any_other_fatal_error_is_reported() {
        let reported = reported_after(Some(Fatal::Panicked))
            .await
            .expect("reported");
        assert_eq!(reported.0, Fatal::Panicked);
    }
}

#[cfg(test)]
mod retirement_tests;
