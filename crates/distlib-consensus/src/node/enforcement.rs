//! Carrying the membership to the allowlist and the address book, and
//! closing the connections it no longer allows.

use std::collections::BTreeMap;

use distlib_core::{MemberId, NodeAddr};
use distlib_net::{AddressBook, AllowlistHooks, AllowlistWriter};
use tokio::{sync::watch, task::JoinHandle};
use tracing::Instrument as _;

use super::roles::Role;
use crate::{
    raft::{StateMachineStore, catch_up::CatchUp},
    state::MembershipState,
};

/// Starts [`follow_membership`], and answers with the membership it enforces.
pub(super) fn enforce_membership(
    role: &Role,
    writer: AllowlistWriter,
    addresses: AddressBook,
    hooks: AllowlistHooks,
) -> (JoinHandle<()>, watch::Receiver<MembershipState>) {
    // Starts from what the log holds: until the router serves, nobody can
    // connect to be refused.
    let (enforced_tx, enforced) = watch::channel(role.state_machine.membership());
    let task = tokio::spawn(
        follow_membership(
            role.state_machine.clone(),
            role.catch_up.clone(),
            writer,
            addresses,
            hooks,
            enforced_tx,
        )
        .in_current_span(),
    );
    (task, enforced)
}

/// Carries every membership change from the log to the allowlist.
///
/// The one place where consensus and the transport meet. It runs until the
/// state machine is dropped, which only happens when the node shuts down.
pub(super) async fn follow_membership(
    state_machine: StateMachineStore,
    catch_up: CatchUp,
    writer: AllowlistWriter,
    addresses: AddressBook,
    hooks: AllowlistHooks,
    enforced: watch::Sender<MembershipState>,
) {
    let mut memberships = state_machine.subscribe();
    let mut raft_memberships = state_machine.raft_membership();
    let mut catch_up_views = catch_up.subscribe();
    // What this task last published, so it can tell a core node that has
    // *moved* from one it is merely seeing again. Empty at startup, which is
    // right: there are no connections yet to be pointing anywhere stale.
    let mut published: BTreeMap<MemberId, NodeAddr> = BTreeMap::new();

    loop {
        // Read before waiting, so a node that applied entries before this task
        // started enforces them immediately rather than at the next change —
        // which for a quiet group could be a very long time.
        let membership = memberships.borrow_and_update().clone();
        // Install the Raft-only exception before revoking application access.
        // Both watches publish after storage commits, including Raft-only
        // entries, so cleanup also closes obsolete Raft connections.
        let raft_membership = raft_memberships.borrow_and_update().clone();
        catch_up_views.borrow_and_update();
        hooks.set_raft_peers(
            raft_membership
                .nodes()
                .filter_map(|(id, _)| MemberId::try_from(*id).ok())
                .chain(
                    state_machine
                        .promotion()
                        .into_iter()
                        .flat_map(|promotion| promotion.voters),
                )
                .chain(catch_up.admitted(state_machine.last_applied_index())),
        );

        let replaying = state_machine
            .promotion()
            .is_some_and(|promotion| membership.changed_at() < promotion.at);
        if membership.group_id().is_some() && !replaying {
            // Where the voters are, from the same source that decides who they
            // are. Empty on a follower, which holds no `StoredMembership` of
            // its own — it learns the same addresses from the core nodes that
            // serve it the log.
            //
            // Before the allowlist, deliberately: publishing *who* this node
            // will talk to while it still cannot say *where* they are leaves a
            // window in which anything reacting to the allowlist dials an id
            // that resolves to nothing. Doing it in this order means one
            // observable event — the allowlist changing — implies both.
            let core: BTreeMap<MemberId, NodeAddr> =
                state_machine.core_addresses().into_iter().collect();
            addresses.learn_all(core.iter().map(|(member, addr)| (*member, addr)));
            let_go_of_the_moved(&published, &core, &hooks);
            published = core;

            let members: Vec<MemberId> = membership.allowlist().collect();
            tracing::debug!(count = members.len(), "allowlist derived from the log");
            writer.replace(members);
        } else {
            // A blank or historically replayed projection must not replace
            // either bootstrap membership or the newer pre-promotion allowlist.
            tracing::debug!(
                replaying,
                "holding the allowlist until the membership projection is current"
            );
        }
        // Only now: whoever reads the membership can rely on it being enforced.
        if !replaying {
            enforced.send_replace(membership);
        }

        let changed = tokio::select! {
            changed = memberships.changed() => changed,
            changed = raft_memberships.changed() => changed,
            changed = catch_up_views.changed() => changed,
        };
        if changed.is_err() {
            tracing::error!("the log stopped reporting membership; the allowlist stays as it is");
            return;
        }
    }
}

/// Closes every connection to a core node the log has just moved.
///
/// Knowing the new address is not enough, and this is the half of P1-23 that
/// only an end-to-end test could have found. A node that is killed — which is
/// what a machine being renumbered looks like from outside — sends no close
/// frame, so its peers keep a connection that still reads as open to a socket
/// with nothing behind it. While they do, iroh will not reach that endpoint id
/// anywhere else: the dial goes to the pinned path and times out, forever,
/// however often it is retried and whatever address is handed to it. Measured
/// on the real thing: the leader dialled the correct new address every 52
/// milliseconds for thirty seconds and never once connected. With this, the
/// same test converges in about a second.
///
/// So the log moving a member is the signal to let go of what we hold — and it
/// goes through [`AllowlistHooks`] rather than [`Connections`] because that map
/// holds only the connections this codebase opened. The one that pins the path
/// is usually iroh-gossip's, which we have no handle on at all; every
/// connection the endpoint makes or accepts passes through the hooks, so they
/// are the only place that can reach it. `distlib-net`'s `tests/moved.rs` is
/// the demonstration, down at the level where the behaviour lives.
///
/// Nothing tells [`Connections`] separately. Closing a connection is enough:
/// its cache drops one that is no longer live and dials a fresh one, which is
/// what that check is for. Removing the entry as well passed every test with
/// the line deleted, which is the definition of code nothing is holding up.
///
/// On every node, not only the leader. A follower fetching the log over
/// `distlib/memberlog/0` holds exactly the same stale handle, and it has no
/// [`crate::raft::core_group`] loop to notice.
fn let_go_of_the_moved(
    published: &BTreeMap<MemberId, NodeAddr>,
    core: &BTreeMap<MemberId, NodeAddr>,
    hooks: &AllowlistHooks,
) {
    for (member, addr) in core {
        // `is_some_and`, so a member seen for the first time is not "moved".
        if published.get(member).is_some_and(|was| was != addr) {
            let closed = hooks.close_connections_to(*member);
            tracing::info!(%member, closed, "the log moves a core node; letting go of it");
        }
    }
}
