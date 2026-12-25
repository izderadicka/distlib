//! The group's gossip topic: joining it once there is a group.

use distlib_core::{MemberId, SignedAddress};
use distlib_net::Directory;
use iroh::{Endpoint, SecretKey};
use iroh_gossip::net::Gossip;
use tokio::{sync::watch, task::JoinHandle};
use tracing::Instrument as _;

use super::roles::Role;
use crate::{gossip, raft::StateMachineStore};

/// Joins the group's gossip topic, and answers with the task and where this
/// node's own address statements will appear.
///
/// The topic is the group's id, so this cannot join until there is a group. A
/// founder has none for the moment before it founds one, and a new follower
/// has none until its first fetch — so the task waits for one rather than the
/// caller having to order any of that.
pub(super) fn spawn_join_topic(
    role: &Role,
    swarm: Gossip,
    endpoint: &Endpoint,
    directory: &Directory,
    hints: &watch::Sender<gossip::Hint>,
) -> (JoinHandle<()>, watch::Receiver<Option<SignedAddress>>) {
    let (said, own_address) = watch::channel(None);
    let joining = join_topic(
        swarm,
        role.state_machine.clone(),
        role.me,
        role.seat.raft().is_some(),
        hints.clone(),
        TopicParts {
            endpoint: endpoint.clone(),
            // The endpoint's key *is* this member's key — it is what the
            // allowlist checks on every connection — so an announcement is
            // signed by the same identity the group already authenticates.
            secret: endpoint.secret_key().clone(),
            directory: directory.clone(),
            said,
        },
    );
    (tokio::spawn(joining.in_current_span()), own_address)
}

/// What [`join_topic`] needs beyond the log, bundled because the parameter list
/// would otherwise run past what CLAUDE.md allows — and because these three
/// travel together: they are what it takes to say where this node is and to
/// write down where everyone else is.
struct TopicParts {
    endpoint: Endpoint,
    secret: SecretKey,
    directory: Directory,
    /// Where each address statement is kept once signed — see
    /// [`MembershipNode::own_address`](super::MembershipNode::own_address).
    said: watch::Sender<Option<SignedAddress>>,
}

/// Joins the group's gossip topic once there is a group, and stays on it: a
/// core node announces how far the log goes, a follower listens and wakes its
/// follow loop, and one has to join to do either.
///
/// Gossip needs somebody to begin with, and the log names the members, which is
/// why this waits for one.
async fn join_topic(
    swarm: Gossip,
    state_machine: StateMachineStore,
    me: MemberId,
    is_core: bool,
    hints: watch::Sender<gossip::Hint>,
    joining: TopicParts,
) {
    let TopicParts {
        endpoint,
        secret,
        directory,
        said,
    } = joining;
    let mut memberships = state_machine.subscribe();
    let group = loop {
        if let Some(group) = memberships.borrow_and_update().group_id() {
            break group;
        }
        if memberships.changed().await.is_err() {
            tracing::error!("membership channel closed");
            return;
        }
    };

    // Everyone else in the group that this node can reach. A member without an
    // address must not be named: the dial fails, and that strands them on every
    // topic until they dial us (C25). The catalogue offers each member once its
    // address is heard.
    let bootstrap = gossip::reachable(&memberships.borrow_and_update(), me, &directory)
        .map(|(member, _)| member.endpoint_id())
        .collect();

    let topic = match swarm.subscribe(gossip::topic_for(group), bootstrap).await {
        Ok(topic) => topic,
        Err(error) => {
            // The poll still stands, so this is a lost optimisation rather
            // than a lost node.
            tracing::warn!(%error, "could not join the group's gossip topic");
            return;
        }
    };
    tracing::debug!(%group, "joined the group's gossip topic");

    // Both halves on both roles: everyone announces its address, as a
    // follower's is written down nowhere else, and everyone hears the others'.
    let (sender, receiver) = topic.split();

    // None of these three returns while the node is running; the task is
    // stopped by being aborted, like the rest of the node's tasks.
    tokio::join!(
        gossip::announce_address(
            &endpoint,
            &secret,
            &state_machine,
            &sender,
            directory.learned(),
            &said,
        ),
        async {
            if is_core {
                gossip::announce_log(state_machine.clone(), &sender).await;
            }
        },
        gossip::listen(receiver, hints, directory, is_core),
    );
}
