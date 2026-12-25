//! Telling the group that the log has moved, and where members are (§4.2).
//!
//! The entries themselves are fetched ([`crate::raft::memberlog`]), and that is
//! where they are verified. "The log reaches index N" is a hint and needs no
//! security: too high costs a follower a fetch that finds nothing, too low is
//! ignored.
//!
//! Gossip is best effort, so the follow loop keeps a timer of its own and this
//! only makes it prompt. It is what spares three to seven core nodes a
//! connection or a brisk poll from each of thousands of members.

use std::time::Duration;

use bytes::Bytes;
use distlib_core::{GroupId, MemberId, NodeAddr, SignedAddress};
use futures_lite::StreamExt as _;
use iroh::{Endpoint, SecretKey, Watcher as _};
use iroh_gossip::{
    api::{Event, GossipReceiver, GossipSender},
    proto::TopicId,
};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use distlib_net::Directory;

use crate::{raft::state_machine::StateMachineStore, state::MembershipState};

/// Why the follow loop should look at the log again.
///
/// Carries the index rather than only poking, so a follower that already holds
/// what was announced can go back to waiting instead of spending a round trip
/// finding out it was up to date.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hint {
    /// Somebody says the log reaches this index.
    ///
    /// Their claim, not a fact — see the module docs. It is compared against
    /// this node's own cursor and used for nothing else.
    Reaches(u64),

    /// Something happened that may have hidden announcements from this node.
    ///
    /// No index to compare, so the only safe reading is "go and look": there is
    /// no way to tell what was missed while it could not hear.
    MayHaveMissed,
}

/// The channel a follow loop waits on.
pub type Hints = watch::Receiver<Hint>;

/// What a core node says when its log advances.
///
/// An enum rather than a bare `u64` for the reason `memberlog::Request` is one:
/// postcard writes a variant discriminant, so a second kind of announcement
/// later leaves this one's encoding alone.
#[derive(Debug, Serialize, Deserialize)]
enum Announcement {
    /// The sender has applied the log up to this index.
    Applied { up_to: u64 },

    /// Where a member says it can be reached. Signed, unlike [`Self::Applied`]:
    /// others will dial it, and `Message::delivered_from` names the neighbour
    /// that passed a message on, not its author. See [`SignedAddress`].
    ReachableAt(Box<SignedAddress>),
}

/// The gossip topic a group talks on.
///
/// The group id itself: both are 32 bytes, it is already the group's name, and
/// deriving it any other way would be a second thing to agree on.
pub fn topic_for(group: GroupId) -> TopicId {
    TopicId::from_bytes(*group.as_bytes())
}

/// Every other member this node knows how to reach, and where: a core member's
/// address is in the log, anybody else's is known once they announced it.
///
/// **The one rule for whom to dial**, for the membership topic and the
/// catalogue. A member with no address must not be dialled: in iroh-gossip one
/// failed dial strands that peer on every topic until it dials us (C25).
pub fn reachable<'a>(
    membership: &'a MembershipState,
    me: MemberId,
    directory: &'a Directory,
) -> impl Iterator<Item = (MemberId, NodeAddr)> + 'a {
    let core = membership.core();
    membership
        .allowlist()
        .filter(move |member| *member != me)
        .filter_map(move |member| {
            let addr = core
                .get(&member)
                .cloned()
                .or_else(|| directory.address_of(member))?;
            Some((member, addr))
        })
}

/// Announces this node's applied index whenever the membership changes.
///
/// Runs on core nodes. Triggered by the membership rather than by every entry,
/// because that is what a follower is waiting to hear about — Raft's blank
/// entries move the log without moving anything a follower would derive.
pub async fn announce_log(state_machine: StateMachineStore, sender: &GossipSender) {
    let mut memberships = state_machine.subscribe();
    loop {
        // Read before waiting, so a node that applied entries before this task
        // started announces them rather than staying quiet until the next
        // change.
        let up_to = state_machine.last_applied_index();
        if up_to > 0 {
            broadcast(sender, &Announcement::Applied { up_to }).await;
        }

        if memberships.changed().await.is_err() {
            // Unreachable while this task holds the state machine, which owns
            // the sender — so getting here means something has gone wrong that
            // this node cannot see. Loud, because the silent version of it is a
            // group whose followers quietly stop being told anything.
            tracing::error!("the membership channel closed; this node will announce nothing more");
            return;
        }
    }
}

/// The least time between two address announcements from this node.
///
/// A floor rather than a schedule: nothing announces on a timer. It exists
/// because one of the triggers is a neighbour arriving, and in a group the size
/// §2 allows for — thousands of members against three to seven core nodes —
/// neighbours arrive in bursts. Without the floor, a node joining a busy swarm
/// would broadcast once per neighbour it acquires.
const LEAST_BETWEEN_ANNOUNCEMENTS: Duration = Duration::from_secs(5);

/// Tells the group where this node can be reached, and keeps telling it. Every
/// member runs it: a follower's address is nowhere in the log (P2-14).
///
/// It speaks when it joins the topic, when its own address changes, and **when
/// it hears where somebody new is**, who has probably not heard of this node
/// either. A new neighbour is not a trigger: two members who cannot resolve
/// each other never become neighbours.
///
/// There is no timer, and it falls silent: a member repeating an address
/// already held is no change to [`Directory::learn`], so it does not wake this
/// loop, and a newcomer is news once to each node.
pub async fn announce_address(
    endpoint: &Endpoint,
    secret: &SecretKey,
    state_machine: &StateMachineStore,
    sender: &GossipSender,
    mut newcomers: watch::Receiver<u64>,
    said: &watch::Sender<Option<SignedAddress>>,
) {
    let mut addresses = endpoint.watch_addr().stream();

    loop {
        // iroh's own answer about where this node is, which is not the same as
        // what it bound: a bound socket may be `0.0.0.0`, and what peers need
        // is what iroh has actually discovered about itself.
        let addr = NodeAddr::from(&endpoint.addr());
        if !addr.is_empty() {
            match SignedAddress::sign(secret, addr, state_machine.position()) {
                Ok(signed) => {
                    // Only news wakes the heartbeat: a restatement is the same
                    // bytes, and re-sent on every newcomer this hears of.
                    said.send_if_modified(|held| {
                        let news = held.as_ref() != Some(&signed);
                        if news {
                            *held = Some(signed.clone());
                        }
                        news
                    });
                    broadcast(sender, &Announcement::ReachableAt(Box::new(signed))).await;
                }
                // Signing is an ed25519 operation over a short message and the
                // encoding cannot realistically fail, so this is not a
                // condition to handle — but it would leave this node
                // unreachable, which is too quiet a way to fail.
                Err(error) => tracing::error!(%error, "could not sign this node's address"),
            }
        }

        // The floor comes before the wait, not after it, so a reason arriving
        // once the floor has passed is acted on at once rather than delayed by
        // it. Both channels keep their latest value, so a reason that arrives
        // *during* the floor is still waiting afterwards.
        tokio::time::sleep(LEAST_BETWEEN_ANNOUNCEMENTS).await;
        tokio::select! {
            moved = addresses.next() => if moved.is_none() {
                tracing::debug!("the endpoint stopped reporting its address; announcing no more");
                return;
            },
            newcomer = newcomers.changed() => if newcomer.is_err() {
                tracing::debug!("nothing is learning addresses any more; announcing no more");
                return;
            },
        }
    }
}

/// Encodes and sends one announcement, saying so if it cannot.
///
/// Neither failure is retried: gossip is best-effort by design, the follow
/// loop's own timer is the guarantee behind `Applied`, and the next arrival is
/// the guarantee behind `ReachableAt`.
async fn broadcast(sender: &GossipSender, announcement: &Announcement) {
    let encoded = match postcard::to_stdvec(announcement) {
        Ok(encoded) => encoded,
        Err(error) => {
            tracing::warn!(%error, "could not encode an announcement");
            return;
        }
    };
    match sender.broadcast(Bytes::from(encoded)).await {
        Ok(()) => tracing::debug!(?announcement, "announced"),
        Err(error) => tracing::debug!(%error, "could not announce"),
    }
}

/// Hears what the group says: where its members are, and how far the log goes.
///
/// Every member listens, a core node for the addresses it serves as the group's
/// directory. It drops `Applied` as soon as it is decoded, since Raft tells it
/// that and thousands of members may be announcing.
pub async fn listen(
    mut receiver: GossipReceiver,
    hints: watch::Sender<Hint>,
    directory: Directory,
    is_core: bool,
) {
    while let Some(event) = receiver.next().await {
        let hint = match event {
            Ok(Event::Received(message)) => {
                match postcard::from_bytes::<Announcement>(&message.content) {
                    Ok(Announcement::ReachableAt(signed)) => {
                        note_where_a_member_is(&directory, &signed, message.delivered_from);
                        continue;
                    }

                    // A core node learns the log through Raft, so this says
                    // nothing it does not already know.
                    Ok(Announcement::Applied { .. }) if is_core => continue,
                    Ok(Announcement::Applied { up_to }) => {
                        tracing::debug!(up_to, from = %message.delivered_from, "heard an announcement");
                        Hint::Reaches(up_to)
                    }

                    // A member running something else, or a future version.
                    // Worth a line: a group where this happens constantly is
                    // one running two versions of the protocol.
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            from = %message.delivered_from,
                            "ignoring an announcement that did not decode"
                        );
                        continue;
                    }
                }
            }

            // Messages were dropped before this node read them, and gossip does
            // not replay. There is no index to compare, so the only safe
            // reading is that something may have been missed.
            Ok(Event::Lagged) => {
                tracing::warn!("fell behind on gossip; fetching rather than guessing");
                Hint::MayHaveMissed
            }

            // The first moment this node can hear a given peer. Anything
            // announced before now went past it, and there is no way to know
            // what — so look.
            Ok(Event::NeighborUp(_)) => Hint::MayHaveMissed,

            // A neighbour has gone. Whatever it would have relayed goes
            // unheard, so this is the same "look" as any other gap — and it is
            // what an expelled member sees first, since the group closing its
            // connections is how it finds out at all.
            Ok(Event::NeighborDown(_)) => Hint::MayHaveMissed,

            Err(error) => {
                // This node has just lost its prompt updates and is back to the
                // timer. Not fatal, but not routine either.
                tracing::warn!(%error, "gossip stream failed; falling back to the poll");
                return;
            }
        };

        // Nothing on a core node follows the log, so there is nobody to tell.
        if is_core {
            continue;
        }
        if hints.send(hint).is_err() {
            tracing::debug!("nothing is following the log any more; stopping");
            return;
        }
    }
}

/// Folds one address announcement into the directory.
///
/// Nothing here fails the listener. A statement that does not verify is data —
/// these arrive relayed, by whoever happened to carry them — and one that is
/// merely older than what is held is ordinary on a best-effort broadcast.
fn note_where_a_member_is(
    directory: &Directory,
    signed: &SignedAddress,
    relayed_by: iroh::EndpointId,
) {
    match directory.learn(signed) {
        Ok(true) => tracing::debug!(member = %signed.member(), "learned where a member is"),
        Ok(false) => {
            tracing::trace!(member = %signed.member(), "nothing new about where a member is")
        }
        // Worth a warning rather than a debug line: somebody on this topic is
        // announcing addresses for a member that did not sign them.
        Err(error) => tracing::warn!(
            %error,
            from = %relayed_by,
            "ignoring an address announcement that did not verify"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::golden::{assert_golden, signed_address, signed_address_hex};

    #[test]
    fn announcement_encodings_are_fixed() {
        assert_golden(&Announcement::Applied { up_to: 5 }, "0005");
        assert_golden(
            &Announcement::ReachableAt(Box::new(signed_address())),
            &format!("01{}", signed_address_hex()),
        );
    }
}
