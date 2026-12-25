//! Offering the document the members whose addresses this node learns, and
//! syncing with them again when something was missed.

use std::{collections::HashMap, time::Duration};

use distlib_consensus::{MembershipState, gossip::reachable};
use distlib_core::MemberId;
use distlib_net::Directory;
use iroh::{EndpointAddr, EndpointId};
use iroh_blobs::Hash;
use iroh_docs::api::Doc;
use rand::seq::IndexedRandom as _;
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};

/// What the content sweep looks for content with: who may serve it, and
/// what the pump says arrived without it.
pub(super) struct Repairing {
    pub(super) membership: watch::Receiver<MembershipState>,
    pub(super) me: MemberId,
    pub(super) directory: Directory,
    pub(super) missed: mpsc::Receiver<Hash>,
}

/// Syncs once more, after [`SETTLE`], with each neighbour the pump says may
/// have missed something: see `Pump::may_have_missed_a_write` (C31).
///
/// By `start_sync`, the only way to ask iroh-docs for a round. It dials up to
/// five remembered peers too, and joins gossip with them, so it is asked for
/// only after this node wrote (C67).
pub(super) async fn sync_again_when_asked(
    doc: Doc,
    mut asked: mpsc::UnboundedReceiver<EndpointId>,
) {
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
/// The side that accepted a round holds it as running for a few tens of
/// milliseconds after the other has finished. A round asked for within that is
/// refused as `AlreadySyncing`, and iroh-docs then keeps its own round with
/// that peer marked as running, so every later one between the two is refused
/// until one restarts (`iroh-docs-0.101.0` `engine/live.rs:498`).
const SETTLE: Duration = Duration::from_secs(1);

/// How often the document's peers are offered again regardless: the backstop,
/// and the longest between two repair rounds.
///
/// Long, because changes travel over gossip and the rounds with each new
/// neighbour, and an offer is not cheap: iroh-docs dials every peer given and
/// syncs with it (phase 4's 4b-6). This is for a split nothing signals, as of a
/// group of four into two pairs that each still have a neighbour.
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
/// A node joining a group learns several addresses within a moment, and an
/// offer dials each peer it is given; two nodes that sync at each other abort
/// one attempt. This turns a burst into one offer, and loses nothing, since the
/// signal is a watch.
const LEAST_BETWEEN_OFFERS: Duration = Duration::from_secs(2);

/// Re-offers the document's peers, promptly when there is news and every
/// [`BACKSTOP`] regardless. Ends when the node shuts down, once `opened`'s
/// receivers go.
///
/// An address just learned offers that member alone. A membership change or the
/// backstop offers [`REPAIR_PEERS`] members at random too, since the node that
/// introduced two members may have gone.
pub(super) async fn offer_peers_as_they_are_learned(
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
    // arm, so on its own it measures an *idle* gap, and a group whose members
    // keep moving would never repair anything. With this, [`BACKSTOP`] is the
    // longest between two repairs, whatever happens in between.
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

/// The members to start syncing with: everyone this node can reach, not only
/// the core group, so that followers find each other without it.
///
/// **Only members there is an address for**: a peer named by id alone costs a
/// dial and a gossip join that cannot succeed, and their retries. At first that
/// is the core group, whose addresses the log has;
/// [`offer_peers_as_they_are_learned`] adds the others. The rule is consensus's
/// [`reachable`], which the membership topic follows too.
pub(super) fn sync_with(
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
    use std::collections::HashSet;

    use iroh::SecretKey;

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
}
