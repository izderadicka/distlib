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

/// Syncs once more with each neighbour the pump says may have missed
/// something — see `Pump::may_have_missed_a_write` (C31).
///
/// `start_sync` because it is the only way to ask iroh-docs for a round. It
/// dials the document's remembered peers too, at most five of them, and joins
/// gossip with them, so it is asked for only after this node wrote (C67).
///
/// **Not at once**: see [`SETTLE`].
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
