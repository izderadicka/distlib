//! Fetching the entries' content that no peer offered.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use distlib_consensus::MembershipState;
use distlib_core::ContentHash;
use futures_lite::stream::StreamExt as _;
use iroh::EndpointId;
use iroh_blobs::{
    Hash, HashAndFormat,
    api::{
        Store as BlobStore,
        downloader::{Downloader, Shuffled},
        proto::BlobStatus,
    },
};
use iroh_docs::{api::Doc, store::Query};
use tokio::{sync::watch, time::Instant};

use super::peers::{Repairing, sync_with};
use crate::{
    changes::News,
    error::{Result, SyncError},
};

/// What the content sweep fetches with, and whom it tells when it has.
pub(super) struct Fetching {
    pub(super) blobs: BlobStore,
    pub(super) downloader: Downloader,
    pub(super) news: News,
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
pub(super) const MISSING_QUEUED: usize = 10_000;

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
pub(super) async fn fetch_content_nobody_offered(
    doc: Doc,
    fetching: Fetching,
    repairing: Repairing,
) {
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
