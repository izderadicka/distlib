//! Probes (phase 5's D11 and D12): every `probe_every_secs`, a random chunk of
//! an item this node holds is asked of one of the others obliged to hold it,
//! custodians and creator (5f-3), that announces it. One probe in four re-checks a suspect instead. A failure is
//! recorded in the catalogue; this node's next pass of that custodian clears
//! it.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError, Weak},
    time::{Duration, SystemTime},
};

use distlib_consensus::MembershipState;
use distlib_core::{ContentHash, ItemId, MemberId, ProbeFailure};
use distlib_net::{Blobs, NetError, blobs::Probed};
use distlib_store::{Store, StoreError};
use distlib_sync::{Availability, Catalogue, Holdings, RecordedFailure, SyncError};
use serde::Serialize;
use tokio::{
    sync::{Mutex as AsyncMutex, watch},
    task::JoinHandle,
};
use tracing::Instrument as _;

use crate::{
    Coverage, Custody,
    failed_copies::{failure_window, left_in_window},
};

/// How long a probe waits to connect, and then for its chunk.
pub const PROBE_WITHIN: Duration = Duration::from_secs(30);

/// How the probes this node made since it started came out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct ProbeCounts {
    pub passed: u64,
    pub failed: u64,
    /// The custodian could not be reached.
    pub skipped: u64,
}

/// What probes are chosen and made from.
pub struct ProbeSources {
    pub me: MemberId,
    /// Who the custodians of each item are.
    pub custody: Custody,
    /// Who has low coverage: a suspect.
    pub coverage: Coverage,
    /// The group's settings, and who pledges the minimum.
    pub membership: watch::Receiver<MembershipState>,
    /// An item's files.
    pub store: Store,
    /// This node's copies, and the probe itself.
    pub blobs: Blobs,
    /// Who announces what.
    pub availability: Availability,
    /// What this node holds.
    pub holdings: Holdings,
    /// Where failures are recorded.
    pub catalogue: Catalogue,
}

/// This node's probes, made in the background, and at once when asked.
#[derive(Clone)]
pub struct Probes {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Probes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Probes")
            .field("counts", &self.counts())
            .finish_non_exhaustive()
    }
}

/// This node's own failures, by the custodian and the item of the copy that
/// failed (C61): a failure of one item leaves another's in place.
type OwnFailures = HashMap<(MemberId, ItemId), ProbeFailure>;

struct Inner {
    sources: ProbeSources,
    /// This node's own failures recorded, read from the catalogue at the
    /// first probe. Held through a probe, so a check and a scheduled probe
    /// take turns.
    mine: AsyncMutex<Option<OwnFailures>>,
    counts: Mutex<ProbeCounts>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(task) = self.task.get_mut().unwrap_or_else(PoisonError::into_inner) {
            task.abort();
        }
    }
}

impl Probes {
    /// Starts probing, every `probe_every_secs` while the group probes.
    pub fn start(sources: ProbeSources) -> Self {
        let inner = Arc::new(Inner {
            sources,
            mine: AsyncMutex::new(None),
            counts: Mutex::default(),
            task: Mutex::default(),
        });
        let task = tokio::spawn(run(Arc::downgrade(&inner)).in_current_span());
        *lock(&inner.task) = Some(task);
        Self { inner }
    }

    pub fn counts(&self) -> ProbeCounts {
        *lock(&self.inner.counts)
    }

    /// Probes `member` now (D12's check now): at the chunk of its latest
    /// failure recorded within the window, if it still announces that item,
    /// otherwise at a random chunk of an item this node holds that it is
    /// custodian of and announces. Recorded and counted like any probe.
    /// `None` with nothing of it to probe.
    pub async fn check(&self, member: MemberId) -> Result<Option<Probed>, ProbeError> {
        self.inner.check(member).await
    }

    /// Stops the task. Dropping the last handle does the same.
    pub fn shutdown(&self) {
        if let Some(task) = lock(&self.inner.task).take() {
            task.abort();
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Why a probe was not made, or its outcome not recorded.
#[derive(Debug, thiserror::Error)]
pub enum ProbeError {
    #[error("the group was founded without probes")]
    ProbesOff,
    #[error("this node pledges less than the group's minimum, so it is not sent content to probe")]
    BelowMinimum,
    #[error("a node does not probe itself")]
    Itself,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Net(#[from] NetError),
    #[error(transparent)]
    Sync(#[from] SyncError),
    #[error("no random number to choose with")]
    Random(#[from] getrandom::Error),
}

async fn run(inner: Weak<Inner>) {
    let Some(mut membership) = inner
        .upgrade()
        .map(|inner| inner.sources.membership.clone())
    else {
        return;
    };
    // The settings come with the group, and never change after.
    let Ok(every) = membership
        .wait_for(|state| state.group_id().is_some())
        .await
        .map(|group| Duration::from_secs(group.settings().probe_every_secs.get().into()))
    else {
        tracing::error!("the log is gone before there was a group; no probes are made");
        return;
    };
    loop {
        tokio::time::sleep(every).await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        if let Err(error) = inner.probe_once().await {
            tracing::warn!(%error, "could not make a probe; trying again at the next");
        }
    }
}

impl Inner {
    /// One probe, if this node probes and there is a custodian to probe: one
    /// in four a suspect, otherwise, or with no suspect, an item this node
    /// holds that another custodian announces.
    async fn probe_once(&self) -> Result<Option<Probed>, ProbeError> {
        if refusal(&self.sources).is_some() {
            return Ok(None);
        }
        let mut mine = self.mine.lock().await;
        let mine = loaded(&mut mine, &self.sources).await?;
        let suspect = if below(SUSPECT_ONE_IN)? == 0 {
            suspect_target(&self.sources, mine).await?
        } else {
            None
        };
        let target = match suspect {
            Some(target) => target,
            None => match random_target(&self.sources, None).await? {
                Some(target) => target,
                None => return Ok(None),
            },
        };
        self.make(mine, target).await.map(Some)
    }

    /// See [`Probes::check`].
    async fn check(&self, member: MemberId) -> Result<Option<Probed>, ProbeError> {
        if let Some(refused) = refusal(&self.sources) {
            return Err(refused);
        }
        if member == self.sources.me {
            return Err(ProbeError::Itself);
        }
        let mut mine = self.mine.lock().await;
        let mine = loaded(&mut mine, &self.sources).await?;
        let target = match latest_evidence(&self.sources, member).await? {
            Some(target) => target,
            None => match random_target(&self.sources, Some(member)).await? {
                Some(target) => target,
                None => return Ok(None),
            },
        };
        self.make(mine, target).await.map(Some)
    }

    /// Probes `target`, counts how it came out, and records it.
    async fn make(&self, mine: &mut OwnFailures, target: Target) -> Result<Probed, ProbeError> {
        let probed = self
            .sources
            .blobs
            .probe(target.custodian, target.blob, target.chunk, PROBE_WITHIN)
            .await;
        tracing::debug!(custodian = %target.custodian.fmt_short(), blob = %target.blob, chunk = target.chunk, ?probed, "probed");
        {
            let mut counts = lock(&self.counts);
            match probed {
                Probed::Passed => counts.passed += 1,
                Probed::Failed => counts.failed += 1,
                Probed::Unreachable => counts.skipped += 1,
            }
        }
        record(&self.sources.catalogue, mine, target, probed).await?;
        Ok(probed)
    }
}

/// Why this node makes no probes now, if it makes none: the group does not
/// probe, or this node pledges less than the minimum and is refused content,
/// which would read as failures.
fn refusal(sources: &ProbeSources) -> Option<ProbeError> {
    let membership = sources.membership.borrow();
    if !membership.settings().probes {
        Some(ProbeError::ProbesOff)
    } else if !membership.pledges_the_minimum(&sources.me) {
        Some(ProbeError::BelowMinimum)
    } else {
        None
    }
}

/// This node's own failures, read from the catalogue the first time.
async fn loaded<'a>(
    mine: &'a mut Option<OwnFailures>,
    sources: &ProbeSources,
) -> Result<&'a mut OwnFailures, SyncError> {
    Ok(match mine {
        Some(mine) => mine,
        None => mine.insert(my_failures(&sources.catalogue, sources.me).await?),
    })
}

/// `member`'s latest failure recorded within the window, at its chunk, if it
/// still announces that item.
async fn latest_evidence(
    sources: &ProbeSources,
    member: MemberId,
) -> Result<Option<Target>, SyncError> {
    let window = failure_window(&sources.membership.borrow());
    let failures = sources.catalogue.probe_failures().await?;
    Ok(
        latest_failure_of(&failures, member, window, SystemTime::now())
            .map(|recorded| Target::recorded(member, recorded.item, &recorded.failure))
            .filter(|target| sources.availability.holders(&target.item).contains(&member)),
    )
}

/// `member`'s latest failure, by anyone, within `window` of `now`.
fn latest_failure_of(
    failures: &[RecordedFailure],
    member: MemberId,
    window: Duration,
    now: SystemTime,
) -> Option<&RecordedFailure> {
    failures
        .iter()
        .filter(|recorded| {
            recorded.custodian == member && left_in_window(recorded, window, now).is_some()
        })
        .max_by_key(|recorded| recorded.written)
}

/// One probe in this many re-checks a suspect (D11).
const SUSPECT_ONE_IN: u64 = 4;

/// What one probe asks `custodian` for: `chunk` of `blob`, a file of `item`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Target {
    custodian: MemberId,
    item: ItemId,
    blob: ContentHash,
    chunk: u64,
}

impl Target {
    /// The chunk a failure of `custodian`'s copy of `item` was recorded at.
    fn recorded(custodian: MemberId, item: ItemId, failure: &ProbeFailure) -> Self {
        Self {
            custodian,
            item,
            blob: failure.blob,
            chunk: failure.chunk,
        }
    }
}

/// A suspect to re-check (D11), of the custodians that still announce the
/// item: this node's own failures first, to confirm or clear them, then
/// those others recorded within the window, both at the recorded chunk; then
/// a member with low coverage (D10), at a random chunk of an item it
/// announces.
async fn suspect_target(
    sources: &ProbeSources,
    mine: &OwnFailures,
) -> Result<Option<Target>, ProbeError> {
    let ProbeSources {
        me,
        membership,
        availability,
        catalogue,
        coverage,
        ..
    } = sources;
    let own: Vec<Target> = mine
        .iter()
        .map(|((custodian, item), failure)| Target::recorded(*custodian, *item, failure))
        .collect();
    let window = failure_window(&membership.borrow());
    let others = others_failures(
        &catalogue.probe_failures().await?,
        *me,
        window,
        SystemTime::now(),
    );
    let announces = |target: &Target| {
        availability
            .holders(&target.item)
            .contains(&target.custodian)
    };
    match suspect(&own, &others, &coverage.low(), announces)? {
        Some(Suspect::Recorded(target)) => Ok(Some(target)),
        Some(Suspect::LowCoverage(member)) => random_target(sources, Some(member)).await,
        None => Ok(None),
    }
}

/// The failures others recorded of custodians other than `me`, within
/// `window` of `now`.
fn others_failures(
    failures: &[RecordedFailure],
    me: MemberId,
    window: Duration,
    now: SystemTime,
) -> Vec<Target> {
    failures
        .iter()
        .filter(|recorded| {
            recorded.prober != me
                && recorded.custodian != me
                && left_in_window(recorded, window, now).is_some()
        })
        .map(|recorded| Target::recorded(recorded.custodian, recorded.item, &recorded.failure))
        .collect()
}

/// Who a suspect probe re-checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Suspect {
    /// A recorded failure, at its chunk.
    Recorded(Target),
    /// A member with low coverage.
    LowCoverage(MemberId),
}

/// One of `own` that `announces` admits, else one of `others`, else one of
/// `low`.
fn suspect(
    own: &[Target],
    others: &[Target],
    low: &[MemberId],
    announces: impl Fn(&Target) -> bool,
) -> Result<Option<Suspect>, getrandom::Error> {
    for recorded in [own, others] {
        let announced: Vec<Target> = recorded.iter().copied().filter(&announces).collect();
        if let Some(target) = pick(&announced)? {
            return Ok(Some(Suspect::Recorded(target)));
        }
    }
    Ok(pick(low)?.map(Suspect::LowCoverage))
}

/// A random chunk of a random file of a random item this node holds, of one
/// of the others obliged to hold it that announces it: `only`, if given.
async fn random_target(
    sources: &ProbeSources,
    only: Option<MemberId>,
) -> Result<Option<Target>, ProbeError> {
    let ProbeSources {
        me,
        custody,
        store,
        blobs,
        availability,
        holdings,
        ..
    } = sources;
    let held: Vec<ItemId> = holdings
        .held()
        .into_iter()
        .filter(|item| only.is_none_or(|member| availability.holders(item).contains(&member)))
        .collect();
    let Some(item) = pick(&held)? else {
        return Ok(None);
    };
    let (Some(stored), Some(group)) = (store.item(item).await?, custody.group()) else {
        return Ok(None);
    };
    let announcers = availability.holders(&item);
    let obliged: Vec<MemberId> = group
        .obliged_holders(&stored.custody_item())
        .into_iter()
        .filter(|obliged| may_probe(*obliged, *me, &announcers, only))
        .collect();
    let files: Vec<ContentHash> = stored.item.files.keys().copied().collect();
    let (Some(custodian), Some(blob)) = (pick(&obliged)?, pick(&files)?) else {
        return Ok(None);
    };
    // This node's own copy says how many chunks there are, not the catalogue.
    let Some(chunks) = blobs.chunks(blob).await? else {
        return Ok(None);
    };
    Ok(Some(Target {
        custodian,
        item,
        blob,
        chunk: below(chunks)?,
    }))
}

/// Whether `me` may probe `custodian` for an item `announcers` announce: not
/// itself, one that announces it, and `only`, if given.
fn may_probe(
    custodian: MemberId,
    me: MemberId,
    announcers: &[MemberId],
    only: Option<MemberId>,
) -> bool {
    custodian != me
        && announcers.contains(&custodian)
        && only.is_none_or(|member| member == custodian)
}

/// Records how probing `target` came out: a failure written, counting those
/// in a row, or this node's failure of that custodian's copy of that item
/// cleared by a pass at the failure's blob and chunk (#200's finding 2: a pass
/// of another item clears none; C62: nor does a pass elsewhere in the item).
async fn record(
    catalogue: &Catalogue,
    mine: &mut OwnFailures,
    target: Target,
    probed: Probed,
) -> Result<(), SyncError> {
    let Target {
        custodian,
        item,
        blob,
        chunk,
    } = target;
    match probed {
        Probed::Passed => {
            let key = (custodian, item);
            if mine
                .get(&key)
                .is_some_and(|failure| (failure.blob, failure.chunk) == (blob, chunk))
            {
                mine.remove(&key);
                catalogue.clear_probe_failure(custodian, item).await?;
            }
        }
        Probed::Failed => {
            let in_a_row = mine
                .get(&(custodian, item))
                .map_or(1, |before| before.in_a_row + 1);
            tracing::warn!(custodian = %custodian.fmt_short(), %item, %blob, chunk, in_a_row, "a custodian failed a probe");
            let failure = ProbeFailure {
                blob,
                chunk,
                in_a_row,
            };
            catalogue
                .record_probe_failure(custodian, item, &failure)
                .await?;
            mine.insert((custodian, item), failure);
        }
        Probed::Unreachable => {
            tracing::debug!(custodian = %custodian.fmt_short(), "could not reach a custodian to probe; skipped");
        }
    }
    Ok(())
}

/// The failures `me` has recorded.
async fn my_failures(catalogue: &Catalogue, me: MemberId) -> Result<OwnFailures, SyncError> {
    Ok(own_failures(catalogue.probe_failures().await?, me))
}

/// Of `failures`, those `me` recorded.
fn own_failures(failures: Vec<RecordedFailure>, me: MemberId) -> OwnFailures {
    failures
        .into_iter()
        .filter(|recorded| recorded.prober == me)
        .map(|recorded| ((recorded.custodian, recorded.item), recorded.failure))
        .collect()
}

/// One of `choices` at random, or `None` if there are none.
fn pick<T: Copy>(choices: &[T]) -> Result<Option<T>, getrandom::Error> {
    if choices.is_empty() {
        return Ok(None);
    }
    let index = below(choices.len() as u64)?;
    Ok(choices
        .get(usize::try_from(index).unwrap_or(usize::MAX))
        .copied())
}

/// A random number below `bound`, which is not zero. Its slight lean
/// towards smaller numbers, under one in 2^40 for any bound here, does not
/// matter to sampling.
fn below(bound: u64) -> Result<u64, getrandom::Error> {
    Ok(getrandom::u64()? % bound)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

    use std::collections::HashSet;

    use super::*;

    #[test]
    fn a_pick_is_any_of_the_choices_and_none_of_nothing() {
        assert_eq!(pick::<u8>(&[]).unwrap(), None);
        let picked: HashSet<u8> = (0..300)
            .map(|_| pick(&[1, 2, 3]).unwrap().unwrap())
            .collect();
        assert_eq!(picked, HashSet::from([1, 2, 3]));
    }

    fn member(seed: u8) -> MemberId {
        MemberId::from(iroh::SecretKey::from_bytes(&[seed; 32]).public())
    }

    fn target(custodian: MemberId, chunk: u64) -> Target {
        Target {
            custodian,
            item: ItemId::from_bytes([1; 32]),
            blob: ContentHash::from_bytes([2; 32]),
            chunk,
        }
    }

    #[test]
    fn a_suspect_is_an_own_failure_then_anothers_then_low_coverage() {
        let (bob, carol, dave) = (member(1), member(2), member(3));
        let (own, others, low) = ([target(bob, 1)], [target(carol, 2)], [dave]);
        let everyone = |_: &Target| true;
        for _ in 0..20 {
            assert_eq!(
                suspect(&own, &others, &low, everyone).unwrap(),
                Some(Suspect::Recorded(target(bob, 1)))
            );
        }
        assert_eq!(
            suspect(&[], &others, &low, everyone).unwrap(),
            Some(Suspect::Recorded(target(carol, 2)))
        );
        assert_eq!(
            suspect(&[], &[], &low, everyone).unwrap(),
            Some(Suspect::LowCoverage(dave))
        );
        assert_eq!(suspect(&[], &[], &[], everyone).unwrap(), None);
    }

    #[test]
    fn a_failure_whose_custodian_no_longer_announces_the_item_is_passed_over() {
        let (bob, carol) = (member(1), member(2));
        let own = [target(bob, 1), target(carol, 2)];
        let not_bob = |target: &Target| target.custodian != bob;
        for _ in 0..20 {
            assert_eq!(
                suspect(&own, &[], &[], not_bob).unwrap(),
                Some(Suspect::Recorded(target(carol, 2)))
            );
        }
        assert_eq!(
            suspect(&own[..1], &[target(bob, 3)], &[carol], not_bob).unwrap(),
            Some(Suspect::LowCoverage(carol)),
            "others' failures are passed over the same way"
        );
    }

    const WINDOW: Duration = Duration::from_secs(100);

    /// `custodian`'s failure at `chunk`, recorded by `prober` `age` seconds
    /// before `now`.
    fn recorded(
        custodian: MemberId,
        prober: MemberId,
        chunk: u64,
        age: u64,
        now: SystemTime,
    ) -> RecordedFailure {
        RecordedFailure {
            custodian,
            item: ItemId::from_bytes([1; 32]),
            prober,
            failure: ProbeFailure {
                blob: ContentHash::from_bytes([2; 32]),
                chunk,
                in_a_row: 1,
            },
            written: u64::try_from(
                (now - Duration::from_secs(age))
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_micros(),
            )
            .unwrap(),
        }
    }

    #[test]
    fn the_latest_evidence_is_the_members_newest_failure_within_the_window() {
        let (me, bob, carol) = (member(1), member(2), member(3));
        let now = SystemTime::now();
        let failures = [
            recorded(bob, me, 1, 30, now),
            recorded(bob, carol, 2, 20, now),
            recorded(carol, me, 3, 10, now),
            recorded(bob, me, 4, 200, now),
        ];
        let latest = |failures: &[RecordedFailure]| {
            latest_failure_of(failures, bob, WINDOW, now).map(|recorded| recorded.failure.chunk)
        };
        assert_eq!(latest(&failures), Some(2), "not carol's, though newer");
        assert_eq!(latest(&failures[3..]), None, "not out of the window");
    }

    #[test]
    fn own_failures_are_those_this_node_recorded() {
        let (me, bob, carol) = (member(1), member(2), member(3));
        let now = SystemTime::now();
        let failures = vec![
            recorded(bob, me, 1, 10, now),
            recorded(carol, bob, 2, 10, now),
        ];

        let own = own_failures(failures, me);
        let chunks: Vec<_> = own
            .iter()
            .map(|((custodian, _), failure)| (*custodian, failure.chunk))
            .collect();
        assert_eq!(chunks, [(bob, 1)]);
    }

    #[test]
    fn anothers_failure_counts_within_the_window_and_not_of_me() {
        let (me, bob, carol) = (member(1), member(2), member(3));
        let now = SystemTime::now();
        let window = WINDOW;
        let recorded = |custodian, prober, chunk, age| recorded(custodian, prober, chunk, age, now);
        let failures = [
            recorded(bob, carol, 1, 10),
            recorded(bob, me, 2, 10),
            recorded(me, carol, 3, 10),
            recorded(bob, carol, 4, 200),
        ];
        assert_eq!(
            others_failures(&failures, me, window, now),
            [target(bob, 1)],
            "not my own, not of me, not out of the window"
        );
    }

    #[test]
    fn only_another_custodian_that_announces_the_item_is_probed_and_only_the_one_asked_for() {
        let (me, bob, carol) = (member(1), member(2), member(3));
        let announcers = [me, bob];
        assert!(may_probe(bob, me, &announcers, None));
        assert!(!may_probe(me, me, &announcers, None), "not itself");
        assert!(!may_probe(carol, me, &announcers, None), "not announced");
        assert!(may_probe(bob, me, &announcers, Some(bob)));
        assert!(!may_probe(bob, me, &announcers, Some(carol)));
    }

    #[test]
    fn every_number_below_a_bound_comes_up() {
        let mut seen = [false; 4];
        for _ in 0..400 {
            seen[usize::try_from(below(4).unwrap()).unwrap()] = true;
        }
        assert_eq!(seen, [true; 4]);
    }
}
