//! Kept copies checked in the background (6b-3, C41, #242's gate 1): each blob
//! this node keeps is read back and hashed in turn, in hash order, and a
//! damaged one is handed to [`Repairs`]. A light check: paced to read about a
//! set share of the kept bytes a week, bit rot being the file system's
//! business. Where a pass has got to is saved, so a restart picks it up there.

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use distlib_core::ContentHash;
use distlib_net::Blobs;
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, task::JoinHandle};
use tracing::Instrument as _;

use crate::{Repairs, damage::write_whole};

/// What the checks are made with.
pub struct CheckSources {
    pub blobs: Blobs,
    /// Where a damaged copy goes.
    pub repairs: Repairs,
    /// Where a pass's progress is saved.
    pub progress_file: PathBuf,
    /// About how much of the kept bytes, in percent, is read back a week;
    /// 0 checks nothing.
    pub percent_per_week: u32,
}

/// How far the checks have got, for `node.status`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckStatus {
    /// When the pass under way began: a copy it has not reached yet was
    /// checked in the pass before.
    pub pass_started: Option<SystemTime>,
    /// When the last whole pass ended.
    pub last_pass_finished: Option<SystemTime>,
}

/// This node's checks of its kept copies, made by a background task.
#[derive(Debug, Clone)]
pub struct Checks {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    status: watch::Receiver<CheckStatus>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(task) = self.task.get_mut().unwrap_or_else(PoisonError::into_inner) {
            task.abort();
        }
    }
}

/// The least time between two checks, so a node keeping only small blobs
/// does not hash them without pause.
const CHECK_AT_MOST_EVERY: Duration = Duration::from_secs(1);

/// How long to wait before looking again when nothing is kept, or the kept
/// blobs could not be listed.
const LOOK_AGAIN_AFTER: Duration = Duration::from_secs(10);

impl Checks {
    /// Starts checking, unless `sources.percent_per_week` is 0.
    pub fn start(sources: CheckSources) -> Self {
        let progress = Progress::load(&sources.progress_file);
        let (status_tx, status) = watch::channel(progress.status());
        let task = (sources.percent_per_week > 0)
            .then(|| tokio::spawn(run(sources, progress, status_tx).in_current_span()));
        Self {
            inner: Arc::new(Inner {
                status,
                task: Mutex::new(task),
            }),
        }
    }

    /// How far the checks have got.
    pub fn status(&self) -> CheckStatus {
        *self.inner.status.borrow()
    }

    /// Stops the task. Dropping the last handle does the same.
    pub fn shutdown(&self) {
        let task = self
            .inner
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.abort();
        }
    }
}

/// A pass's progress, as saved. Times in microseconds since the epoch.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Progress {
    /// The last blob checked in the pass under way.
    after: Option<ContentHash>,
    pass_started: Option<u64>,
    last_pass_finished: Option<u64>,
}

impl Progress {
    /// What `file` holds; none if there is no file, or it cannot be read.
    fn load(file: &Path) -> Self {
        match std::fs::read(file) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                tracing::warn!(file = %file.display(), %error, "could not read where the checks had got to; they start a new pass");
                Self::default()
            }),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Self::default(),
            Err(error) => {
                tracing::warn!(file = %file.display(), %error, "could not read where the checks had got to; they start a new pass");
                Self::default()
            }
        }
    }

    /// Writes it to `file`, whole or not at all.
    fn save(&self, file: &Path) -> std::io::Result<()> {
        write_whole(file, &serde_json::to_vec(self)?)
    }

    /// `hash` checked at `now`; `wrapped` if it began a new pass.
    fn checked(&mut self, hash: ContentHash, wrapped: bool, now: SystemTime) {
        let now = micros(now);
        if wrapped {
            self.last_pass_finished = Some(now);
        }
        if wrapped || self.pass_started.is_none() {
            self.pass_started = Some(now);
        }
        self.after = Some(hash);
    }

    fn status(&self) -> CheckStatus {
        let time = |micros: u64| UNIX_EPOCH + Duration::from_micros(micros);
        CheckStatus {
            pass_started: self.pass_started.map(time),
            last_pass_finished: self.last_pass_finished.map(time),
        }
    }
}

fn micros(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |since| {
        u64::try_from(since.as_micros()).unwrap_or(u64::MAX)
    })
}

/// Where in `kept`, in hash order, to check next after `after`, and whether
/// that begins a new pass: the first after it, or the first of all once none
/// is. `None` while nothing is kept.
fn next_to_check(kept: &[(ContentHash, u64)], after: Option<ContentHash>) -> Option<(usize, bool)> {
    if kept.is_empty() {
        return None;
    }
    let next = after.map_or(0, |after| kept.partition_point(|(hash, _)| *hash <= after));
    Some(if next < kept.len() {
        (next, false)
    } else {
        (0, after.is_some())
    })
}

const WEEK: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// How long to rest after checking `bytes` of `kept_bytes`, so that about
/// `percent_per_week` of them is checked a week; at least
/// [`CHECK_AT_MOST_EVERY`].
fn paced(bytes: u64, kept_bytes: u64, percent_per_week: u32) -> Duration {
    let nanos = u128::from(bytes) * 100 * WEEK.as_nanos()
        / (u128::from(kept_bytes) * u128::from(percent_per_week)).max(1);
    Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX)).max(CHECK_AT_MOST_EVERY)
}

/// Checks one kept blob after another, for as long as the node runs: the
/// rest of a pass from one listing, so a blob kept since waits for the next.
/// First, every kept blob's file is looked at.
async fn run(sources: CheckSources, mut progress: Progress, status: watch::Sender<CheckStatus>) {
    look_at_every_file(&sources).await;
    loop {
        let mut kept: Vec<(ContentHash, u64)> = match sources.blobs.kept_blobs().await {
            Ok(kept) => kept.blobs().collect(),
            Err(error) => {
                tracing::warn!(%error, "could not list the kept blobs to check; looking again later");
                tokio::time::sleep(LOOK_AGAIN_AFTER).await;
                continue;
            }
        };
        kept.sort_unstable();
        let Some((from, wrapped)) = next_to_check(&kept, progress.after) else {
            tokio::time::sleep(LOOK_AGAIN_AFTER).await;
            continue;
        };
        let kept_bytes = kept.iter().map(|(_, bytes)| bytes).sum();
        for (index, (hash, bytes)) in kept[from..].iter().copied().enumerate() {
            check(&sources, hash).await;
            progress.checked(hash, wrapped && index == 0, SystemTime::now());
            if let Err(error) = progress.save(&sources.progress_file) {
                tracing::warn!(file = %sources.progress_file.display(), %error, "could not save where the checks have got to");
            }
            status.send_replace(progress.status());
            tokio::time::sleep(paced(bytes, kept_bytes, sources.percent_per_week)).await;
        }
    }
}

/// Hands to repairs every kept copy whose file is gone or cut short (#310):
/// a look at each file's size, not a read, so a file lost while the node was
/// stopped is found at the start rather than weeks later, when its paced
/// check comes round.
async fn look_at_every_file(sources: &CheckSources) {
    let kept = match sources.blobs.kept_blobs().await {
        Ok(kept) => kept,
        Err(error) => {
            tracing::warn!(%error, "could not list the kept blobs to look at their files; the paced checks find what is gone");
            return;
        }
    };
    for (hash, _) in kept.blobs() {
        match sources.blobs.has_its_file(hash).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(%hash, "a kept copy's file is gone or cut short; it is withheld and repaired");
                sources.repairs.damaged(hash).await;
            }
            Err(error) => {
                tracing::warn!(%hash, %error, "could not look at a kept copy's file; its paced check finds it");
            }
        }
    }
}

/// Reads back this node's copy of `hash`, handing it to repairs if damaged.
async fn check(sources: &CheckSources, hash: ContentHash) {
    match sources.blobs.verify(hash).await {
        Ok(true) => {}
        Ok(false) => {
            tracing::warn!(%hash, "a kept copy is damaged; it is withheld and repaired");
            sources.repairs.damaged(hash).await;
        }
        Err(error) => {
            tracing::warn!(%hash, %error, "could not check a kept copy; it is checked again next pass");
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

    use super::*;

    fn hash(seed: u8) -> ContentHash {
        ContentHash::from_bytes([seed; 32])
    }

    #[test]
    fn the_next_blob_follows_the_last_one_checked_and_a_pass_wraps_round() {
        let kept = [(hash(1), 10), (hash(3), 30), (hash(5), 50)];
        assert_eq!(next_to_check(&kept, None), Some((0, false)));
        assert_eq!(next_to_check(&kept, Some(hash(1))), Some((1, false)));
        assert_eq!(
            next_to_check(&kept, Some(hash(2))),
            Some((1, false)),
            "one let go of since is passed over"
        );
        assert_eq!(
            next_to_check(&kept, Some(hash(5))),
            Some((0, true)),
            "past the last: a new pass"
        );
        assert_eq!(next_to_check(&[], Some(hash(5))), None);
    }

    #[test]
    fn a_pass_starts_at_the_first_check_and_ends_when_it_wraps() {
        let at = |secs| UNIX_EPOCH + Duration::from_secs(secs);
        let mut progress = Progress::default();
        progress.checked(hash(1), false, at(10));
        progress.checked(hash(3), false, at(20));
        assert_eq!(
            progress.status(),
            CheckStatus {
                pass_started: Some(at(10)),
                last_pass_finished: None
            }
        );
        progress.checked(hash(1), true, at(30));
        assert_eq!(
            progress.status(),
            CheckStatus {
                pass_started: Some(at(30)),
                last_pass_finished: Some(at(30))
            }
        );
        assert_eq!(progress.after, Some(hash(1)));
    }

    #[test]
    fn progress_survives_a_restart_and_a_bad_file_starts_afresh() {
        let dir = tempfile::TempDir::new().unwrap();
        let file = dir.path().join("checks.json");
        assert_eq!(Progress::load(&file), Progress::default(), "no file yet");
        let mut progress = Progress::default();
        progress.checked(hash(3), false, UNIX_EPOCH + Duration::from_secs(10));
        progress.save(&file).unwrap();
        assert_eq!(Progress::load(&file), progress);

        std::fs::write(&file, b"not json").unwrap();
        assert_eq!(Progress::load(&file), Progress::default());
    }

    #[test]
    fn progress_is_saved_in_its_golden_encoding() {
        const GOLDEN: &str = r#"{"after":"0707070707070707070707070707070707070707070707070707070707070707","pass_started":1700000000000000,"last_pass_finished":null}"#;
        let progress = Progress {
            after: Some(hash(7)),
            pass_started: Some(1_700_000_000_000_000),
            last_pass_finished: None,
        };
        assert_eq!(serde_json::to_string(&progress).unwrap(), GOLDEN);
        assert_eq!(serde_json::from_str::<Progress>(GOLDEN).unwrap(), progress);
    }

    #[test]
    fn a_check_rests_for_its_share_of_the_week_and_at_least_a_second() {
        assert_eq!(paced(10, 100, 10), WEEK, "10% of the kept bytes a week");
        assert_eq!(paced(10, 100, 100), WEEK / 10);
        assert_eq!(paced(1, 1_000_000_000, 10), CHECK_AT_MOST_EVERY);
    }
}
