//! How many of one member's beats are heard (6e-3): [`BEATS_AT_ONCE`] at
//! once, then one each [`ONE_BEAT_EVERY`]. The rest are dropped and counted.
//!
//! A member beats once per interval, a minute unless set and never under a
//! second, at most once per ten seconds more as what it holds changes, and
//! once more as each neighbour comes or goes. The limit is far above that,
//! so only a member beating far faster than it ever should loses beats, and
//! its ordinary ones go on arriving between those dropped.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use distlib_core::MemberId;
use tokio::time::Instant;

/// How often one member's beats are heard, past those at once.
const ONE_BEAT_EVERY: Duration = Duration::from_secs(1);
/// How many beats from one member are heard at once.
const BEATS_AT_ONCE: u32 = 10;

/// Each member's next beat heard on time, and the count of those dropped.
#[derive(Debug, Default)]
pub(super) struct BeatRate {
    /// When each member's beats are back to one each [`ONE_BEAT_EVERY`],
    /// and whether its last was dropped.
    members: HashMap<MemberId, MemberRate>,
    dropped: Arc<AtomicU64>,
}

#[derive(Debug, Clone, Copy)]
struct MemberRate {
    caught_up_at: Instant,
    dropping: bool,
}

impl BeatRate {
    /// Counting the beats dropped on `dropped`.
    pub(super) fn new(dropped: Arc<AtomicU64>) -> Self {
        Self {
            members: HashMap::new(),
            dropped,
        }
    }

    /// Whether a beat from `member` arriving `now` is heard; one that is not
    /// is counted. Logs once each time a member starts losing beats.
    pub(super) fn hears(&mut self, member: MemberId, now: Instant) -> bool {
        let rate = self.members.entry(member).or_insert(MemberRate {
            caught_up_at: now,
            dropping: false,
        });
        let caught_up_at = rate.caught_up_at.max(now);
        if caught_up_at - now > ONE_BEAT_EVERY * (BEATS_AT_ONCE - 1) {
            if !rate.dropping {
                tracing::warn!(member = %member.fmt_short(), "a member beats far faster than it should; dropping its beats past the limit");
            }
            rate.dropping = true;
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        *rate = MemberRate {
            caught_up_at: caught_up_at + ONE_BEAT_EVERY,
            dropping: false,
        };
        true
    }

    /// Forgets every member `keep` does not keep.
    pub(super) fn retain_members(&mut self, keep: impl Fn(&MemberId) -> bool) {
        self.members.retain(|member, _| keep(member));
    }
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;

    use super::*;

    fn heard_of(rate: &mut BeatRate, member: MemberId, beats: u32, now: Instant) -> u32 {
        (0..beats).map(|_| u32::from(rate.hears(member, now))).sum()
    }

    #[test]
    fn a_burst_past_the_limit_is_dropped_and_counted() {
        let dropped = Arc::new(AtomicU64::new(0));
        let mut rate = BeatRate::new(Arc::clone(&dropped));
        let member = MemberId::from(SecretKey::generate().public());
        let now = Instant::now();

        assert_eq!(heard_of(&mut rate, member, 100, now), BEATS_AT_ONCE);
        assert_eq!(
            dropped.load(Ordering::Relaxed),
            100 - u64::from(BEATS_AT_ONCE)
        );
    }

    #[test]
    fn a_member_beating_too_fast_still_has_one_beat_heard_each_second() {
        let mut rate = BeatRate::new(Arc::default());
        let member = MemberId::from(SecretKey::generate().public());
        let start = Instant::now();
        heard_of(&mut rate, member, 100, start);

        let heard: u32 = (1..=5)
            .map(|second| heard_of(&mut rate, member, 100, start + ONE_BEAT_EVERY * second))
            .sum();

        assert_eq!(heard, 5);
    }

    #[test]
    fn each_member_has_its_own_limit() {
        let mut rate = BeatRate::new(Arc::default());
        let fast = MemberId::from(SecretKey::generate().public());
        let ordinary = MemberId::from(SecretKey::generate().public());
        let now = Instant::now();
        heard_of(&mut rate, fast, 100, now);

        assert!(rate.hears(ordinary, now));
    }
}
