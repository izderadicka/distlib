//! Times as this workspace writes them.

use std::time::{SystemTime, UNIX_EPOCH};

/// `time` in microseconds since the epoch, as the catalogue and the API have
/// every time. A clock before 1970 gives 0.
pub fn micros_since_epoch(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |since| {
        u64::try_from(since.as_micros()).unwrap_or(u64::MAX)
    })
}
