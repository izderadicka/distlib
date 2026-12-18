//! What the read model left out for want of content, by that content (6g-8g2).
//!
//! An entry and its bytes arrive separately, so an item can be projected with
//! a field missing. Each landed hash re-reads only the items waiting on it: a
//! newcomer waits on every item at once, and re-reading all of them at each
//! arrival kept iroh-docs' one actor busy for minutes with nothing projected.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use distlib_core::ContentHash;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Keys (items or wishes) last projected with content missing, and the
/// content each waits on. Kept both ways: a landed hash finds its keys, and a
/// key read again lets go of what it waited on before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WaitingForContent<K> {
    by_key: BTreeMap<K, BTreeSet<ContentHash>>,
    by_content: BTreeMap<ContentHash, BTreeSet<K>>,
}

impl<K> Default for WaitingForContent<K> {
    fn default() -> Self {
        Self {
            by_key: BTreeMap::new(),
            by_content: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Copy> WaitingForContent<K> {
    /// Records that `key` was just read with `missing` left out; nothing
    /// missing means it waits on nothing.
    pub(crate) fn wait(&mut self, key: K, missing: BTreeSet<ContentHash>) {
        self.forget(key);
        if missing.is_empty() {
            return;
        }
        for &content in &missing {
            self.by_content.entry(content).or_default().insert(key);
        }
        self.by_key.insert(key, missing);
    }

    /// The keys waiting on any of `landed`.
    pub(crate) fn waiting_on(&self, landed: &BTreeSet<ContentHash>) -> BTreeSet<K> {
        landed
            .iter()
            .filter_map(|content| self.by_content.get(content))
            .flatten()
            .copied()
            .collect()
    }

    fn forget(&mut self, key: K) {
        let Some(waited_on) = self.by_key.remove(&key) else {
            return;
        };
        for content in waited_on {
            if let Entry::Occupied(mut keys) = self.by_content.entry(content) {
                keys.get_mut().remove(&key);
                if keys.get().is_empty() {
                    keys.remove();
                }
            }
        }
    }
}

impl<K: Ord + Copy> From<BTreeMap<K, BTreeSet<ContentHash>>> for WaitingForContent<K> {
    fn from(by_key: BTreeMap<K, BTreeSet<ContentHash>>) -> Self {
        let mut waiting = Self::default();
        for (key, missing) in by_key {
            waiting.wait(key, missing);
        }
        waiting
    }
}

/// Kept as what each key waits on; the other way round is rebuilt.
impl<K: Serialize> Serialize for WaitingForContent<K> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.by_key.serialize(serializer)
    }
}

impl<'de, K: Deserialize<'de> + Ord + Copy> Deserialize<'de> for WaitingForContent<K> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        BTreeMap::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point
mod tests {
    use super::*;

    fn content(byte: u8) -> ContentHash {
        ContentHash::from_bytes([byte; 32])
    }

    #[test]
    fn a_landed_hash_finds_only_the_keys_waiting_on_it() {
        let mut waiting = WaitingForContent::default();
        waiting.wait(1, BTreeSet::from([content(1), content(2)]));
        waiting.wait(2, BTreeSet::from([content(2)]));
        waiting.wait(3, BTreeSet::from([content(3)]));

        assert_eq!(
            waiting.waiting_on(&BTreeSet::from([content(2)])),
            BTreeSet::from([1, 2])
        );
        assert_eq!(
            waiting.waiting_on(&BTreeSet::from([content(9)])),
            BTreeSet::new()
        );
    }

    #[test]
    fn a_key_read_again_waits_only_on_what_it_lacks_now() {
        let mut waiting = WaitingForContent::default();
        waiting.wait(1, BTreeSet::from([content(1), content(2)]));
        waiting.wait(1, BTreeSet::from([content(2)]));
        assert_eq!(
            waiting.waiting_on(&BTreeSet::from([content(1)])),
            BTreeSet::new()
        );

        waiting.wait(1, BTreeSet::new());
        assert_eq!(waiting, WaitingForContent::default(), "nothing left behind");
    }

    #[test]
    fn it_is_kept_as_what_each_key_waits_on() {
        let mut waiting = WaitingForContent::default();
        waiting.wait(1_u8, BTreeSet::from([content(1)]));
        let kept = serde_json::to_string(&waiting).unwrap();
        assert_eq!(kept, format!(r#"{{"1":["{}"]}}"#, content(1)));
        let restored: WaitingForContent<u8> = serde_json::from_str(&kept).unwrap();
        assert_eq!(restored, waiting);
    }
}
