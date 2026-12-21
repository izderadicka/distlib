//! Why this node keeps a blob, spelled as the name of the tag that keeps it
//! (phase 5's "Tags" section).
//!
//! A blob store keeps a blob while any tag points at it, and garbage
//! collection deletes the rest. Each reason is its own tag, per item and blob,
//! so a blob kept for two reasons, or by two items, stays until every one of
//! them is released.

use std::{
    collections::{BTreeMap, HashMap, HashSet, hash_map::Entry},
    str::FromStr,
};

use crate::{ContentHash, ItemId};

/// Why a node keeps one of an item's blobs.
///
/// Ordered strongest first, so a blob kept for two reasons counts under the
/// lesser of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum KeepReason {
    /// This node added the item: kept for as long as it is a member.
    Own,
    /// This node is one of the item's custodians: kept while it is.
    Custody,
    /// The item was down to one copy and this node fetched another (D6):
    /// kept until the members obliged to keep it hold enough copies.
    Emergency,
    /// This node downloaded the item, or was its custodian: kept while there
    /// is room.
    Cache,
}

impl KeepReason {
    /// Every reason, strongest first.
    pub const ALL: [Self; 4] = [Self::Own, Self::Custody, Self::Emergency, Self::Cache];

    /// Whether what is kept for this reason stays when space is short: all
    /// but the cache.
    pub fn is_mandatory(self) -> bool {
        self != Self::Cache
    }

    /// The tag that keeps `blob` of `item` for this reason:
    /// `<reason>/<item>/<blob>`.
    pub fn tag(self, item: ItemId, blob: ContentHash) -> String {
        format!("{}{item}/{blob}", self.prefix())
    }

    /// What every tag for this reason starts with.
    pub fn prefix(self) -> &'static str {
        match self {
            Self::Own => "own/",
            Self::Custody => "custody/",
            Self::Emergency => "emergency/",
            Self::Cache => "cache/",
        }
    }

    /// What every tag for this reason and `item` starts with.
    pub fn item_prefix(self, item: ItemId) -> String {
        format!("{}{item}/", self.prefix())
    }

    /// The item and blob a tag for this reason names; `None` for a tag that
    /// is not one.
    pub fn parse(self, tag: &str) -> Option<(ItemId, ContentHash)> {
        let (item, blob) = tag.strip_prefix(self.prefix())?.split_once('/')?;
        Some((
            ItemId::from_str(item).ok()?,
            ContentHash::from_str(blob).ok()?,
        ))
    }
}

/// Each blob this node keeps, with its size and every tag that keeps it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct KeptBlobs(HashMap<ContentHash, KeptBlob>);

#[derive(Debug, Clone, PartialEq)]
struct KeptBlob {
    bytes: u64,
    /// Why, and for which item, each of its tags keeps it.
    tags: Vec<(KeepReason, ItemId)>,
}

impl KeptBlob {
    fn strongest_reason(&self) -> Option<KeepReason> {
        self.tags.iter().map(|(reason, _)| *reason).min()
    }
}

/// The cached items to let go of, and whether that makes room.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Evictions {
    /// In the order they go.
    pub items: Vec<ItemId>,
    /// How many bytes are still over the limit once they are gone.
    pub short_by: u64,
}

impl KeptBlobs {
    /// Each blob kept, with its size.
    pub fn blobs(&self) -> impl Iterator<Item = (ContentHash, u64)> + '_ {
        self.0.iter().map(|(hash, kept)| (*hash, kept.bytes))
    }

    /// Adds the tag that keeps `blob`, of `bytes`, for `reason` and `item`;
    /// a tag already here is not added twice.
    pub fn add(&mut self, reason: KeepReason, item: ItemId, blob: ContentHash, bytes: u64) {
        let kept = self.0.entry(blob).or_insert(KeptBlob {
            bytes,
            tags: Vec::new(),
        });
        kept.bytes = bytes;
        if !kept.tags.contains(&(reason, item)) {
            kept.tags.push((reason, item));
        }
    }

    /// Removes the tag that keeps `blob` for `reason` and `item`, and the
    /// blob with its last tag.
    pub fn remove(&mut self, reason: KeepReason, item: ItemId, blob: ContentHash) {
        if let Entry::Occupied(mut kept) = self.0.entry(blob) {
            kept.get_mut().tags.retain(|tag| *tag != (reason, item));
            if kept.get().tags.is_empty() {
                kept.remove();
            }
        }
    }

    /// Sets the size of `blob`, if it is kept.
    pub fn resize(&mut self, blob: ContentHash, bytes: u64) {
        if let Some(kept) = self.0.get_mut(&blob) {
            kept.bytes = bytes;
        }
    }

    /// The bytes kept for each reason, each blob counted once under the
    /// strongest reason it is kept for.
    pub fn usage(&self) -> StorageUse {
        let mut usage = StorageUse::default();
        for kept in self.0.values() {
            if let Some(reason) = kept.strongest_reason() {
                *match reason {
                    KeepReason::Own => &mut usage.own_bytes,
                    KeepReason::Custody => &mut usage.custody_bytes,
                    KeepReason::Emergency => &mut usage.emergency_bytes,
                    KeepReason::Cache => &mut usage.cache_bytes,
                } += kept.bytes;
            }
        }
        usage
    }

    /// How many bytes keeping `blobs` for a mandatory reason adds to what
    /// stays when space is short: the blobs not counted there yet, not kept
    /// for a mandatory reason or kept before any of their bytes arrived.
    /// Each blob is named once, as in an item's files.
    pub fn mandatory_growth(&self, blobs: impl IntoIterator<Item = (ContentHash, u64)>) -> u64 {
        blobs
            .into_iter()
            .filter(|(blob, _)| {
                !self.0.get(blob).is_some_and(|kept| {
                    kept.bytes > 0
                        && kept
                            .strongest_reason()
                            .is_some_and(KeepReason::is_mandatory)
                })
            })
            .map(|(_, bytes)| bytes)
            .sum()
    }

    /// How many bytes of `blobs` are not counted yet: those not kept, or kept
    /// before any of their bytes arrived. Each blob is named once.
    pub fn uncounted_bytes(&self, blobs: impl IntoIterator<Item = (ContentHash, u64)>) -> u64 {
        blobs
            .into_iter()
            .filter(|(blob, _)| !self.0.get(blob).is_some_and(|kept| kept.bytes > 0))
            .map(|(_, bytes)| bytes)
            .sum()
    }

    /// The cached items to let go of for `arriving`, the blobs about to be
    /// kept with their sizes, to fit under `limit`, the lowest `first_to_go`
    /// first, and no more than that takes.
    ///
    /// Never `keeping`, the item room is made for, nor an item also kept for
    /// a mandatory reason, which frees nothing. Ties go by item id. A blob two
    /// items share is freed only with the last of them, and one arriving
    /// never: it is about to be kept again (#310).
    pub fn evictions<Order: Ord>(
        &self,
        keeping: ItemId,
        arriving: &BTreeMap<ContentHash, u64>,
        limit: u64,
        first_to_go: impl Fn(ItemId) -> Order,
    ) -> Evictions {
        let mut cached: HashMap<ItemId, Vec<ContentHash>> = HashMap::new();
        let mut mandatory: HashSet<ItemId> = HashSet::new();
        for (blob, kept) in &self.0 {
            for &(reason, item) in &kept.tags {
                if reason.is_mandatory() {
                    mandatory.insert(item);
                } else {
                    cached.entry(item).or_default().push(*blob);
                }
            }
        }
        let mut candidates: Vec<(Order, ItemId)> = cached
            .keys()
            .filter(|item| **item != keeping && !mandatory.contains(item))
            .map(|item| (first_to_go(*item), *item))
            .collect();
        candidates.sort_unstable();

        let mut tags_left: HashMap<ContentHash, usize> = self
            .0
            .iter()
            .map(|(blob, kept)| (*blob, kept.tags.len()))
            .collect();
        let needed = self.uncounted_bytes(arriving.iter().map(|(blob, bytes)| (*blob, *bytes)));
        let mut total = self.usage().total_bytes() + needed;
        let mut items = Vec::new();
        for (_, item) in candidates {
            if total <= limit {
                break;
            }
            for blob in &cached[&item] {
                let left = tags_left
                    .get_mut(blob)
                    .expect("every cached blob is one of the kept");
                *left -= 1;
                if *left == 0 && !arriving.contains_key(blob) {
                    total -= self.0[blob].bytes;
                }
            }
            items.push(item);
        }
        Evictions {
            items,
            short_by: total.saturating_sub(limit),
        }
    }
}

/// The bytes a node keeps, by the strongest reason each blob is kept for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageUse {
    pub own_bytes: u64,
    pub custody_bytes: u64,
    pub emergency_bytes: u64,
    pub cache_bytes: u64,
}

impl StorageUse {
    /// What stays when space is short: all but the cache.
    pub fn mandatory_bytes(self) -> u64 {
        self.own_bytes + self.custody_bytes + self.emergency_bytes
    }

    /// Everything kept.
    pub fn total_bytes(self) -> u64 {
        self.mandatory_bytes() + self.cache_bytes
    }
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use super::*;

    #[test]
    fn a_tag_names_the_reason_the_item_and_the_blob() {
        let item = ItemId::from_bytes([1; 32]);
        let blob = ContentHash::from_bytes([2; 32]);
        assert_eq!(
            KeepReason::Own.tag(item, blob),
            format!("own/{item}/{blob}")
        );
        assert_eq!(
            KeepReason::Custody.tag(item, blob),
            format!("custody/{item}/{blob}")
        );
        assert_eq!(
            KeepReason::Emergency.tag(item, blob),
            format!("emergency/{item}/{blob}")
        );
        assert_eq!(
            KeepReason::Cache.tag(item, blob),
            format!("cache/{item}/{blob}")
        );
    }

    #[test]
    fn a_tag_reads_back_as_its_item_and_blob() {
        let item = ItemId::from_bytes([1; 32]);
        let blob = ContentHash::from_bytes([2; 32]);
        let tag = KeepReason::Custody.tag(item, blob);
        assert!(tag.starts_with(&KeepReason::Custody.item_prefix(item)));
        assert_eq!(KeepReason::Custody.parse(&tag), Some((item, blob)));
        assert_eq!(KeepReason::Cache.parse(&tag), None, "another reason's tag");
        assert_eq!(KeepReason::Custody.parse("custody/not-an-item/x"), None);
    }

    fn blob(byte: u8) -> ContentHash {
        ContentHash::from_bytes([byte; 32])
    }

    fn item(byte: u8) -> ItemId {
        ItemId::from_bytes([byte; 32])
    }

    #[test]
    fn a_blob_kept_for_two_reasons_counts_once_under_the_stronger() {
        let mut kept = KeptBlobs::default();
        kept.add(KeepReason::Cache, item(1), blob(1), 100);
        kept.add(KeepReason::Own, item(2), blob(1), 100);
        kept.add(KeepReason::Custody, item(3), blob(2), 20);
        kept.add(KeepReason::Cache, item(3), blob(2), 20);
        kept.add(KeepReason::Cache, item(4), blob(3), 3);
        kept.add(KeepReason::Emergency, item(5), blob(4), 7);
        kept.add(KeepReason::Cache, item(5), blob(4), 7);
        assert_eq!(
            kept.usage(),
            StorageUse {
                own_bytes: 100,
                custody_bytes: 20,
                emergency_bytes: 7,
                cache_bytes: 3,
            }
        );
        assert_eq!(kept.usage().mandatory_bytes(), 127);
        assert_eq!(kept.usage().total_bytes(), 130);
    }

    #[test]
    fn a_tag_added_twice_counts_once_and_a_blob_goes_with_its_last_tag() {
        let mut kept = KeptBlobs::default();
        kept.add(KeepReason::Own, item(1), blob(1), 0);
        let once = kept.clone();
        kept.add(KeepReason::Own, item(1), blob(1), 0);
        assert_eq!(kept, once, "the same tag again");
        kept.add(KeepReason::Cache, item(2), blob(1), 0);
        kept.resize(blob(1), 10);
        kept.resize(blob(2), 99);
        assert_eq!(kept.usage().own_bytes, 10, "the size set");
        assert_eq!(kept.usage().total_bytes(), 10, "an unkept blob not sized");

        kept.remove(KeepReason::Own, item(1), blob(1));
        assert_eq!(kept.usage().cache_bytes, 10, "the other tag keeps it");
        kept.remove(KeepReason::Cache, item(2), blob(1));
        assert_eq!(kept, KeptBlobs::default());
    }

    #[test]
    fn only_blobs_not_yet_counted_as_own_or_custody_grow_what_is_mandatory() {
        let mut kept = KeptBlobs::default();
        kept.add(KeepReason::Own, item(1), blob(1), 100);
        kept.add(KeepReason::Custody, item(2), blob(2), 20);
        kept.add(KeepReason::Cache, item(3), blob(3), 3);
        kept.add(KeepReason::Custody, item(5), blob(5), 0);
        assert_eq!(kept.mandatory_growth([(blob(1), 100), (blob(2), 20)]), 0);
        assert_eq!(
            kept.mandatory_growth([(blob(1), 100), (blob(3), 3), (blob(4), 4)]),
            7,
            "a cached blob becomes mandatory, a new one is new"
        );
        assert_eq!(
            kept.mandatory_growth([(blob(5), 50)]),
            50,
            "custody still to arrive counts nothing yet"
        );
    }

    #[test]
    fn only_blobs_not_kept_or_still_to_arrive_are_uncounted() {
        let mut kept = KeptBlobs::default();
        kept.add(KeepReason::Cache, item(1), blob(1), 100);
        kept.add(KeepReason::Custody, item(2), blob(2), 0);
        assert_eq!(
            kept.uncounted_bytes([(blob(1), 100), (blob(2), 20), (blob(3), 3)]),
            23
        );
    }

    fn at(secs: u64) -> Option<SystemTime> {
        Some(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs))
    }

    #[test]
    fn the_first_in_order_go_first_and_no_more_than_needed() {
        let mut kept = KeptBlobs::default();
        for byte in 1..=4 {
            kept.add(KeepReason::Cache, item(byte), blob(byte), 10);
        }
        // 1 and 2 never stamped, 2 before 1 by id; then 4, then 3.
        let last_used = |id: ItemId| match id.as_bytes()[0] {
            3 => at(200),
            4 => at(100),
            _ => None,
        };
        let plan = kept.evictions(item(9), &BTreeMap::new(), 25, last_used);
        assert_eq!(
            plan,
            Evictions {
                items: vec![item(1), item(2)],
                short_by: 0,
            }
        );
        let new = BTreeMap::from([(blob(9), 10)]);
        let plan = kept.evictions(item(9), &new, 25, last_used);
        assert_eq!(plan.items, [item(1), item(2), item(4)]);
        assert_eq!(
            kept.evictions(item(9), &BTreeMap::new(), 40, last_used)
                .items,
            []
        );
    }

    #[test]
    fn what_is_kept_otherwise_or_made_room_for_is_never_evicted() {
        let mut kept = KeptBlobs::default();
        kept.add(KeepReason::Own, item(1), blob(1), 10);
        kept.add(KeepReason::Cache, item(5), blob(5), 10);
        kept.add(KeepReason::Emergency, item(5), blob(5), 10);
        kept.add(KeepReason::Cache, item(2), blob(2), 10);
        kept.add(KeepReason::Custody, item(2), blob(2), 10);
        kept.add(KeepReason::Cache, item(3), blob(3), 10);
        kept.add(KeepReason::Cache, item(4), blob(4), 10);
        let plan = kept.evictions(item(3), &BTreeMap::from([(blob(9), 15)]), 20, |_| ());
        assert_eq!(
            plan,
            Evictions {
                items: vec![item(4)],
                short_by: 35,
            },
            "only 4 may go, and it is not enough"
        );
    }

    #[test]
    fn a_blob_two_items_share_is_freed_only_with_the_last() {
        let mut kept = KeptBlobs::default();
        kept.add(KeepReason::Cache, item(1), blob(1), 10);
        kept.add(KeepReason::Cache, item(2), blob(1), 10);
        kept.add(KeepReason::Cache, item(3), blob(3), 10);
        let plan = kept.evictions(item(9), &BTreeMap::new(), 10, |id| {
            at(u64::from(id.as_bytes()[0]))
        });
        assert_eq!(plan.items, [item(1), item(2)], "item 1 alone frees nothing");
    }

    /// #310: an add that keeps a cached item's blob again frees nothing by
    /// evicting that item, so the other cached item goes as well.
    #[test]
    fn a_blob_arriving_is_never_freed_by_evicting_an_item_that_caches_it() {
        let mut kept = KeptBlobs::default();
        kept.add(KeepReason::Cache, item(1), blob(1), 600);
        kept.add(KeepReason::Cache, item(3), blob(3), 400);
        let arriving = BTreeMap::from([(blob(1), 600), (blob(2), 300)]);
        let plan = kept.evictions(item(2), &arriving, 1_000, |id| {
            at(u64::from(id.as_bytes()[0]))
        });
        assert_eq!(
            plan,
            Evictions {
                items: vec![item(1), item(3)],
                short_by: 0,
            }
        );
    }
}
