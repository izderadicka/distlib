//! The own items the catalogue lacks, which a node looks for when it starts.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, MutexGuard},
};

use distlib_core::{ItemId, KeepReason, lock};

use super::Api;

impl Api {
    /// The items this node keeps as its own. Listed before the API starts,
    /// so that no add in flight is among them to look unpublished.
    pub(crate) async fn list_own(&self) -> BTreeSet<ItemId> {
        match self.blobs.kept(KeepReason::Own).await {
            Ok(kept) => kept.into_iter().map(|(item, _)| item).collect(),
            Err(error) => {
                tracing::warn!(%error, "could not list what this node keeps as its own");
                BTreeSet::new()
            }
        }
    }

    /// Finds those of `own` the catalogue lacks, and warns once naming them.
    /// Their files are kept: a missing entry may be an add that stopped
    /// before it was written, or a catalogue lost or restored in part (#225).
    pub(crate) async fn find_unpublished_own(&self, own: BTreeSet<ItemId>) {
        if !own.is_empty() {
            // Own tags mean a group, whose catalogue opens shortly after start.
            self.catalogue.ready().await;
        }
        let unpublished = self.missing_from_catalogue(&own).await;
        if !unpublished.is_empty() {
            tracing::warn!(
                items = ?unpublished,
                "keeping the files of own items the catalogue lacks: an add that stopped before \
                 it was written, or a catalogue lost or restored in part"
            );
        }
        self.unpublished_own.found(unpublished);
    }

    /// Re-reads the unpublished own items and forgets those the catalogue
    /// has gained; how many are left, `None` until they were first found.
    pub(super) async fn recheck_unpublished_own(&self) -> Option<usize> {
        let items = self.unpublished_own.items()?;
        let missing = self.missing_from_catalogue(&items).await;
        let published = items.difference(&missing).copied().collect();
        self.unpublished_own.forget(&published);
        Some(missing.len())
    }

    /// Those of `items` the catalogue has no entry of. One that cannot be
    /// read is left out: it is not known to be missing.
    async fn missing_from_catalogue(&self, items: &BTreeSet<ItemId>) -> BTreeSet<ItemId> {
        let mut missing = BTreeSet::new();
        for &item in items {
            match self.catalogue.item(item).await {
                Ok(None) => {
                    missing.insert(item);
                }
                Ok(Some(_)) => {}
                Err(error) => {
                    tracing::warn!(%item, %error, "could not read an own item from the catalogue");
                }
            }
        }
        missing
    }
}

/// Own items the catalogue lacked when the API started: an add that stopped
/// before it was written, or a catalogue lost or restored in part. Nothing
/// tells these apart, so their files are kept (#225). `None` until the
/// catalogue has been checked for them, which runs after the API starts
/// (6g-8f).
#[derive(Debug, Clone, Default)]
pub struct UnpublishedOwn(Arc<Mutex<Option<BTreeSet<ItemId>>>>);

impl UnpublishedOwn {
    fn items(&self) -> Option<BTreeSet<ItemId>> {
        self.lock().clone()
    }

    fn found(&self, items: BTreeSet<ItemId>) {
        *self.lock() = Some(items);
    }

    /// Forgets those of `published` it holds: the catalogue has them now.
    fn forget(&self, published: &BTreeSet<ItemId>) {
        if let Some(items) = self.lock().as_mut() {
            items.retain(|item| !published.contains(item));
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<BTreeSet<ItemId>>> {
        lock(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only those still missing are read again: a catalogue lost in part can
    /// leave many (#225).
    #[test]
    fn unpublished_own_items_forget_the_published_ones() {
        let item = |seed| ItemId::from_bytes([seed; 32]);
        let unpublished = UnpublishedOwn::default();
        unpublished.forget(&BTreeSet::from([item(1)]));
        assert_eq!(unpublished.items(), None, "unknown until found");

        unpublished.found(BTreeSet::from([item(1), item(2)]));
        unpublished.forget(&BTreeSet::from([item(1), item(3)]));
        assert_eq!(unpublished.items(), Some(BTreeSet::from([item(2)])));
    }
}
