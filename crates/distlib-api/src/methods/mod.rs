//! What each JSON-RPC method does.
//!
//! Method names come from §7.1 verbatim, so phase 3 extends this set rather
//! than renaming it: `library.*` and the SSE stream land beside these, and a
//! caller written against `group.members` today keeps working.

mod add;
mod community;
mod download;
mod group;
mod library;
mod own_items;

pub use add::UnprojectedAdds;
pub use own_items::UnpublishedOwn;

use std::{path::PathBuf, sync::Arc, time::SystemTime};

use distlib_consensus::MembershipNode;
use distlib_core::{MemberId, NetConfig, micros_since_epoch};
use distlib_custody::{Checks, Coverage, Custody, PinCounts, Probes, Repairs, Storage};
use distlib_net::Blobs;
use distlib_store::{ProjectionHandle, SearchIndex, Store};
use distlib_sync::{Availability, Catalogue};
use iroh::SecretKey;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use tracing::Instrument as _;

use crate::{
    answers::{NodeStatus, ProtocolStatus, StorageStatus, SyncStatus},
    rpc::Error,
    tasks::Tasks,
    uploads::Uploads,
};

/// Everything the methods need: the running node and the key it signs with.
///
/// The node is shared rather than owned: whoever started it keeps serving the
/// group with it while this answers questions about it.
#[derive(Clone)]
pub struct Api {
    pub node: Arc<MembershipNode>,
    pub secret: SecretKey,
    /// How this node reaches the network.
    ///
    /// Needed for `group.ticket`: a joiner has to reach the group the way this
    /// node does, so the directions have to carry it.
    pub net: NetConfig,
    /// `admin.reindex`'s way of asking the projection task to run, and
    /// status's of seeing whether the read model is behind, without this
    /// struct owning the task itself.
    pub projection: ProjectionHandle,
    /// What `library.add` writes into. Every other `library.*` method reads
    /// `store`/`search` instead — the read model a projection keeps in step —
    /// because a write has to reach the document itself, and a read model is
    /// downstream of it rather than a second place to put one.
    pub catalogue: Catalogue,
    /// What `library.download` fetches an item's files with, and writes them
    /// out of. Against the same blob store `catalogue` hands iroh-docs and
    /// serves `iroh_blobs::ALPN` from, which is what makes a node that
    /// downloads a file a provider of it.
    pub blobs: Blobs,
    /// What `library.item` and `library.search` read the record fields from.
    pub store: Store,
    /// What `library.search` ranks against. Only a ranking — see its own doc
    /// comment — so a hit's fields still come from `store`.
    pub search: SearchIndex,
    /// Who is online and what they hold, for a hit's `providers` and
    /// `library.item`'s `availability`.
    pub availability: Availability,
    /// The downloads this node is running or has recently run, and the event
    /// bus they — and everything else — publish to.
    pub tasks: Tasks,
    /// Where `library.download` writes when it is given no `dest` — `[library]
    /// download_dir`, resolved against the data directory. Created when first
    /// needed, so a node nobody downloads through never has one.
    pub downloads: PathBuf,
    /// Files `POST /upload` has received, for `library.add`'s `uploads`.
    pub uploads: Uploads,
    /// Which items this node keeps for the group, and each item's custodians.
    pub custody: Custody,
    /// How much of what this node holds each other custodian announces.
    pub coverage: Coverage,
    /// This node's probes, for `group.check`.
    pub probes: Probes,
    /// What a download hands a damaged copy to, to be put right.
    pub repairs: Repairs,
    /// How far the checks of this node's kept copies have got.
    pub checks: Checks,
    /// Where the items this node keeps stand: queued, fetched, kept.
    pub pins: watch::Receiver<PinCounts>,
    /// `[storage] limit_bytes`, and the cache's eviction to stay within it.
    pub storage: Storage,
    /// When the last garbage collection pass began; `None` before the first.
    pub collections: watch::Receiver<Option<SystemTime>>,
    /// Own items the catalogue lacked when the API started, once checked.
    pub unpublished_own: UnpublishedOwn,
    /// This node's adds the read model does not have yet.
    pub unprojected_adds: UnprojectedAdds,
}

impl Api {
    /// Dispatches one call, in a span naming this node and the method.
    pub async fn call(&self, method: &str, params: Option<Value>) -> Result<Value, Error> {
        let span =
            tracing::debug_span!(parent: None, "api", me = %self.node.id().fmt_short(), method);
        self.dispatch(method, params).instrument(span).await
    }

    async fn dispatch(&self, method: &str, params: Option<Value>) -> Result<Value, Error> {
        match method {
            "node.status" => answer(self.status().await?),
            "group.members" => answer(self.members().await?),
            "group.propose_add" => answer(self.propose_add(parse(params)?).await?),
            "group.propose_expel" => answer(self.propose_expel(parse(params)?).await?),
            "group.propose_core" => answer(self.propose_core(parse(params)?).await?),
            "group.pending" => answer(self.pending()),
            "group.approve" => answer(self.approve(parse(params)?).await?),
            "group.withdraw" => answer(self.withdraw(parse(params)?).await?),
            "group.raise_protocol" => answer(self.raise_protocol().await?),
            "group.pledge_set" => answer(self.pledge_set(parse(params)?).await?),
            "group.ticket" => answer(self.ticket()?),
            "group.suspects" => answer(self.suspects().await?),
            "group.check" => answer(self.check(parse(params)?).await?),
            "admin.reindex" => answer(self.reindex().await?),
            "library.search" => answer(self.search(parse(params)?).await?),
            "library.list" => answer(self.list(parse(params)?).await?),
            "library.item" => answer(self.item(parse(params)?).await?),
            "library.add" => answer(self.add(parse(params)?).await?),
            "library.download" => answer(self.download(parse(params)?).await?),
            "library.task" => answer(self.task(parse(params)?)?),
            "library.edit_metadata" => answer(self.edit_metadata(parse(params)?).await?),
            "community.rate" => answer(self.rate(parse(params)?).await?),
            "community.review" => answer(self.review(parse(params)?).await?),
            "community.bookmark" => answer(self.bookmark(parse(params)?).await?),
            "community.bookmark_delete" => answer(self.bookmark_delete(parse(params)?).await?),
            "community.bookmarks" => answer(self.bookmarks(parse(params)?).await?),
            "community.wish_create" => answer(self.wish_create(parse(params)?).await?),
            "community.wish_list" => answer(self.wish_list(parse(params)?).await?),
            "community.wish_comment" => answer(self.wish_comment(parse(params)?).await?),
            "community.wish_fulfill" => answer(self.wish_fulfill(parse(params)?).await?),
            other => Err(Error::method_not_found(other)),
        }
    }

    /// `node.status` — who this node is and where it stands in its group.
    async fn status(&self) -> Result<NodeStatus, Error> {
        let storage = self.storage().await?;
        let membership = self.node.membership();
        let me = self.node.id();

        let (raft, leader) = match self.node.raft() {
            Some(raft) => {
                let metrics = raft.metrics();
                let metrics = metrics.borrow();
                (
                    Some(metrics.state),
                    metrics
                        .current_leader
                        .and_then(|id| MemberId::try_from(id).ok()),
                )
            }
            None => (None, None),
        };

        Ok(NodeStatus {
            member: me,
            group: membership.group_id(),
            core: membership.is_core(&me),
            members: membership.len(),
            core_group: membership.core().keys().copied().collect(),
            changed_at: membership.changed_at(),
            raft,
            leader,
            followed_upto: (!self.node.is_core()).then(|| self.node.followed_upto()),
            pending: membership.pending().count(),
            settings: membership.group_id().map(|_| membership.settings().clone()),
            protocol: membership
                .group_id()
                .map(|_| ProtocolStatus::of(&membership)),
            upgrade_required: self.node.upgrade_required(),
            custody: self.custody.status(),
            pins: *self.pins.borrow(),
            repairs: self.repairs.counts(),
            checks: self.checks.status().into(),
            storage,
            sync: SyncStatus::from(&*self.catalogue.sync_status().borrow()),
            beats_dropped: self.availability.beats_dropped(),
            read_model: self.projection.status(),
        })
    }

    /// The bytes this node keeps, by reason, against its storage limit.
    async fn storage(&self) -> Result<StorageStatus, Error> {
        let usage = self.blobs.usage().await?;
        let unpublished_own_items = self.recheck_unpublished_own().await;
        let limit = self.storage.limit();
        Ok(StorageStatus {
            limit_bytes: limit,
            own_bytes: usage.map(|usage| usage.own_bytes),
            custody_bytes: usage.map(|usage| usage.custody_bytes),
            emergency_bytes: usage.map(|usage| usage.emergency_bytes),
            cache_bytes: usage.map(|usage| usage.cache_bytes),
            mandatory_over_limit: usage
                .zip(limit)
                .is_some_and(|(usage, limit)| usage.mandatory_bytes() > limit.get()),
            last_collection_at: self.collections.borrow().map(micros_since_epoch),
            unpublished_own_items,
        })
    }
}

/// Reads the params a method expects, or says what was wrong with them.
fn parse<T: for<'de> Deserialize<'de>>(params: Option<Value>) -> Result<T, Error> {
    serde_json::from_value(params.unwrap_or(Value::Null))
        .map_err(|error| Error::invalid_params_because(&error))
}

/// A method's answer, as the JSON a caller gets.
fn answer(answer: impl Serialize) -> Result<Value, Error> {
    serde_json::to_value(answer).map_err(|error| Error::failed_because(&error))
}
