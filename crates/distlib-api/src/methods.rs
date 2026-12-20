//! What each JSON-RPC method does.
//!
//! Method names come from §7.1 verbatim, so phase 3 extends this set rather
//! than renaming it: `library.*` and the SSE stream land beside these, and a
//! caller written against `group.members` today keeps working.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, HashSet},
    error::Error as _,
    iter,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::{SystemTime, UNIX_EPOCH},
};

use axum::body::Body;
use distlib_consensus::{
    ConsensusError, MemberProfile, MembershipEvent, MembershipNode, MembershipState, PROTOCOL_MAX,
};
use distlib_core::{
    Bookmark, BookmarkId, Comment, ContentHash, FileRecord, Item, ItemFields, ItemId, ItemKind,
    KeepReason, MemberId, NetConfig, NodeAddr, PledgeStanding, Rating, ResolvedWish, Review,
    Series, TaskId, Ticket, Wish, WishFields, WishId, WishStatus,
};
use distlib_custody::{
    CheckStatus, Checks, Coverage, Custody, PinCounts, ProbeError, Probes, Repairs, Reservation,
    Room, Storage, StorageError, Suspect, evidence_reason, suspects,
};
use distlib_net::{Blobs, NetError, blobs::Probed};
use distlib_store::{
    BookmarkFilter, ProjectionHandle, ReadModelStatus, SearchIndex, Store, StoreError,
    StoredBookmark, StoredItem,
};
use distlib_sync::{Availability, Catalogue, ImportedFile, SyncError, SyncState};
use iroh::SecretKey;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;
use tracing::Instrument as _;

use crate::{
    availability::Seen,
    rpc::Error,
    tasks::{self, Downloaded, Source, Tasks},
    uploads::{Staged, UploadError, UploadId, Uploaded, Uploads},
};

/// A ceiling on a page's `limit` — `library.search`'s and `library.list`'s —
/// whatever a caller asks for.
///
/// This listener is loopback and token-gated (§7.1, P1-25), so this is a
/// guard against a mistake rather than an attacker — but tantivy's
/// `TopDocs::with_limit` allocates a heap sized to it, and no legitimate
/// caller of a personal library needs a single page bigger than this.
const MAX_PAGE: usize = 500;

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

/// This node's adds written to the catalogue and not in the read model yet,
/// with the bytes each adds to what this node added: counted against its
/// pledge beside what the read model has (#310). Held by one add at a time,
/// from its pledge check until it is written, so adds at once count each
/// other.
#[derive(Debug, Clone, Default)]
pub struct UnprojectedAdds(Arc<tokio::sync::Mutex<BTreeMap<ItemId, u64>>>);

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

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<BTreeSet<ItemId>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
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
            "node.status" => self.status().await,
            "group.members" => self.members().await,
            "group.propose_add" => self.propose_add(parse(params)?).await,
            "group.propose_expel" => self.propose_expel(parse(params)?).await,
            "group.propose_core" => self.propose_core(parse(params)?).await,
            "group.pending" => self.pending(),
            "group.approve" => self.approve(parse(params)?).await,
            "group.withdraw" => self.withdraw(parse(params)?).await,
            "group.raise_protocol" => self.raise_protocol().await,
            "group.pledge_set" => self.pledge_set(parse(params)?).await,
            "group.ticket" => self.ticket(),
            "group.suspects" => self.suspects().await,
            "group.check" => self.check(parse(params)?).await,
            "admin.reindex" => self.reindex().await,
            "library.search" => self.search(parse(params)?).await,
            "library.list" => self.list(parse(params)?).await,
            "library.item" => self.item(parse(params)?).await,
            "library.add" => self.add(parse(params)?).await,
            "library.download" => self.download(parse(params)?).await,
            "library.task" => self.task(parse(params)?),
            "library.edit_metadata" => self.edit_metadata(parse(params)?).await,
            "community.rate" => self.rate(parse(params)?).await,
            "community.review" => self.review(parse(params)?).await,
            "community.bookmark" => self.bookmark(parse(params)?).await,
            "community.bookmark_delete" => self.bookmark_delete(parse(params)?).await,
            "community.bookmarks" => self.bookmarks(parse(params)?).await,
            "community.wish_create" => self.wish_create(parse(params)?).await,
            "community.wish_list" => self.wish_list(parse(params)?).await,
            "community.wish_comment" => self.wish_comment(parse(params)?).await,
            "community.wish_fulfill" => self.wish_fulfill(parse(params)?).await,
            other => Err(Error::method_not_found(other)),
        }
    }

    /// `node.status` — who this node is and where it stands in its group.
    async fn status(&self) -> Result<Value, Error> {
        let storage = self.storage().await?;
        let membership = self.node.membership();
        let me = self.node.id();

        // Only a voter has a Raft to report on. A follower answers `null` for
        // both rather than inventing a state, since "this node is following"
        // is a different thing from "this node is a follower of a term".
        let (raft, leader) = match self.node.raft() {
            Some(raft) => {
                let metrics = raft.metrics();
                let metrics = metrics.borrow();
                (
                    Some(format!("{:?}", metrics.state)),
                    metrics
                        .current_leader
                        .and_then(|id| MemberId::try_from(id).ok()),
                )
            }
            None => (None, None),
        };

        Ok(json!({
            "member": me,
            "group": membership.group_id(),
            // Derived, not configured — the log decides who votes.
            "core": membership.is_core(&me),
            "members": membership.len(),
            "core_group": membership.core().keys().collect::<Vec<_>>(),
            // The log index this membership last changed at: what a proposal is
            // checked against, so a caller can see whether it is looking at a
            // current view.
            "changed_at": membership.changed_at(),
            "raft": raft,
            "leader": leader,
            // How far a follower has read the log. Null on a voter, which gets
            // the log pushed to it rather than fetching it.
            "followed_upto": (!self.node.is_core()).then(|| self.node.followed_upto()),
            // A count, not a listing. Status is a summary and every other field
            // in it is one line; `group.pending` is where the detail lives.
            "pending": membership.pending().count(),
            // Fixed at founding, so null until there is a group.
            "settings": membership.group_id().map(|_| membership.settings()),
            "protocol": membership.group_id().map(|_| protocol(&membership)),
            // Null while this node follows the log; why it stopped once the
            // group speaks a protocol this build does not (5d-8).
            "upgrade_required": self.node.upgrade_required(),
            // Null until custody has been computed.
            "custody": self.custody.status(),
            "pins": *self.pins.borrow(),
            "repairs": self.repairs.counts(),
            "checks": checks_block(self.checks.status()),
            "storage": storage,
            "sync": sync_block(&self.catalogue.sync_status().borrow()),
            "beats_dropped": self.availability.beats_dropped(),
            "read_model": read_model_block(self.projection.status()),
        }))
    }

    /// The bytes this node keeps, by reason, against its storage limit.
    async fn storage(&self) -> Result<Value, Error> {
        let usage = self.blobs.usage().await.map_err(net_error)?;
        let unpublished_own_items = self.recheck_unpublished_own().await;
        Ok(json!({
            "limit_bytes": self.storage.limit(),
            // `null` until the node's first count of them is done (6g-8b1).
            "own_bytes": usage.map(|usage| usage.own_bytes),
            "custody_bytes": usage.map(|usage| usage.custody_bytes),
            "emergency_bytes": usage.map(|usage| usage.emergency_bytes),
            "cache_bytes": usage.map(|usage| usage.cache_bytes),
            // What is not cache over the limit on its own: nothing left to evict.
            "mandatory_over_limit": usage.is_some_and(|usage| self
                .storage
                .limit()
                .is_some_and(|limit| usage.mandatory_bytes() > limit.get())),
            "last_collection_at": self.collections.borrow().map(micros_since_epoch),
            // Kept, not let go of; one the catalogue gains since is not counted.
            // `null` until the catalogue has been checked for them (6g-8f).
            "unpublished_own_items": unpublished_own_items,
        }))
    }

    /// `group.ticket` — directions for somebody who has been admitted (§4.3).
    ///
    /// Built here rather than by the caller because the addresses come from
    /// Raft's own membership, which only a running node holds. The relay
    /// settings come from this node's configuration: a joiner has to reach the
    /// group the same way this node does.
    ///
    /// Not a credential. Anyone may ask for one, and holding it grants nothing
    /// — admission is a committed `MemberAdded`, and until that exists a
    /// ticket-holder is refused at the allowlist like anybody else.
    fn ticket(&self) -> Result<Value, Error> {
        let membership = self.node.membership();
        let group = membership
            .group_id()
            .ok_or_else(|| Error::failed("this node is in no group yet"))?;

        let ticket = Ticket {
            group,
            core: self.node.core_addresses(),
            relay_mode: self.net.relay_mode,
            relay_urls: self.net.relay_urls.clone(),
        };

        Ok(json!({ "ticket": ticket.to_string(), "group": group }))
    }

    /// `group.members` — the membership as this node has it.
    async fn members(&self) -> Result<Value, Error> {
        let added = self.store.added_bytes().await.map_err(query_error)?;
        let membership = self.node.membership();
        let red: HashSet<MemberId> = self
            .suspects_now(&membership)
            .await?
            .into_iter()
            .filter(Suspect::is_red)
            .map(|suspect| suspect.member)
            .collect();
        let settings = membership.settings();
        let members: Vec<Value> = membership
            .members()
            .map(|record| {
                let added = added.get(&record.member_id).copied().unwrap_or(0);
                json!({
                    "member": record.member_id,
                    "name": record.display_name,
                    "pledge_bytes": record.pledge_bytes,
                    "required_pledge_bytes": settings.required_pledge(added),
                    "core": membership.is_core(&record.member_id),
                    // Null while it is not judged: offline, or what it holds
                    // not known yet.
                    "coverage": self.coverage.of(&record.member_id),
                    // Failures from at least two probers within the window.
                    "red": red.contains(&record.member_id),
                })
            })
            .collect();

        Ok(json!({
            "group": membership.group_id(),
            "changed_at": membership.changed_at(),
            "members": members,
        }))
    }

    /// The members with probe failures that count (D12); none before the
    /// catalogue opens, which is a moment after the group is known.
    async fn suspects_now(&self, membership: &MembershipState) -> Result<Vec<Suspect>, Error> {
        let failures = match self.catalogue.probe_failures().await {
            Ok(failures) => failures,
            Err(SyncError::NoGroupYet) => return Ok(Vec::new()),
            Err(error) => return Err(sync_error(error)),
        };
        Ok(suspects(failures, membership, SystemTime::now()))
    }

    /// `group.suspects` — the members with probe failures that count, the
    /// most probers first (D12), each with every prober's latest failure.
    async fn suspects(&self) -> Result<Value, Error> {
        let membership = self.node.membership();
        let name = |member: &MemberId| membership.member(member).map(|record| &record.display_name);
        let mut listed = Vec::new();
        for suspect in self.suspects_now(&membership).await? {
            let mut failures = Vec::with_capacity(suspect.failures.len());
            for recorded in &suspect.failures {
                let title = self
                    .store
                    .item(recorded.item)
                    .await
                    .map_err(query_error)?
                    .and_then(|stored| stored.item.title);
                failures.push(json!({
                    "prober": recorded.prober,
                    "prober_name": name(&recorded.prober),
                    "item": recorded.item,
                    "title": title,
                    "blob": recorded.failure.blob,
                    "chunk": recorded.failure.chunk,
                    "in_a_row": recorded.failure.in_a_row,
                    "written": recorded.written,
                }));
            }
            listed.push(json!({
                "member": suspect.member,
                "name": name(&suspect.member),
                "red": suspect.is_red(),
                "failures": failures,
            }));
        }
        Ok(json!({ "suspects": listed }))
    }

    /// `group.check` — probes a member now, from this node (D12's check now):
    /// `outcome` is `passed`, `failed`, `unreachable`, or null with nothing
    /// of it to probe.
    async fn check(&self, params: Check) -> Result<Value, Error> {
        let outcome = self
            .probes
            .check(params.member)
            .await
            .map_err(probe_error)?
            .map(|probed| match probed {
                Probed::Passed => "passed",
                Probed::Failed => "failed",
                Probed::Unreachable => "unreachable",
            });
        Ok(json!({ "outcome": outcome }))
    }

    /// `group.pending` — the changes waiting for approvals (§4.4 step 2).
    ///
    /// `needed` and `approvals` are both measured against the core group as it
    /// stands now — `approvals` counts only those from members who are still
    /// voters — which is what the fold will do when the next approval lands.
    /// So a proposal can be one approval away today and two away tomorrow, and
    /// this reports what is true when asked rather than what was true when it
    /// was proposed.
    ///
    /// `approved_by_you` because the list is the same for everyone who asks,
    /// and the one thing that differs — whether *this* member has already
    /// agreed — is what decides whether there is anything left for them to do.
    fn pending(&self) -> Result<Value, Error> {
        let membership = self.node.membership();
        let me = self.node.id();
        let pending: Vec<Value> = membership
            .pending()
            .map(|(proposal, entry)| {
                let approvals: Vec<_> = membership.approvals_counting(entry).collect();
                json!({
                    "proposal": proposal,
                    "proposer": entry.proposer(),
                    "what": describe(entry.event(), &membership),
                    "approved_by_you": approvals.contains(&me),
                    "approvals": approvals,
                    "needed": membership.approvals_needed(entry.event()),
                    // A count of further *changes*, not a duration: it only
                    // moves when the group commits something. Named so a
                    // caller cannot read it as time.
                    "expires_after_changes": membership.expires_after(proposal),
                })
            })
            .collect();

        Ok(json!({
            "changed_at": membership.changed_at(),
            "pending": pending,
        }))
    }

    /// `group.approve` — agree to a pending proposal (§4.4 step 2).
    ///
    /// **Answers about the proposal, not about the approval.** An approval is
    /// never itself a proposal — the fold dispatches it rather than holding it —
    /// so asking after the approval's own log index would always answer
    /// "applied", which is true of the approval and says nothing about the
    /// thing it was cast on. The caller wants to know whether the change has
    /// happened yet, and that is a question about the proposal's index.
    ///
    /// A repeat is committed, not refused — the fold accepts it on purpose, see
    /// `MembershipState::approve` — but answered with `already_approved`, read
    /// before committing since afterwards the two cases look the same.
    async fn approve(&self, params: Proposal) -> Result<Value, Error> {
        let me = self.node.id();
        let membership = self.node.membership();
        let already = membership
            .pending()
            .find(|(index, _)| *index == params.proposal)
            .is_some_and(|(_, entry)| membership.approvals_counting(entry).any(|a| a == me));

        self.commit(MembershipEvent::Approved {
            proposal: params.proposal,
        })
        .await?;
        let mut answer = self.outcome(params.proposal);
        answer["already_approved"] = json!(already);
        Ok(answer)
    }

    /// `group.raise_protocol` — propose raising the group one protocol up
    /// (5d-7), which a majority of the core decides.
    ///
    /// Refused here, before anything is proposed, while a core member does not
    /// speak it: the fold would refuse it too, and a refused proposal is still
    /// an entry in the log.
    async fn raise_protocol(&self) -> Result<Value, Error> {
        let membership = self.node.membership();
        let to = membership.protocol() + 1;
        if let Some(member) = membership.core_not_speaking(to).next() {
            let refused = ConsensusError::CoreLacksProtocol {
                member,
                protocol: to,
            };
            return Err(Error::failed(refused.to_string()));
        }
        let mut answer = self.propose(MembershipEvent::ProtocolRaised { to }).await?;
        answer["to"] = json!(to);
        Ok(answer)
    }

    /// `group.withdraw` — take back a proposal of your own.
    ///
    /// No member parameter, for the same reason `group.pledge_set` has none:
    /// only the proposer may withdraw, so accepting one would only produce
    /// proposals the group refuses.
    async fn withdraw(&self, params: Proposal) -> Result<Value, Error> {
        self.commit(MembershipEvent::Withdrawn {
            proposal: params.proposal,
        })
        .await?;
        // Not `outcome`: a withdrawn proposal is not pending, and reporting
        // that as "applied" would say the change had taken effect when the
        // point of withdrawing was that it will not.
        Ok(json!({
            "changed_at": self.node.membership().changed_at(),
            "proposal": params.proposal,
            "withdrawn": true,
        }))
    }

    /// `group.propose_add` — admit a member (§4.3).
    async fn propose_add(&self, params: ProposeAdd) -> Result<Value, Error> {
        self.propose(MembershipEvent::MemberAdded {
            member: MemberProfile {
                member_id: params.member,
                display_name: params.name.unwrap_or_default(),
                // Theirs to set, not ours: §5.5 makes custodian assignment
                // depend on it, and `PledgeChanged` is self-only for that
                // reason. Admitting somebody does not speak for their storage.
            },
        })
        .await
    }

    /// `group.propose_expel` — remove a member (§4.4). With `with_evidence`,
    /// the reason names the member's probe failures that count (D12), after
    /// the reason given, if any; the answer says the reason recorded.
    async fn propose_expel(&self, params: ProposeExpel) -> Result<Value, Error> {
        let ProposeExpel {
            member,
            reason,
            with_evidence,
        } = params;
        let reason = if with_evidence {
            let membership = self.node.membership();
            let suspect = self
                .suspects_now(&membership)
                .await?
                .into_iter()
                .find(|suspect| suspect.member == member)
                .ok_or_else(|| {
                    Error::invalid_params(format!(
                        "no probe failure of {} counts, so there is no evidence to give",
                        member.fmt_short()
                    ))
                })?;
            evidence_reason(reason.as_deref(), &suspect, &membership)
        } else {
            reason.ok_or_else(|| Error::invalid_params("an expulsion needs a reason"))?
        };
        let mut answer = self
            .propose(MembershipEvent::MemberExpelled {
                member,
                reason: reason.clone(),
            })
            .await?;
        answer["reason"] = json!(reason);
        Ok(answer)
    }

    /// `group.propose_core` — move, add or drop one core node (§4.2).
    ///
    /// **A delta, though the event is not.** [`MembershipEvent::CoreGroupChanged`]
    /// carries the whole desired core group, because a node map is what openraft
    /// is handed; but building that map is a read-modify-write, and where it
    /// happens decides whether it is safe. Done here, the read and the signature
    /// are the same node's, one await apart, and [`ConsensusError::StaleProposal`]
    /// covers the gap — the event is signed against the `changed_at` the map was
    /// read at, so a change that landed in between refuses this one rather than
    /// silently reverting it. A caller that assembled the map itself would sign
    /// against a `changed_at` newer than its own read, and that guard would pass
    /// while the map put back an address, a voter, or a demotion the group had
    /// just decided.
    ///
    /// So the caller names one member and says which of two things should
    /// become of them — `"change": "set"` with an address, or
    /// `"change": "remove"` — and never has to know where the others are.
    ///
    /// An address given replaces whatever the log holds rather than adding to
    /// it: a node that moved is not at both addresses, and a stale one left
    /// behind is a path every peer keeps trying. Removal is a demotion, not an
    /// expulsion; they stay a member.
    ///
    /// [`ConsensusError::StaleProposal`]: distlib_consensus::ConsensusError::StaleProposal
    async fn propose_core(&self, params: ProposeCore) -> Result<Value, Error> {
        let membership = self.node.membership();
        let mut core = membership.core().clone();

        // Either arm refuses a request that would change nothing, rather than
        // committing it as a no-op. The event would apply — the map is valid —
        // and applying it moves `changed_at`, which invalidates every proposal
        // in flight. Nothing should be able to do that by asking for something
        // that was already true.
        match params {
            ProposeCore::Set { member, addr } => {
                if core.get(&member) == Some(&addr) {
                    return Err(Error::invalid_params(format!(
                        "{member} is already a core node at that address"
                    )));
                }
                core.insert(member, addr);
            }
            ProposeCore::Remove { member } => {
                if core.remove(&member).is_none() {
                    return Err(Error::invalid_params(format!(
                        "{member} is not a core node"
                    )));
                }
            }
        }

        self.propose(MembershipEvent::CoreGroupChanged {
            core: core.into_iter().collect(),
        })
        .await
    }

    /// `group.pledge_set` — set *this* node's storage pledge.
    ///
    /// No member parameter, and that is the rule rather than a simplification:
    /// a pledge may only be set by the member it belongs to, so accepting one
    /// would only produce proposals the group refuses.
    ///
    /// Refused when what this node added requires more than twice the
    /// pledge (D8), and one below the group's minimum, before proposing.
    async fn pledge_set(&self, params: PledgeSet) -> Result<Value, Error> {
        // The space for own items and the cache is what the limit leaves.
        if let Some(limit) = self.storage.limit()
            && params.bytes >= limit.get()
        {
            return Err(Error::invalid_params(format!(
                "a pledge of {} bytes is not below this node's storage limit of {limit} bytes",
                params.bytes
            )));
        }
        // Before proposing, as the fold would refuse it: a refused proposal
        // is still an entry in the log.
        self.node
            .membership()
            .check_pledge(params.bytes)
            .map_err(|error| Error::invalid_params(error.to_string()))?;
        let requirement = Requirement {
            pledge_bytes: params.bytes,
            ..self
                .requirement(0, &mut *self.unprojected_adds.0.lock().await)
                .await?
        };
        if requirement.standing() == PledgeStanding::FarUnder {
            return Err(Error::invalid_params(requirement.far_under("this pledge")));
        }
        let weight = self
            .node
            .membership()
            .settings()
            .weight_rule()
            .weight(params.bytes);
        let mut answer = self
            .propose(MembershipEvent::PledgeChanged {
                member: self.node.id(),
                pledge_bytes: params.bytes,
            })
            .await?;
        answer["under_pledged"] = requirement.under_pledged();
        answer["weight_bytes"] = weight.into();
        Ok(answer)
    }

    /// This node's pledge, and what it would be required to pledge with
    /// `more_bytes` of content added (D8), on top of what the read model
    /// says it added and its `unprojected` adds, those the read model has
    /// now let go of.
    async fn requirement(
        &self,
        more_bytes: u64,
        unprojected: &mut BTreeMap<ItemId, u64>,
    ) -> Result<Requirement, Error> {
        let projected = self
            .store
            .projected(unprojected.keys().copied().collect())
            .await
            .map_err(query_error)?;
        unprojected.retain(|item, _| !projected.contains(item));
        // Read after: an add projected between the two counts twice, which
        // asks too much for a moment rather than too little.
        let me = self.node.id();
        let added = self.store.added_bytes().await.map_err(query_error)?;
        let added = added
            .get(&me)
            .copied()
            .unwrap_or(0)
            .saturating_add(unprojected.values().sum());
        let membership = self.node.membership();
        Ok(Requirement {
            pledge_bytes: membership
                .member(&me)
                .map_or(0, |record| record.pledge_bytes),
            required_pledge_bytes: membership
                .settings()
                .required_pledge(added.saturating_add(more_bytes)),
        })
    }

    /// `admin.reindex` — rebuilds the read model from the document, the same
    /// replay a cold start runs (§5.4, P2-19). Blocks until it has finished,
    /// which for a settled catalogue is the point: a caller asking to reindex
    /// wants to know it is done, not that it was queued, and which items did
    /// not project (6g-3).
    async fn reindex(&self) -> Result<Value, Error> {
        let not_projected = self
            .projection
            .reindex()
            .await
            .map_err(|error| Error::failed(error.to_string()))?;
        Ok(json!({ "not_projected": not_projected }))
    }

    /// `library.search` — ranks items in the search index for `query`, then
    /// reads each hit's fields back from the read model to show for it.
    ///
    /// **Two reads, not one, and deliberately.** `SearchIndex::search`'s own
    /// doc comment says why: it stores only enough to rank and identify a hit,
    /// not a second copy of the row to go stale in one of the two places.
    /// Hits are read in the order the index returned them, one at a time
    /// rather than a single `IN (...)`, because that order *is* the ranking —
    /// a batched query would have to be reassembled into it afterwards for no
    /// saving at the sizes a `limit` here ever asks for.
    ///
    /// **Paged by `offset` and `limit`**, and answers with `total`, the
    /// number of matches in all (3a-6). **No `filters`**, though the plan's
    /// own sketch names them — see [`Search`]'s doc comment.
    async fn search(&self, params: Search) -> Result<Value, Error> {
        let page = self
            .search
            .search_page(&params.query, params.offset, params.limit.min(MAX_PAGE))
            .await
            .map_err(query_error)?;

        let seen = self.seen();
        let mut results = Vec::with_capacity(page.items.len());
        for id in page.items {
            // `item_fields`, not `item`: a hit is shown a summary, and reading
            // every file row along with it would be a query this response
            // never uses the answer to — `library.item` is where a caller
            // reads those.
            if let Some(stored) = self
                .store
                .item_fields(id)
                .await
                .map_err(|error| Error::failed(error.to_string()))?
            {
                results.push(hit(&stored, &seen));
            }
        }
        Ok(json!({ "results": results, "total": page.total }))
    }

    /// `library.list` — every item, a page at a time, for browsing (3a-6).
    ///
    /// Ordered by title, ignoring case, untitled last — see [`Store::page`],
    /// including why a title starting with an accented letter sorts after
    /// `Z`. Answers with the same summaries as `library.search`, and `total`,
    /// the number of items in all. An offset past the end is an empty page,
    /// not an error: it is where a caller who asked for one page too many
    /// honestly is.
    async fn list(&self, params: List) -> Result<Value, Error> {
        let page = self
            .store
            .page(params.offset, params.limit.min(MAX_PAGE))
            .await
            .map_err(|error| Error::failed(error.to_string()))?;
        let seen = self.seen();
        let results: Vec<Value> = page.items.iter().map(|stored| hit(stored, &seen)).collect();
        Ok(json!({ "results": results, "total": page.total }))
    }

    /// `library.item` — the full record the read model holds for one item;
    /// its `availability`: `held`, `providers`, the online `holders` and
    /// `unknown` members behind them, and who is `online`; and current
    /// members' `ratings`,
    /// `reviews` and `bookmarks`.
    async fn item(&self, params: ItemParams) -> Result<Value, Error> {
        let stored = self
            .store
            .item(params.item_id)
            .await
            .map_err(|error| Error::failed(error.to_string()))?
            .ok_or_else(|| Error::failed(format!("no such item: {}", params.item_id)))?;

        let mut record = summary(&stored);
        record["lang"] = json!(stored.item.lang);
        record["description"] = json!(stored.item.description);
        record["files"] = json!(stored.item.files);
        // Whoever wrote its file list first, member or not any more.
        record["added_by"] = json!(stored.creator);
        // Null until custody has been computed.
        record["custodians"] = json!(self.custody.custodians(&stored.custody_item()));
        record["last_modified"] = json!(stored.last_modified);
        record["availability"] = self.seen().of(&params.item_id);
        record["ratings"] = ratings_summary(&stored.ratings, self.node.id());
        record["reviews"] = stored
            .reviews
            .iter()
            .map(|(member, review)| json!({ "member": member, "review": review }))
            .collect();
        record["bookmarks"] = self
            .store
            .bookmarks_of(params.item_id)
            .await
            .map_err(|error| Error::failed(error.to_string()))?
            .iter()
            .map(bookmark_json)
            .collect();
        Ok(record)
    }

    /// Who is online and what they hold, as of now.
    fn seen(&self) -> Seen<'_> {
        Seen::now(&self.availability, self.catalogue.holdings())
    }

    /// `library.edit_metadata` — writes the fields given, and only those.
    ///
    /// **One entry per field, and a field not named is not touched.** The
    /// catalogue is last-writer-wins per key, so two members editing the same
    /// item's title and genres at the same time both keep their edit; writing
    /// the whole record would have the second erase the first's. That is also
    /// why **a field cannot be cleared** here: "no value" has no entry to write
    /// that would not erase somebody else's concurrent one, and the catalogue
    /// has no tombstone for a field yet.
    ///
    /// **The item must already be in this node's document**, which is asked
    /// rather than the read model, since the document is what gets written.
    /// Editing an item nobody added would create one out of nothing but
    /// metadata — no files, and an id nothing fingerprints to.
    async fn edit_metadata(&self, params: EditMetadata) -> Result<Value, Error> {
        let EditMetadata { item_id, fields } = params;
        let mut edit = Item::new(item_id);
        edit.set(fields);
        if edit == Item::new(item_id) {
            return Err(Error::invalid_params(
                "library.edit_metadata needs at least one field to write",
            ));
        }
        self.refuse_unknown_item(item_id).await?;
        self.catalogue.write(&edit).await.map_err(sync_error)?;
        Ok(json!({ "item_id": item_id }))
    }

    /// `community.rate` — rates an item as this node's member, or clears that
    /// rating with `rating: null`. `library.item` shows it once projected.
    async fn rate(&self, params: Rate) -> Result<Value, Error> {
        let Rate { item_id, rating } = params;
        self.refuse_unknown_item(item_id).await?;
        match rating {
            Some(rating) => self.catalogue.rate(item_id, rating).await,
            None => self.catalogue.clear_rating(item_id).await,
        }
        .map_err(sync_error)?;
        Ok(json!({ "item_id": item_id }))
    }

    /// `community.review` — reviews an item as this node's member, or clears
    /// that review with `review: null`.
    async fn review(&self, params: ReviewParams) -> Result<Value, Error> {
        let ReviewParams { item_id, review } = params;
        self.refuse_unknown_item(item_id).await?;
        match review {
            Some(review) => self.catalogue.review(item_id, &review).await,
            None => self.catalogue.clear_review(item_id).await,
        }
        .map_err(sync_error)?;
        Ok(json!({ "item_id": item_id }))
    }

    /// `community.bookmark` — leaves a bookmark on an item as this node's
    /// member, or edits one of its own when `bookmark_id` names it. An edit
    /// keeps when the bookmark was made.
    async fn bookmark(&self, params: BookmarkParams) -> Result<Value, Error> {
        let BookmarkParams {
            item_id,
            bookmark_id,
            position,
            note,
        } = params;
        self.refuse_unknown_item(item_id).await?;
        let (bookmark_id, created_at) = match bookmark_id {
            Some(id) => (id, self.own_bookmark(item_id, id).await?.created_at()),
            None => (
                BookmarkId::random().map_err(|error| Error::failed(error.to_string()))?,
                micros_since_epoch(SystemTime::now()),
            ),
        };
        let bookmark = Bookmark::new(position, note, created_at)
            .map_err(|error| Error::invalid_params(error.to_string()))?;
        self.catalogue
            .bookmark(item_id, bookmark_id, &bookmark)
            .await
            .map_err(sync_error)?;
        Ok(json!({ "item_id": item_id, "bookmark_id": bookmark_id }))
    }

    /// `community.bookmark_delete` — deletes one of this node's member's
    /// bookmarks.
    async fn bookmark_delete(&self, params: BookmarkDelete) -> Result<Value, Error> {
        let BookmarkDelete {
            item_id,
            bookmark_id,
        } = params;
        self.own_bookmark(item_id, bookmark_id).await?;
        self.catalogue
            .delete_bookmark(item_id, bookmark_id)
            .await
            .map_err(sync_error)?;
        Ok(json!({ "item_id": item_id, "bookmark_id": bookmark_id }))
    }

    /// `community.bookmarks` — current members' bookmarks, newest first,
    /// narrowed by `q` (text in the note, the item's title or the member's
    /// name), `member` and `item_id`. "Mine" is `member` set to this node's
    /// own (D13).
    async fn bookmarks(&self, params: Bookmarks) -> Result<Value, Error> {
        let Bookmarks { q, member, item_id } = params;
        let found = self
            .store
            .find_bookmarks(BookmarkFilter {
                text: q,
                member,
                item: item_id,
            })
            .await
            .map_err(|error| Error::failed(error.to_string()))?;
        let bookmarks: Vec<Value> = found
            .iter()
            .map(|listed| {
                let mut value = bookmark_json(&listed.stored);
                value["item_id"] = json!(listed.item);
                value["title"] = json!(listed.item_title);
                value["member_name"] = json!(listed.member_name);
                value
            })
            .collect();
        Ok(json!({ "bookmarks": bookmarks }))
    }

    /// `community.wish_create` — wishes for something as this node's member: a
    /// new wish, with this member as its creator (D10).
    async fn wish_create(&self, params: WishCreate) -> Result<Value, Error> {
        let WishCreate {
            kind,
            title,
            authors,
            description,
        } = params;
        if title.trim().is_empty() {
            return Err(Error::invalid_params("a wish needs a title"));
        }
        let wish_id = WishId::random().map_err(|error| Error::failed(error.to_string()))?;
        let entry = Wish::new(WishFields {
            kind,
            title: Some(title),
            authors: (!authors.is_empty()).then_some(authors),
            description,
            created_at: Some(micros_since_epoch(SystemTime::now())),
            status: WishStatus::Open,
        })
        .map_err(|error| Error::invalid_params(error.to_string()))?;
        self.catalogue
            .wish(wish_id, &entry)
            .await
            .map_err(sync_error)?;
        Ok(json!({ "wish_id": wish_id }))
    }

    /// `community.wish_list` — every wish the read model holds, resolved
    /// (D10), newest first, with its comments; `status` keeps only the open
    /// or the fulfilled ones.
    async fn wish_list(&self, params: WishList) -> Result<Value, Error> {
        let mut wishes: Vec<(WishId, ResolvedWish, BTreeMap<MemberId, Comment>)> = self
            .store
            .all_wishes()
            .await
            .map_err(|error| Error::failed(error.to_string()))?
            .into_iter()
            .filter_map(|(id, stored)| {
                Some((id, ResolvedWish::resolve(&stored.entries)?, stored.comments))
            })
            .filter(|(_, wish, _)| match params.status {
                None => true,
                Some(WishListStatus::Open) => !wish.is_fulfilled(),
                Some(WishListStatus::Fulfilled) => wish.is_fulfilled(),
            })
            .collect();
        wishes.sort_by_key(|(_, wish, _)| Reverse(wish.wished.created_at));

        // Each fulfilling item's title, read once however many wishes it
        // answers; `None` for one the read model has not projected yet.
        let mut titles: BTreeMap<ItemId, Option<String>> = BTreeMap::new();
        for (_, wish, _) in &wishes {
            for item_id in wish.fulfilled_by.values() {
                if !titles.contains_key(item_id) {
                    let stored = self
                        .store
                        .item_fields(*item_id)
                        .await
                        .map_err(|error| Error::failed(error.to_string()))?;
                    titles.insert(*item_id, stored.and_then(|stored| stored.item.title));
                }
            }
        }
        let wishes: Vec<Value> = wishes
            .iter()
            .map(|(id, wish, comments)| wish_json(*id, wish, comments, &titles))
            .collect();
        Ok(json!({ "wishes": wishes }))
    }

    /// `community.wish_comment` — comments on a wish as this node's member,
    /// replacing its earlier comment, or clears it with `comment: null`.
    async fn wish_comment(&self, params: WishCommentParams) -> Result<Value, Error> {
        let WishCommentParams { wish_id, comment } = params;
        self.known_wish_entries(wish_id).await?;
        match comment {
            Some(comment) => self.catalogue.wish_comment(wish_id, &comment).await,
            None => self.catalogue.clear_wish_comment(wish_id).await,
        }
        .map_err(sync_error)?;
        Ok(json!({ "wish_id": wish_id }))
    }

    /// `community.wish_fulfill` — says, as this node's member, that `item_id`
    /// answers the wish. Written into this member's own entry, so a creator
    /// fulfilling their own wish keeps what they wished for.
    async fn wish_fulfill(&self, params: WishFulfill) -> Result<Value, Error> {
        let WishFulfill { wish_id, item_id } = params;
        let entries = self.known_wish_entries(wish_id).await?;
        self.refuse_unknown_item(item_id).await?;
        let mine = entries.get(&self.node.id()).map_or_else(
            || WishFields {
                kind: None,
                title: None,
                authors: None,
                description: None,
                created_at: Some(micros_since_epoch(SystemTime::now())),
                status: WishStatus::Open,
            },
            |entry| entry.fields().clone(),
        );
        let entry = Wish::new(WishFields {
            status: WishStatus::Fulfilled { item_id },
            ..mine
        })
        .map_err(|error| Error::invalid_params(error.to_string()))?;
        self.catalogue
            .wish(wish_id, &entry)
            .await
            .map_err(sync_error)?;
        Ok(json!({ "wish_id": wish_id, "item_id": item_id }))
    }

    /// Every member's entry for `wish_id` in this node's document, or a
    /// refusal if none of them says what is wished for.
    async fn known_wish_entries(&self, wish_id: WishId) -> Result<BTreeMap<MemberId, Wish>, Error> {
        let entries = self.catalogue.wishes(wish_id).await.map_err(sync_error)?;
        match ResolvedWish::resolve(&entries) {
            Some(_) => Ok(entries),
            None => Err(Error::failed(format!("no such wish: {wish_id}"))),
        }
    }

    /// This node's member's bookmark `id` on `item_id`, as the document holds
    /// it, or a refusal saying there is none.
    async fn own_bookmark(&self, item_id: ItemId, id: BookmarkId) -> Result<Bookmark, Error> {
        let me = self.node.id();
        self.catalogue
            .bookmarks(item_id)
            .await
            .map_err(sync_error)?
            .into_iter()
            .find(|read| read.member == me && read.id == id)
            .map(|read| read.bookmark)
            .ok_or_else(|| Error::failed(format!("you have no bookmark {id} on {item_id}")))
    }

    /// Refuses an item this node's document has no entry of: writing about it
    /// would describe an item nobody added.
    async fn refuse_unknown_item(&self, item_id: ItemId) -> Result<(), Error> {
        match self.catalogue.item(item_id).await.map_err(sync_error)? {
            Some(_) => Ok(()),
            None => Err(Error::failed(format!("no such item: {item_id}"))),
        }
    }

    /// `library.add` — hash a file set, store it as blobs, and write a
    /// catalogue entry for it (2b-2; §6.1's "v1 — exact" dedup).
    ///
    /// The files are the item for good: `item_id` is their fingerprint (§5.2,
    /// D4). An item already at that id is left as it is, so a worse guess at
    /// a title cannot replace a better one. Two nodes adding the same files
    /// compute the same id, so they converge on one item without
    /// coordinating.
    ///
    /// Every file imported is kept as this node's own, whether or not the
    /// item was new: whoever adds files means to share them.
    async fn add(&self, params: Add) -> Result<Value, Error> {
        // Taken first, so a refused call still deletes its uploads, when
        // `_staged` is dropped.
        let (uploaded, _staged) = self.take_uploads(&params.uploads)?;
        let (item, imported) = self
            .item_from_files(files_or_uploads(&params.files, &uploaded)?)
            .await?;
        let id = item.id;
        // One add at a time through its checks: each counts the ones before
        // it, against the pledge and the storage limit (#310).
        let existing = self.catalogue.item(id).await.map_err(sync_error)?;
        let (growth, requirement, _admitted) = {
            let mut unprojected = self.unprojected_adds.0.lock().await;
            // An add of the same files at once is written but not read yet.
            let growth: u64 = if existing.is_some() || unprojected.contains_key(&id) {
                0
            } else {
                item.blob_sizes().into_values().fold(0, u64::saturating_add)
            };
            let requirement = self.requirement(growth, &mut unprojected).await?;
            if growth > 0 && requirement.standing() == PledgeStanding::FarUnder {
                return Err(Error::failed(requirement.far_under("adding these files")));
            }
            // Held until the files are kept, which counts them from then on.
            let (room, admitted) = self
                .storage
                .admit_own(id, item.blob_sizes())
                .await
                .map_err(storage_error)?;
            if let Room::Short(short_by) = room {
                tracing::warn!(item = %id, short_by, "over the storage limit with the whole cache evicted");
            }
            if growth > 0 {
                unprojected.insert(id, growth);
            }
            (growth, requirement, admitted)
        };
        let written = self.keep_and_write(item, &imported, existing, params).await;
        if written.is_err() && growth > 0 {
            self.unprojected_adds.0.lock().await.remove(&id);
        }
        let mut answer = written?;
        answer["under_pledged"] = requirement.under_pledged();
        self.recheck_holdings(id).await;
        Ok(answer)
    }

    /// Keeps `imported` as this node's own, then writes `item` unless it is
    /// `existing` already, and answers `library.add` with what it did.
    async fn keep_and_write(
        &self,
        item: Item,
        imported: &[ImportedFile],
        existing: Option<Item>,
        params: Add,
    ) -> Result<Value, Error> {
        let id = item.id;
        // Kept before the item is written, so the catalogue never names files
        // nothing keeps (#185). An add that fails or stops in between leaves
        // tags of an item nobody can see, let go of at the next start, when no
        // other add can need them.
        for file in imported {
            self.blobs
                .keep(KeepReason::Own, id, file.hash)
                .await
                .map_err(net_error)?;
        }
        match existing {
            Some(existing) => {
                // Nothing written, so the tags above go on disk here.
                self.catalogue.flush().await.map_err(sync_error)?;
                Ok(json!({
                    "item_id": id,
                    "created": false,
                    "title": existing.title,
                }))
            }
            None => self.write_new_item(item, params).await,
        }
    }

    /// Receives one upload for `library.add`, of the `declared` bytes its
    /// sender said: refused when larger than an upload may be, or when it
    /// would leave the volume short of its free space (#280).
    pub async fn receive_upload(
        &self,
        filename: &str,
        declared: u64,
        body: Body,
    ) -> Result<Uploaded, UploadError> {
        let max = self.uploads.max_bytes();
        if declared > max {
            return Err(UploadError::TooLarge { max });
        }
        // Held while it is written; once it is, the volume's free space shows
        // it.
        let _writing = self.storage.reserve_for_file(declared).await?;
        self.uploads.receive(filename, declared, body).await
    }

    /// Takes the uploads named: their paths, and the guards that delete them
    /// when dropped.
    fn take_uploads(&self, uploads: &[UploadId]) -> Result<(Vec<PathBuf>, Vec<Staged>), Error> {
        let taken: Vec<_> = uploads
            .iter()
            .map(|upload| self.uploads.take(*upload))
            .collect::<Result<_, _>>()
            .map_err(|error| Error::invalid_params(error.to_string()))?;
        Ok(taken.into_iter().unzip())
    }

    /// An item of the files at `paths`, its id the fingerprint of what it
    /// holds, and the imported blobs, each once, kept until they are tagged.
    /// Two files with the same bytes are two files (C63); two different files
    /// under one name are refused here, while whoever named them can still
    /// rename one, and the same file given twice is one.
    async fn item_from_files(&self, paths: &[PathBuf]) -> Result<(Item, Vec<ImportedFile>), Error> {
        let mut named: BTreeMap<String, (&PathBuf, FileRecord)> = BTreeMap::new();
        let mut imported = BTreeMap::new();
        for path in paths {
            let (file, filename, record) = self.hash_file(path).await?;
            if let Some((first, earlier)) = named.get(&filename) {
                if earlier.blob == record.blob {
                    continue;
                }
                return Err(Error::invalid_params(format!(
                    "{} and {} are two different files both called {filename} — rename one, \
                     since an item's files have to be tellable apart by the names they are \
                     stored under",
                    first.display(),
                    path.display(),
                )));
            }
            imported.entry(file.hash).or_insert(file);
            named.insert(filename, (path, record));
        }
        let files = named
            .into_iter()
            .map(|(filename, (_, record))| (filename, record))
            .collect();
        let item = Item::of_files(files)
            .expect("`files` is non-empty: the params ask for at least one file");
        Ok((item, imported.into_values().collect()))
    }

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
    async fn recheck_unpublished_own(&self) -> Option<usize> {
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

    /// Writes `item` as a new item, with every field `params` gives.
    async fn write_new_item(&self, mut item: Item, params: Add) -> Result<Value, Error> {
        item.kind = Some(params.kind);
        item.title = params.title;
        item.authors = (!params.authors.is_empty()).then_some(params.authors);
        item.genres = (!params.genres.is_empty()).then_some(params.genres);
        item.series = params.series;
        item.year = params.year;
        item.lang = params.lang;
        item.description = params.description;
        self.catalogue.write(&item).await.map_err(sync_error)?;
        Ok(json!({
            "item_id": item.id,
            "created": true,
            "title": item.title,
        }))
    }

    /// `library.download` — fetch an item's files from whoever has them, and
    /// write them out to a directory (2b-3).
    ///
    /// Everything that can be the caller's mistake is refused before the
    /// answer. The fetching then runs as a task that `library.task` reports
    /// on, so a page reload does not end it (phase 3's D4). `file` names a
    /// content hash, the key of an item's files. No deadline: a provider that
    /// cannot be reached fails rather than hangs.
    ///
    /// Nothing is overwritten, and a failed download leaves the files it
    /// finished: asking again fetches only what is missing.
    async fn download(&self, params: Download) -> Result<Value, Error> {
        // The members serving it would refuse its content anyway (5b-5b).
        let membership = self.node.membership();
        if !membership.pledges_the_minimum(&self.node.id()) {
            return Err(Error::failed(format!(
                "downloading needs a pledge of at least {} bytes, the group's minimum; pledge first",
                membership.settings().min_pledge_bytes
            )));
        }
        let dest = self.download_destination(params.dest)?;
        // An item the read model does not have yet is one this node has not
        // synced, so "no such item" is the truth about this node.
        let item = self
            .store
            .item(params.item_id)
            .await
            .map_err(|error| Error::failed(error.to_string()))?
            .ok_or_else(|| Error::failed(format!("no such item: {}", params.item_id)))?
            .item;
        let wanted = files_to_download(params.item_id, item.files, params.file.as_deref())?;
        let targets = targets_in(&dest, wanted).await?;
        self.store
            .mark_used(params.item_id, SystemTime::now())
            .await
            .map_err(query_error)?;
        let reserved = self
            .make_room_for_download(params.item_id, &targets)
            .await?;

        let bytes = targets.iter().map(|target| target.record.size).sum();
        let task = self.tasks.start_download(
            params.item_id,
            item.title.clone(),
            targets.len() as u64,
            bytes,
        );
        let answer = json!({
            "task_id": task.id(),
            "item_id": params.item_id,
            "title": item.title,
            "files": targets
                .iter()
                .map(|target| json!({
                    "file": target.record.blob,
                    "filename": target.filename,
                    "path": target.path,
                }))
                .collect::<Vec<_>>(),
        });
        let providers = self.providers_of(&params.item_id);
        self.finish_download_in_background(params.item_id, targets, providers, task, reserved);
        Ok(answer)
    }

    /// Makes room for the files of `targets` not at their destination yet,
    /// held until the download ends, and refuses the download when even the
    /// whole cache is not room enough. The cache is evicted all the same, so
    /// asking again after freeing some space finds it free.
    async fn make_room_for_download(
        &self,
        item_id: ItemId,
        targets: &[Target],
    ) -> Result<Reservation, Error> {
        // Each blob once: two files may share it (C63).
        let files: BTreeMap<ContentHash, u64> = targets
            .iter()
            .filter(|target| !target.in_place)
            .map(|target| (target.record.blob, target.record.size))
            .collect();
        let (room, reserved) = self
            .storage
            .make_room(item_id, KeepReason::Cache, files)
            .await
            .map_err(storage_error)?;
        if let Room::Short(short_by) = room {
            return Err(Error::failed(format!(
                "no room for this download: it would take this node {short_by} bytes over its \
                 storage limit even with the whole cache evicted"
            )));
        }
        Ok(reserved)
    }

    /// Where a download writes: the directory named, which has to exist
    /// already, since creating it would turn a mistyped path into a new
    /// directory; or the node's own, created if need be.
    fn download_destination(&self, dest: Option<PathBuf>) -> Result<PathBuf, Error> {
        let dest = match dest {
            Some(dest) => dest,
            None => {
                std::fs::create_dir_all(&self.downloads).map_err(|error| {
                    Error::failed(format!("{}: {error}", self.downloads.display()))
                })?;
                self.downloads.clone()
            }
        };
        if !dest.is_dir() {
            return Err(Error::invalid_params(format!(
                "{}: not a directory to write files into",
                dest.display()
            )));
        }
        Ok(dest)
    }

    /// Every other member, in the order to ask them for `item_id`.
    fn providers_of(&self, item_id: &ItemId) -> Vec<MemberId> {
        let me = self.node.id();
        self.seen().ask_order(
            item_id,
            self.node
                .membership()
                .members()
                .map(|record| record.member_id)
                .filter(|member| *member != me),
        )
    }

    /// Fetches and writes `targets` for `task` in the background, then
    /// rechecks whether this node holds the item before the task says it has
    /// finished, so whoever waits on it finds the item held.
    fn finish_download_in_background(
        &self,
        item_id: ItemId,
        targets: Vec<Target>,
        providers: Vec<MemberId>,
        mut task: tasks::Download,
        reserved: Reservation,
    ) {
        // A clone, because the task outlives this call; every field is a
        // handle onto something shared.
        let api = self.clone();
        tokio::spawn(
            async move {
                let fetched = api.fetch_all(item_id, targets, &providers, &mut task).await;
                drop(reserved);
                match fetched {
                    Ok(files) => {
                        api.recheck_holdings(item_id).await;
                        task.finish(files);
                    }
                    Err(error) => task.fail(error.message),
                }
            }
            .in_current_span(),
        );
    }

    /// Rechecks whether this node holds `item_id`. A download is the one way
    /// content arrives that the document never hears of.
    async fn recheck_holdings(&self, item_id: ItemId) {
        let rechecked = async {
            let Some(item) = self.catalogue.item(item_id).await? else {
                return Ok(false);
            };
            self.catalogue.holdings().recheck(&item).await
        };
        if let Err(error) = rechecked.await {
            tracing::warn!(item = %item_id, %error, "could not work out whether this node now holds an item");
        }
    }

    /// `library.download`'s background half: fetches what is not here yet and
    /// writes every file out, reporting progress to `task` as it goes.
    ///
    /// Progress is counted across all of the files, so a bar fills once per
    /// download rather than once per file: a file already here counts as done
    /// the moment it is found, and one being fetched counts what it has so far.
    /// A file counts towards `files_done` once it is written out — or at once,
    /// if it was at its destination already.
    ///
    /// Every file taken from the store is kept as cache, tagged before it is
    /// fetched so its bytes are kept from the moment they land.
    async fn fetch_all(
        &self,
        item_id: ItemId,
        targets: Vec<Target>,
        providers: &[MemberId],
        task: &mut tasks::Download,
    ) -> Result<Vec<Downloaded>, Error> {
        let mut files = Vec::with_capacity(targets.len());
        let mut refresh = OneRefresh::of(self, providers);
        let mut done = 0;
        for Target {
            filename,
            record,
            path,
            in_place,
        } in targets
        {
            let hash = record.blob;
            if in_place {
                done += record.size;
                task.file_written(done);
                files.push(Downloaded {
                    file: hash,
                    filename,
                    path,
                    from: Source::Destination,
                });
                continue;
            }
            self.blobs
                .keep(KeepReason::Cache, item_id, hash)
                .await
                .map_err(net_error)?;
            // Asked before the network is: this node may be the one that
            // added the item, or may have downloaded it before, and in a
            // group of one there is nobody to ask at all.
            let already_here = self.blobs.has(hash).await.map_err(net_error)?;
            if !already_here
                && let Err(failure) = self.fetch(hash, record.size, providers, done, task).await
            {
                // A fetch that failed is the first evidence that this node's
                // idea of where everybody is might be out of date, so it is
                // worth one question and one more attempt. The second error
                // is the one that surfaces: it is the more recent account of
                // the same thing, and the refresh happened in between.
                if !refresh.spend().await {
                    return Err(net_error(failure));
                }
                self.fetch(hash, record.size, providers, done, task)
                    .await
                    .map_err(net_error)?;
            }
            done += record.size;
            // Held until the file is written, so exports at once cannot each
            // take the same room.
            let _writing = match path.parent() {
                Some(dir) => {
                    // All of it is here by now; an absent one fails in `export`.
                    let size = self.blobs.size(hash).await.map_err(net_error)?;
                    let room = self.storage.reserve_at(dir, size.unwrap_or(record.size));
                    Some(room.await.map_err(storage_error)?)
                }
                None => None,
            };
            if let Err(error) = self.blobs.export(hash, &path).await {
                if matches!(error, NetError::DamagedCopy { .. }) {
                    self.repairs.damaged(hash).await;
                }
                return Err(net_error(error));
            }
            task.file_written(done);
            files.push(Downloaded {
                file: hash,
                filename,
                path,
                from: if already_here {
                    Source::Store
                } else {
                    Source::Network
                },
            });
        }
        Ok(files)
    }

    /// Fetches one file of `declared` bytes, reporting to `task` how far the
    /// whole download has got: `before` bytes from the files already done,
    /// plus this one's.
    async fn fetch(
        &self,
        hash: ContentHash,
        declared: u64,
        providers: &[MemberId],
        before: u64,
        task: &mut tasks::Download,
    ) -> Result<(), NetError> {
        self.blobs
            .fetch_with_progress(hash, declared, providers.to_vec(), |got| {
                task.progress(before + got)
            })
            .await
    }

    /// `library.task` — how a download started by `library.download` is
    /// getting on, or how it ended.
    ///
    /// A task this node never started, or finished long enough ago to have
    /// been pruned, is refused alike: either way there is nothing to report.
    fn task(&self, params: TaskParams) -> Result<Value, Error> {
        let state = self
            .tasks
            .get(params.task_id)
            .ok_or_else(|| Error::failed(format!("no such task: {}", params.task_id)))?;
        serde_json::to_value(state).map_err(|error| Error::failed(error.to_string()))
    }

    /// Asks a core node where the providers are.
    ///
    /// Called by [`OneRefresh`], which is what holds it to once per
    /// `library.download` and to only after a fetch has already failed.
    ///
    /// **The gap this closes, found by running §9's own acceptance.** A
    /// follower asks the core group for the directory exactly once, at
    /// startup, and latches on whatever came back. Two followers that start
    /// close together lose that race in one direction: the one already in the
    /// gossip swarm hears the other announce and learns it, while the one
    /// that arrives later hears nothing, because an announcement is an event
    /// and nothing repeats it for a newcomer. Nothing then asks again, so a
    /// member who holds the only copy of a file can stay unreachable for as
    /// long as both nodes run.
    ///
    /// **How often that really happens is not settled**, and the honest
    /// account is worth more here than a confident one. With a core node up,
    /// the startup ask usually covers it — a follower that arrives late gets
    /// the earlier one's address from the directory, and a peer that moves
    /// re-announces to everyone already in the swarm. Both were re-run by hand
    /// while this was moved onto the failure path, and both reached the holder
    /// on the first try. What is certain is the shape of the hole: one ask,
    /// at startup, with nothing that asks again, and a restarted core node
    /// answering it out of a directory that came back empty. This closes that
    /// without needing to know how wide it is, because on the path it now sits
    /// on it costs nothing until something has already gone wrong.
    ///
    /// **Why here rather than deeper down.** The phase plan carried this out
    /// of phase 2 saying what was missing was *a single point where "we had
    /// no address for this member" is observable* — a dial failure surfaces
    /// inside iroh, inside iroh-docs' downloader and at each protocol client,
    /// and none of them agree on what the phrase means. This method is such a
    /// point: it chose the provider list itself, it can ask the directory
    /// which of them it cannot place, and it is about to fail in front of
    /// somebody if it goes ahead regardless.
    ///
    /// **The trigger is a fetch that failed, not "we hold no address for this
    /// member".** The second was written first and never fired once: the
    /// common case is a peer that restarted on a new port, where the address
    /// lookup answers perfectly well — with somewhere nobody is listening any
    /// more. A node that cannot be placed at all and a node placed wrongly
    /// fail identically from here, and only the fetch knows the difference.
    /// It also means the happy path costs nothing: a download whose providers
    /// are all reachable never asks anybody anything.
    ///
    /// **Best effort, and deliberately quiet about its own failure.** A core
    /// node that is down or has nothing to say leaves the download exactly
    /// where it would have been, and the *fetch's* error is the better one to
    /// report — "could not fetch X from any of the offered providers" tells
    /// somebody who asked for a file more than "could not ask about an
    /// address" does.
    ///
    /// **What it cannot do**, said here because the acceptance run found it:
    /// the directory lives on core nodes, so a group whose core is entirely
    /// unreachable cannot learn anything new about where anybody is. A
    /// follower holding a stale address for a peer, with no core node to ask,
    /// stays stuck until one comes back. That is a bigger question than this
    /// method — see delta P2-25.
    async fn find_the_providers(&self, providers: &[MemberId]) -> bool {
        // Counted for the log rather than to decide anything, and it earns
        // that: it separates the two failures that look alike from here.
        // `unplaced=0` says every provider resolved and the fetch still
        // failed, so an address is stale or a holder is down; a non-zero
        // count says this node simply never learned where somebody is. They
        // want different things done about them, and the distinction cost a
        // day to establish the first time.
        let unplaced = providers
            .iter()
            .filter(|member| self.node.known_addresses().address_of(**member).is_none())
            .count();
        tracing::debug!(
            unplaced,
            of = providers.len(),
            "a fetch failed; asking a core node where the providers are"
        );

        let answered = self.node.refresh_addresses().await;
        if !answered {
            tracing::debug!("no core node said where the providers are");
        }
        answered
    }

    /// Hashes and stores one local file for `library.add`, and describes it
    /// for the item's file list.
    ///
    /// **`format` is the file's extension, lower-cased.** Sniffing the actual
    /// container would be more honest, but nothing here reads file contents
    /// beyond hashing them, and an operator naming a `.epub` file is not a
    /// case worth a parsing dependency over. `seq`, `disc` and `duration` are
    /// left `None` for the same reason `library.add` takes no per-file
    /// arguments for them yet — chaptered audiobooks are real, but nothing
    /// calls this with that shape today.
    async fn hash_file(
        &self,
        path: &std::path::Path,
    ) -> Result<(ImportedFile, String, FileRecord), Error> {
        let filename = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::invalid_params(format!("{}: not a file path", path.display())))?
            .to_owned();
        let format = path
            .extension()
            .and_then(|ext| ext.to_str())
            .map(str::to_lowercase)
            .ok_or_else(|| {
                Error::invalid_params(format!(
                    "{}: no file extension to record as its format",
                    path.display()
                ))
            })?;

        // Held while the file is copied into the store. A path that cannot be
        // read is left to `add_file`, which says why.
        let size = tokio::fs::metadata(path)
            .await
            .map_or(0, |metadata| metadata.len());
        let _importing = self
            .storage
            .reserve_for_file(size)
            .await
            .map_err(storage_error)?;
        let file = self
            .catalogue
            .add_file(path)
            .await
            .map_err(|error| match error {
                SyncError::LocalFile { .. } => Error::invalid_params(error.to_string()),
                other => Error::failed(other.to_string()),
            })?;

        let record = FileRecord {
            blob: file.hash,
            format,
            size: file.size,
            seq: None,
            disc: None,
            title: None,
            duration: None,
        };
        Ok((file, filename, record))
    }

    /// Commits an event, and reports what became of it.
    ///
    /// **`applied` is the field that matters**, and the reason this returns
    /// more than it used to: since 2.2-1 a committed proposal may be waiting
    /// for core approvals rather than in effect, and a caller told only
    /// "committed" would report success for something that has not happened
    /// yet. The entry's own log index answers it — a proposal still in
    /// `pending` under that index is waiting — which is exact where matching on
    /// the event's content would not be, since two proposals can say the same
    /// thing.
    ///
    /// `changed_at` stays for the caller about to propose again: it is the view
    /// their next proposal will be checked against.
    async fn propose(&self, event: MembershipEvent) -> Result<Value, Error> {
        let proposal = self.commit(event).await?;
        Ok(self.outcome(proposal))
    }

    /// Commits an event, answering with the log index it was applied at.
    async fn commit(&self, event: MembershipEvent) -> Result<u64, Error> {
        self.node
            .propose(event, &self.secret)
            .await
            .map_err(|error| Error::failed(error.to_string()))
    }

    /// Where the proposal at `proposal` now stands.
    ///
    /// One function for both the caller who just made it and the caller who
    /// just approved it, because they are asking the same question — has this
    /// change happened yet, and if not what is it waiting for — and two
    /// implementations of it would be free to disagree.
    ///
    /// Reads this node's membership, which is only an answer because
    /// `MembershipNode::propose` returns once the entry is applied *here*.
    /// Before that, a node that was not the leader found nothing pending under
    /// the index and reported a waiting proposal as applied.
    fn outcome(&self, proposal: u64) -> Value {
        let membership = self.node.membership();
        let waiting = membership
            .pending()
            .find(|(index, _)| *index == proposal)
            .map(|(_, entry)| {
                json!({
                    "approvals": membership.approvals_counting(entry).count(),
                    "needed": membership.approvals_needed(entry.event()),
                })
            });

        json!({
            "changed_at": membership.changed_at(),
            "proposal": proposal,
            "applied": waiting.is_none(),
            "waiting": waiting,
        })
    }
}

/// `node.status`'s group protocol (5d-7): the group's, the newest this build
/// speaks, and the core members that do not speak the next one yet — what
/// `group.raise_protocol` waits for.
fn protocol(membership: &MembershipState) -> Value {
    let next = membership.protocol() + 1;
    json!({
        "group": membership.protocol(),
        "supported": PROTOCOL_MAX,
        "core_not_speaking_next": membership.core_not_speaking(next).collect::<Vec<_>>(),
    })
}

/// `node.status`'s view of the catalogue's swarm (C14): who this node is a
/// gossip neighbour of, and how its last sync round with each peer went.
///
/// Times in microseconds since the epoch, like `last_modified`. A clock that
/// reads before 1970 gives 0 rather than an error: it is a display, and the
/// rest of the status is worth more than refusing over it.
fn sync_block(sync: &SyncState) -> Value {
    let last_sync: Vec<Value> = sync
        .last_sync
        .iter()
        .map(|(member, last)| {
            let finished = micros_since_epoch(last.finished);
            json!({ "member": member, "finished": finished, "ok": last.ok })
        })
        .collect();
    json!({ "neighbours": sync.neighbours, "last_sync": last_sync })
}

/// How far the checks of kept copies have got: when the pass under way began
/// and when the last whole one ended, each null until there is one.
fn checks_block(status: CheckStatus) -> Value {
    json!({
        "pass_started_at": status.pass_started.map(micros_since_epoch),
        "last_pass_finished_at": status.last_pass_finished.map(micros_since_epoch),
    })
}

/// `time` in microseconds since the epoch, as every time in this API is. A
/// clock before 1970 gives 0 rather than an error.
fn micros_since_epoch(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |since| {
        u64::try_from(since.as_micros()).unwrap_or(u64::MAX)
    })
}

/// One bookmark as `library.item` and `community.bookmarks` give it.
fn bookmark_json(stored: &StoredBookmark) -> Value {
    json!({
        "member": stored.member,
        "bookmark_id": stored.id,
        "position": stored.bookmark.position(),
        "note": stored.bookmark.note(),
        "created_at": stored.bookmark.created_at(),
        "last_modified": stored.last_modified,
    })
}

/// One wish as `community.wish_list` gives it, each fulfilling item with its
/// title from `titles`.
fn wish_json(
    id: WishId,
    wish: &ResolvedWish,
    comments: &BTreeMap<MemberId, Comment>,
    titles: &BTreeMap<ItemId, Option<String>>,
) -> Value {
    let wished = &wish.wished;
    json!({
        "wish_id": id,
        "creator": wish.creator,
        "kind": wished.kind,
        "title": wished.title,
        "authors": wished.authors,
        "description": wished.description,
        "created_at": wished.created_at,
        "status": if wish.is_fulfilled() { "fulfilled" } else { "open" },
        "fulfilled_by": wish
            .fulfilled_by
            .iter()
            .map(|(member, item_id)| {
                let title = titles.get(item_id).cloned().flatten();
                json!({ "member": member, "item_id": item_id, "title": title })
            })
            .collect::<Vec<_>>(),
        "comments": comments
            .iter()
            .map(|(member, comment)| json!({ "member": member, "comment": comment }))
            .collect::<Vec<_>>(),
    })
}

/// A search or list hit: the summary, `held` and `providers`.
fn hit(stored: &StoredItem, seen: &Seen<'_>) -> Value {
    let mut hit = summary(stored);
    hit["held"] = json!(seen.held(&stored.item.id));
    hit["providers"] = json!(seen.providers(&stored.item.id));
    hit
}

/// The fields shown for a search hit — a summary, not `library.item`'s full
/// record. Also that record's starting point, patched with the fields a
/// summary leaves out, so the two answers cannot say different things about
/// the fields they share.
fn summary(stored: &StoredItem) -> Value {
    let item = &stored.item;
    json!({
        "item_id": item.id,
        "kind": item.kind,
        "title": item.title,
        "authors": item.authors,
        "genres": item.genres,
        "series": item.series,
        "year": item.year,
    })
}

/// `library.item`'s `ratings`: the average of current members' ratings, how
/// many there are, and this node's member's own.
fn ratings_summary(ratings: &BTreeMap<MemberId, Rating>, me: MemberId) -> Value {
    let (total, count) = ratings
        .values()
        .fold((0_u32, 0_u32), |(total, count), rating| {
            (total + u32::from(rating.get()), count + 1)
        });
    let average = (count > 0).then(|| f64::from(total) / f64::from(count));
    json!({ "average": average, "count": count, "mine": ratings.get(&me) })
}

/// A pledge against what it is required to be (D8).
#[derive(Debug, Clone, Copy)]
struct Requirement {
    pledge_bytes: u64,
    required_pledge_bytes: u64,
}

impl Requirement {
    fn standing(self) -> PledgeStanding {
        PledgeStanding::of(self.pledge_bytes, self.required_pledge_bytes)
    }

    /// Why `what` is refused.
    fn far_under(self, what: &str) -> String {
        format!(
            "{what} would require a pledge of {} bytes, more than twice the pledge of {} bytes; \
             a pledge of {} bytes would be enough",
            self.required_pledge_bytes, self.pledge_bytes, self.required_pledge_bytes
        )
    }

    /// The warning for an answer: the pledge, what it should be and where
    /// adds start being refused, or null when it is enough.
    fn under_pledged(self) -> Value {
        match self.standing() {
            PledgeStanding::Enough => Value::Null,
            PledgeStanding::Under | PledgeStanding::FarUnder => json!({
                "pledge_bytes": self.pledge_bytes,
                "required_pledge_bytes": self.required_pledge_bytes,
                "refused_above_bytes": PledgeStanding::refused_above(self.pledge_bytes),
            }),
        }
    }
}

/// A malformed query is the caller's mistake; anything else out of
/// `distlib-store` is this method failing for its own reasons.
fn query_error(error: StoreError) -> Error {
    match error {
        StoreError::Query { .. } => Error::invalid_params(error.to_string()),
        other => Error::failed(other.to_string()),
    }
}

/// The files `library.add` was given: paths on this node, or uploads, not
/// both.
fn files_or_uploads<'a>(
    files: &'a [PathBuf],
    uploaded: &'a [PathBuf],
) -> Result<&'a [PathBuf], Error> {
    match (files.is_empty(), uploaded.is_empty()) {
        (false, true) => Ok(files),
        (true, false) => Ok(uploaded),
        (true, true) => Err(Error::invalid_params("library.add needs at least one file")),
        (false, false) => Err(Error::invalid_params(
            "library.add takes files or uploads, not both",
        )),
    }
}

/// Status's `read_model`: whether its projection stopped, and how many
/// items did not project (6g-3).
fn read_model_block(status: ReadModelStatus) -> Value {
    json!({
        "stopped": status.stopped,
        "items_not_projected": status.items_not_projected,
    })
}

/// The files of `item_id` a download asks for, by name: the one `file`
/// names, or all.
fn files_to_download(
    item_id: ItemId,
    mut files: BTreeMap<String, FileRecord>,
    file: Option<&str>,
) -> Result<Vec<(String, FileRecord)>, Error> {
    let wanted: Vec<(String, FileRecord)> = match file {
        Some(filename) => {
            let record = files.remove(filename).ok_or_else(|| {
                Error::invalid_params(format!("{item_id} has no file {filename:?}"))
            })?;
            vec![(filename.to_owned(), record)]
        }
        None => files.into_iter().collect(),
    };
    if wanted.is_empty() {
        return Err(Error::failed(format!(
            "{item_id}: this item has no files yet"
        )));
    }
    Ok(wanted)
}

/// Where in `dest` each file goes, checked before anything is fetched.
///
/// Nothing is overwritten. A file already at its target is refused unless it
/// is this file byte for byte, which is what a failed earlier download leaves.
/// Two files on one path are refused too: `library.add` refuses them, but
/// another member's build may have written them, and `file` picks one. A
/// filename comes from the shared document, so only its last component is
/// used.
async fn targets_in(dest: &Path, wanted: Vec<(String, FileRecord)>) -> Result<Vec<Target>, Error> {
    let mut taken: BTreeMap<PathBuf, String> = BTreeMap::new();
    let mut targets: Vec<Target> = Vec::with_capacity(wanted.len());
    for (filename, record) in wanted {
        let name = Path::new(&filename).file_name().ok_or_else(|| {
            Error::failed(format!("{filename:?} is not a filename this can write"))
        })?;
        let target = dest.join(name);
        if let Some(other) = taken.get(&target) {
            return Err(Error::failed(format!(
                "{filename:?} and {other:?} are both written as {}; download them one at a time \
                 with `file`",
                target.display()
            )));
        }
        let in_place = target.exists();
        if in_place && !already_there(&target, record.blob, record.size).await? {
            return Err(Error::failed(format!(
                "{} already exists and is not this file; move or delete it to download \
                 this file again",
                target.display()
            )));
        }
        taken.insert(target.clone(), filename.clone());
        targets.push(Target {
            filename,
            record,
            path: target,
            in_place,
        });
    }
    Ok(targets)
}

/// One file `library.download` is to write, worked out and checked before the
/// task starts.
struct Target {
    filename: String,
    record: FileRecord,
    path: PathBuf,
    /// Already at `path`, byte for byte: nothing to fetch or write.
    in_place: bool,
}

/// Whether `path` holds exactly the `size` bytes `hash` names.
///
/// A content hash is iroh-blobs' hash, and that is the plain BLAKE3 hash of
/// the bytes — its tree only shapes the verified-streaming outboard, not the
/// root — so the file is hashed as it stands.
/// `downloading_again_takes_only_what_is_missing` is what would notice if
/// that stopped being true. On a blocking thread: it reads the whole
/// file, and a multi-gigabyte one takes seconds.
async fn already_there(path: &Path, hash: ContentHash, size: u64) -> Result<bool, Error> {
    let owned = path.to_owned();
    let same = tokio::task::spawn_blocking(move || -> std::io::Result<bool> {
        let metadata = std::fs::metadata(&owned)?;
        if !metadata.is_file() || metadata.len() != size {
            return Ok(false);
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update_reader(std::fs::File::open(&owned)?)?;
        Ok(hasher.finalize().as_bytes() == hash.as_bytes())
    })
    .await
    .map_err(|error| Error::failed(error.to_string()))?;
    same.map_err(|error| Error::failed(format!("{}: {error}", path.display())))
}

/// The single directory refresh a `library.download` is allowed, and whether
/// it has been used.
///
/// Exists so that "once per call" is a property of a thing with a name rather
/// than a flag passed around and checked. A download offers every member as a
/// provider, so a fetch that fails is the first evidence that this node's idea
/// of where anybody is may be out of date — worth one question to a core node,
/// and worth it for whichever file fails first rather than only for the first
/// file, which is why the state outlives any one fetch.
struct OneRefresh<'a> {
    api: &'a Api,
    providers: &'a [MemberId],
    spent: bool,
}

impl<'a> OneRefresh<'a> {
    fn of(api: &'a Api, providers: &'a [MemberId]) -> Self {
        Self {
            api,
            providers,
            spent: false,
        }
    }

    /// Spends the refresh, and answers whether the fetch that just failed is
    /// worth trying again.
    ///
    /// `false` once it has been spent, whatever the answer was that time: the
    /// directory is then as fresh as this node can make it, so a fetch failing
    /// afterwards is failing for a reason no amount of asking will move. That
    /// is also what keeps this from becoming the thing the phase plan warned
    /// against — a node answering every transient failure with an RPC.
    async fn spend(&mut self) -> bool {
        !std::mem::replace(&mut self.spent, true)
            && self.api.find_the_providers(self.providers).await
    }
}

/// Every `SyncError` a catalogue read or write can fail with is this method
/// failing for its own reasons — none of them are the caller's mistake the
/// way an invalid file path is, which [`Api::hash_file`] reports separately.
///
/// The causes follow the message, as `anyhow` prints them: "the catalogue
/// could not be deleted from" alone does not say why.
fn sync_error(error: SyncError) -> Error {
    let causes = iter::successors(error.source(), |&cause| cause.source());
    let message = iter::once(error.to_string())
        .chain(causes.map(ToString::to_string))
        .collect::<Vec<_>>()
        .join(": ");
    Error::failed(message)
}

/// Every `NetError` `library.download` can meet is this method failing for
/// its own reasons rather than the caller's mistake: the two the caller could
/// have made — an item that is not here, a destination that is not a
/// directory — are both refused before [`Blobs`] is touched at all.
fn net_error(error: NetError) -> Error {
    Error::failed(error.to_string())
}

fn storage_error(error: StorageError) -> Error {
    Error::failed(error.to_string())
}

/// Asking a node to probe itself is the caller's mistake; the rest is this
/// node's group or pledge, or the probe itself failing to run.
fn probe_error(error: ProbeError) -> Error {
    match error {
        ProbeError::Itself => Error::invalid_params(error.to_string()),
        other => Error::failed(other.to_string()),
    }
}

/// A one-line description of a proposal, for an operator deciding about it.
///
/// Rendered here rather than at the CLI because the API is the surface a
/// caller writes against, and a caller that had to match on the event shape to
/// print it would be reimplementing this.
///
/// Takes the membership because one event cannot be read without it.
/// [`MembershipEvent::CoreGroupChanged`] carries the whole desired core group
/// rather than a delta (P1-23), so printing its contents tells an approver who
/// would be left and not who would go — and a demotion is the only core-group
/// change that ever waits for approval, which makes that the one case this has
/// to get right. Diffed against the core group *as it stands now*, which is
/// also what the fold will compare against if the next approval decides it.
fn describe(event: &MembershipEvent, membership: &MembershipState) -> String {
    match event {
        MembershipEvent::MemberAdded { member } => {
            format!("admit {} ({})", member.display_name, member.member_id)
        }
        MembershipEvent::MemberExpelled { member, reason } => {
            format!("expel {}: {reason}", named(member, membership))
        }
        MembershipEvent::CoreGroupChanged { core } => describe_core(core, membership),
        MembershipEvent::PledgeChanged {
            member,
            pledge_bytes,
        } => format!(
            "set the pledge of {} to {pledge_bytes} bytes",
            named(member, membership)
        ),
        MembershipEvent::ProtocolRaised { to } => format!(
            "raise the group protocol from {} to {to}",
            membership.protocol()
        ),
        // Never pending, as a pledge is not: the member's own, approved by
        // nobody.
        MembershipEvent::ProtocolSupported { member, max } => format!(
            "say that {} speaks protocols up to {max}",
            named(member, membership)
        ),
        // Neither is ever a pending proposal — both are dispatched by the fold
        // rather than held — so this is unreachable rather than a real case.
        MembershipEvent::GroupFounded { group_id, .. } => format!("found group {group_id}"),
        MembershipEvent::Approved { proposal } => format!("approve {proposal}"),
        MembershipEvent::Withdrawn { proposal } => format!("withdraw {proposal}"),
    }
}

/// `member` as people know it, `name (id)`, or the id alone without a name.
fn named(member: &MemberId, membership: &MembershipState) -> String {
    match membership.member(member) {
        Some(record) if !record.display_name.is_empty() => {
            format!("{} ({member})", record.display_name)
        }
        _ => member.to_string(),
    }
}

/// What a proposed core group would change, said as changes.
///
/// Three kinds, and all three are listed rather than only the first, because a
/// map can say more than one thing at once and an approver agreeing to "drop
/// bob" should not find they also agreed to move carol. A move carries the
/// address it would move them to for the same reason: it is the whole content
/// of that change, and a line saying only "move carol" asks somebody to agree
/// to something it has not told them.
///
/// Falls back to naming the whole group when it would change nothing — which is
/// not reachable through `group.propose_core`, since that refuses a no-op, but
/// is reachable by anybody proposing the event directly, and "" is not an
/// answer.
fn describe_core(proposed: &[(MemberId, NodeAddr)], membership: &MembershipState) -> String {
    let now = membership.core();
    let wanted: BTreeMap<MemberId, &NodeAddr> = proposed
        .iter()
        .map(|(member, addr)| (*member, addr))
        .collect();

    let mut changes: Vec<String> = Vec::new();
    changes.extend(
        now.keys()
            .filter(|member| !wanted.contains_key(member))
            .map(|member| format!("drop {} from the core group", named(member, membership))),
    );
    changes.extend(
        wanted
            .iter()
            .filter_map(|(member, addr)| match now.get(member) {
                None => Some(format!(
                    "add {} to the core group",
                    named(member, membership)
                )),
                Some(was) if was != *addr => Some(format!(
                    "move {} to {}",
                    named(member, membership),
                    addr.direct
                        .iter()
                        .map(ToString::to_string)
                        .chain(addr.relay.clone())
                        .collect::<Vec<_>>()
                        .join(", ")
                )),
                Some(_) => None,
            }),
    );

    if changes.is_empty() {
        return format!("leave the core group at its {} members", now.len());
    }
    changes.join(", ")
}

/// `deny_unknown_fields` throughout: a caller passing a parameter a method does
/// not have has misunderstood something, and silence would let them believe it
/// took effect. `group.pledge_set` is the sharp case — it takes no `member`,
/// because a pledge belongs to whoever sets it, and quietly ignoring one would
/// look exactly like setting somebody else's.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProposeAdd {
    member: MemberId,
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Check {
    member: MemberId,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ProposeExpel {
    member: MemberId,
    /// Needed, unless `with_evidence` makes one.
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    with_evidence: bool,
}

/// What `group.propose_core` is asked to do: one member, and which of the two
/// things should become of them.
///
/// **Tagged, rather than inferred from whether an address was given.** The
/// shape this replaced was a single `addr: Option<NodeAddr>` where `null` meant
/// "drop them" — one field answering two unrelated questions, *where are they*
/// and *should they vote*, so the difference between moving a node and demoting
/// it was a value rather than a word. It also needed a custom deserialiser to
/// stop serde reading a **missing** `addr` as `None`, which is to say: a
/// forgotten field would have demoted a voter, and the only thing standing in
/// the way was a helper somebody had to remember to keep. A tag makes that
/// unrepresentable instead of guarded against, and it reads the same way the
/// two CLI verbs do.
#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "change", rename_all = "snake_case", deny_unknown_fields)]
enum ProposeCore {
    /// Where to reach `member` once they vote — moving them if they are
    /// already a core node, adding them if they are not.
    Set { member: MemberId, addr: NodeAddr },

    /// Stop counting `member` as a voter. They stay a member.
    Remove { member: MemberId },
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PledgeSet {
    bytes: u64,
}

/// What `group.approve` and `group.withdraw` name: the log index a proposal was
/// made at, which is what `group.pending` reports and what the log itself
/// speaks in.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Proposal {
    proposal: u64,
}

/// `library.search`'s params.
///
/// **Flat, where §7.1's own sketch nests `page`** — `{query,
/// filters{type,genre,lang,author,series}, page}`. The plan calls the whole
/// `library.*` group "a sketch" and leaves the request and response shapes to
/// be filled in, so `limit` follows this file's existing style
/// (`Proposal`, `PledgeSet`) rather than adding a nested object this crate has
/// no other one of.
///
/// **`filters` is not implemented** (P2-21). `authors`, `genres` and `series`
/// are already free-text fields a query can point at directly —
/// `authors:herbert` is valid tantivy syntax today — so a `filters` object
/// would either duplicate that or paper over `kind` and `lang`, which tantivy
/// never indexes at all: they live in SQLite only, and filtering by them needs
/// a real design, not a parameter nobody reads. **`offset` is** — 3a-6's
/// browse page is the caller phase 2 was waiting for.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Search {
    query: String,
    #[serde(default)]
    offset: usize,
    #[serde(default = "default_page_limit")]
    limit: usize,
}

/// `library.list`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct List {
    #[serde(default)]
    offset: usize,
    #[serde(default = "default_page_limit")]
    limit: usize,
}

/// A page without an explicit `limit`. Small enough to read in one screen,
/// generous enough that "did my one test item show up" never needs one.
fn default_page_limit() -> usize {
    20
}

/// `library.item`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ItemParams {
    item_id: ItemId,
}

/// `library.add`'s params.
///
/// `files` are local paths on the machine this node's API runs on — the
/// listener is loopback and token-gated (§7.1, P1-25), so "local to the
/// caller" and "local to this node" are the same machine.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Add {
    kind: ItemKind,
    /// Paths on the node's machine — the CLI's door.
    #[serde(default)]
    files: Vec<PathBuf>,
    /// What `POST /upload` answered with — the browser's. Exactly one of the
    /// two is given.
    #[serde(default)]
    uploads: Vec<UploadId>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    authors: Vec<String>,
    #[serde(default)]
    genres: Vec<String>,
    #[serde(default)]
    series: Option<Series>,
    #[serde(default)]
    year: Option<i32>,
    #[serde(default)]
    lang: Option<String>,
    #[serde(default)]
    description: Option<String>,
}

/// `library.edit_metadata`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EditMetadata {
    item_id: ItemId,
    fields: ItemFields,
}

/// `community.rate`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Rate {
    item_id: ItemId,
    /// Required: `null` clears. Serde would otherwise read a missing field
    /// as `null`, and a call that left it out would clear the rating.
    #[serde(deserialize_with = "Option::deserialize")]
    rating: Option<Rating>,
}

/// `community.review`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ReviewParams {
    item_id: ItemId,
    /// Required: `null` clears, as [`Rate::rating`].
    #[serde(deserialize_with = "Option::deserialize")]
    review: Option<Review>,
}

/// `community.bookmark`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BookmarkParams {
    item_id: ItemId,
    /// One of this member's bookmarks to edit; a new one when left out.
    #[serde(default)]
    bookmark_id: Option<BookmarkId>,
    position: String,
    #[serde(default)]
    note: String,
}

/// `community.bookmark_delete`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BookmarkDelete {
    item_id: ItemId,
    bookmark_id: BookmarkId,
}

/// `community.bookmarks`' params: each one given narrows the list.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Bookmarks {
    #[serde(default)]
    q: Option<String>,
    #[serde(default)]
    member: Option<MemberId>,
    #[serde(default)]
    item_id: Option<ItemId>,
}

/// `community.wish_create`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WishCreate {
    #[serde(default)]
    kind: Option<ItemKind>,
    title: String,
    #[serde(default)]
    authors: Vec<String>,
    #[serde(default)]
    description: Option<String>,
}

/// `community.wish_list`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WishList {
    #[serde(default)]
    status: Option<WishListStatus>,
}

/// Which wishes `community.wish_list` keeps.
#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum WishListStatus {
    Open,
    Fulfilled,
}

/// `community.wish_comment`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WishCommentParams {
    wish_id: WishId,
    /// Required: `null` clears, as [`Rate::rating`].
    #[serde(deserialize_with = "Option::deserialize")]
    comment: Option<Comment>,
}

/// `community.wish_fulfill`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WishFulfill {
    wish_id: WishId,
    item_id: ItemId,
}

/// `library.download`'s params.
///
/// `dest` is a directory on the machine this node's API runs on, for the same
/// reason `library.add`'s `files` are local to it: the listener is loopback
/// and token-gated (§7.1, P1-25), so the caller's machine and the node's are
/// the same one. It must already exist — a download is not a reason to
/// create a directory tree somebody may have typed wrong.
///
/// `file` picks one of the item's files by content hash; left out, every file
/// the item has is downloaded. See [`Api::download`] for why a hash rather
/// than §7.1's `file_index`.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Download {
    item_id: ItemId,
    /// The node's own `downloads` when left out.
    #[serde(default)]
    dest: Option<PathBuf>,
    /// One file, by name; every file when left out.
    #[serde(default)]
    file: Option<String>,
}

/// `library.task`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct TaskParams {
    task_id: TaskId,
}

/// Reads the params a method expects, or says what was wrong with them.
fn parse<T: for<'de> Deserialize<'de>>(params: Option<Value>) -> Result<T, Error> {
    serde_json::from_value(params.unwrap_or(Value::Null))
        .map_err(|error| Error::invalid_params(error.to_string()))
}

#[cfg(test)]
mod tests {
    use std::{net::SocketAddr, time::Duration};

    use distlib_consensus::{SignedEvent, Timestamp};
    use distlib_core::GroupSettings;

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

    #[test]
    fn the_checks_block_has_its_golden_encoding() {
        let at = |micros| UNIX_EPOCH + Duration::from_micros(micros);
        let status = CheckStatus {
            pass_started: Some(at(1_700_000_000_000_000)),
            last_pass_finished: None,
        };
        assert_eq!(
            checks_block(status).to_string(),
            r#"{"last_pass_finished_at":null,"pass_started_at":1700000000000000}"#
        );
        let status = CheckStatus {
            last_pass_finished: Some(at(1_600_000_000_000_000)),
            ..status
        };
        assert_eq!(
            checks_block(status).to_string(),
            r#"{"last_pass_finished_at":1600000000000000,"pass_started_at":1700000000000000}"#
        );
    }

    /// A group founded by `founders`: each a key, a display name and an
    /// address.
    fn founded_by(founders: &[(&SecretKey, &str, NodeAddr)]) -> MembershipState {
        let profiles = founders
            .iter()
            .map(|(key, name, addr)| {
                let profile = MemberProfile {
                    member_id: MemberId::from(key.public()),
                    display_name: (*name).to_owned(),
                };
                (profile, addr.clone())
            })
            .collect();
        let at = Timestamp::from_millis(1);
        let event = MembershipEvent::found(profiles, GroupSettings::default(), at)
            .expect("distinct founders");
        let signed = SignedEvent::sign(founders[0].0, event, at, 0).expect("a founder signs");
        let mut membership = MembershipState::new();
        membership.apply(1, &signed).expect("a founding applies");
        membership
    }

    fn on_port(port: u16) -> NodeAddr {
        NodeAddr::default().with_direct(SocketAddr::from(([127, 0, 0, 1], port)))
    }

    #[test]
    fn a_core_change_names_who_it_drops_and_moves_and_leaves_out_who_stays() {
        let [alice, bob, carol] = [1, 2, 3].map(|seed| SecretKey::from_bytes(&[seed; 32]));
        let [alice_id, bob_id, carol_id] =
            [&alice, &bob, &carol].map(|key| MemberId::from(key.public()));
        let membership = founded_by(&[
            (&alice, "alice", on_port(1)),
            (&bob, "", on_port(2)),
            (&carol, "carol", on_port(3)),
        ]);

        let proposed = [(alice_id, on_port(1)), (bob_id, on_port(4))];

        assert_eq!(
            describe_core(&proposed, &membership),
            format!("drop carol ({carol_id}) from the core group, move {bob_id} to 127.0.0.1:4")
        );
    }

    #[test]
    fn a_catalogue_failure_says_why() {
        // What iroh-docs answers when a delete's timestamp is not the latest.
        let refused = SyncError::Docs {
            doing: "deleted from",
            source: "A newer entry exists for either this entry's key or a prefix of the key."
                .into(),
        };

        assert_eq!(
            sync_error(refused).message,
            "the catalogue could not be deleted from: \
             A newer entry exists for either this entry's key or a prefix of the key."
        );
    }
}
