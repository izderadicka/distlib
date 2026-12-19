//! The Raft state machine: committed events folded into the membership.
//!
//! Thin by design. All the rules live in [`MembershipState`], which is a pure
//! function of the log; this file is about persisting the result and satisfying
//! openraft's contract around snapshots.
//!
//! It takes the "persistent state machine" option openraft offers: `apply`
//! writes the new state to disk before returning, so a snapshot is a
//! convenience for catching peers up rather than the thing recovery depends on.
//! For a membership table that is small (§4.5 calls snapshots trivial), paying
//! one commit per apply is cheaper to reason about than replaying a log from
//! the last snapshot on every restart.

// Signatures here are shaped by openraft's traits, and `StorageError` is its
// 280-byte type, which cannot be boxed without breaking the impls.
#![allow(clippy::result_large_err)]

use std::{
    collections::{BTreeMap, BTreeSet},
    io::Cursor,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

use distlib_core::{MemberId, NodeAddr};
use openraft::{
    EntryPayload, ErrorSubject, ErrorVerb, LogId, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership, storage::RaftStateMachine,
};
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::{
    error::ConsensusError,
    raft::{
        db::{
            KeyValueTable, NodeId, StorageResult, encode, ensure_tables, read_key, reading,
            write_key, write_txn, writing,
        },
        types::TypeConfig,
    },
    signed::SignedEvent,
    state::{MembershipState, PROTOCOL_MAX},
};

/// State machine storage, keyed by the constants below.
const SM: KeyValueTable = TableDefinition::new("raft_state_machine");

const APPLIED: &str = "applied";
const SNAPSHOT: &str = "snapshot";
const PROMOTION: &str = "promotion";
const PROMOTION_PREDECESSORS: &str = "promotion_predecessors";

/// For each desired voter, the signed core immediately before its admission
/// to that core. Local follower metadata, deliberately outside wire snapshots.
type PromotionPredecessors = BTreeMap<MemberId, BTreeSet<MemberId>>;

/// Local replay authority, kept outside snapshots and restored after a crash.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Promotion {
    pub at: u64,
    pub voters: BTreeSet<MemberId>,
}

type Entry = openraft::impls::Entry<TypeConfig>;

/// Everything one node has applied.
///
/// Serialised as a unit, so the membership, the projection and the log id they
/// correspond to can never be written out of step with each other.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Applied {
    last_applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, NodeAddr>,
    state: MembershipState,
    /// How far a *follower* has read the log it fetches.
    ///
    /// In here rather than under a key of its own for the reason the struct
    /// exists: it is written in the same transaction as the state it
    /// corresponds to, so a crash cannot leave a cursor claiming entries the
    /// projection never folded.
    ///
    /// Zero on a core node, which follows nothing — it has openraft for that,
    /// and `last_applied` above is its equivalent.
    followed_upto: u64,
}

/// A snapshot as stored: its metadata and the bytes openraft streams.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMeta<NodeId, NodeAddr>,
    data: Vec<u8>,
}

/// Everything a state machine handle shares with its clones.
///
/// openraft clones the store freely, so one `Arc` around the lot means a clone
/// is a single refcount bump and adding shared state later does not add another
/// pointer to keep in step.
#[derive(Debug)]
struct Inner {
    /// Nested rather than flattened, because the database outlives this store:
    /// it is handed in already shared with [`crate::LogStore`], and cloned out
    /// again for each [`SnapshotBuilder`]. The other two fields belong to the
    /// state machine alone.
    db: Arc<Database>,
    applied: Mutex<Applied>,
    /// Distinguishes snapshots built at the same log id.
    snapshot_seq: AtomicU64,
    /// Moves at every reset of the projection, under the `applied` lock. A
    /// snapshot builder notes it with its copy of the state, and does not
    /// write a snapshot once it has moved (#154 finding 5): openraft runs
    /// builders on tasks of their own, which a reset does not wait for.
    /// Relaxed is enough: the `applied` lock and redb's write lock order it.
    generation: AtomicU64,
    /// Announces the membership after every change.
    ///
    /// The point of the crate: a committed event has to reach the connection
    /// allowlist, and a watch channel is how that happens without the state
    /// machine knowing anything about the network. Kept here rather than
    /// published by the caller, so nothing can apply an entry and forget to say
    /// so.
    membership: watch::Sender<MembershipState>,
    /// Published only after the corresponding state-machine transaction commits.
    raft_membership: watch::Sender<StoredMembership<NodeId, NodeAddr>>,
    promotion: Mutex<Option<Promotion>>,
}

/// The membership state machine, persisted in redb.
#[derive(Debug, Clone)]
pub struct StateMachineStore {
    inner: Arc<Inner>,
}

impl StateMachineStore {
    /// Opens (or creates) the state machine in `db`, restoring what was applied.
    pub fn from_database(db: Arc<Database>) -> StorageResult<Self> {
        ensure_tables(&db, ErrorSubject::StateMachine, |txn| {
            let fail = writing(ErrorSubject::StateMachine);
            txn.open_table(SM).map_err(|source| fail(&source))?;
            Ok(())
        })?;

        let store = Self {
            inner: Arc::new(Inner {
                db,
                applied: Mutex::new(Applied::default()),
                snapshot_seq: AtomicU64::new(0),
                generation: AtomicU64::new(0),
                membership: watch::channel(MembershipState::new()).0,
                raft_membership: watch::channel(StoredMembership::default()).0,
                promotion: Mutex::new(None),
            }),
        };
        if let Some(applied) =
            read_key::<Applied>(&store.inner.db, SM, APPLIED, ErrorSubject::StateMachine)?
        {
            store.inner.membership.send_replace(applied.state.clone());
            store
                .inner
                .raft_membership
                .send_replace(applied.membership.clone());
            *store.lock()? = applied;
        }
        *store
            .inner
            .promotion
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = read_key::<Option<Promotion>>(
            &store.inner.db,
            SM,
            PROMOTION,
            ErrorSubject::StateMachine,
        )?
        .flatten();
        Ok(store)
    }

    /// Opens (or creates) the state machine at `path`, in its own database.
    pub fn open(path: impl AsRef<std::path::Path>) -> StorageResult<Self> {
        let fail = writing(ErrorSubject::StateMachine);
        let db = Database::create(path).map_err(|source| fail(&source))?;
        Self::from_database(Arc::new(db))
    }

    /// The snapshot currently stored, if any.
    fn stored_snapshot(&self) -> StorageResult<Option<StoredSnapshot>> {
        read_key(&self.inner.db, SM, SNAPSHOT, ErrorSubject::Snapshot(None))
    }

    /// The membership derived from everything applied so far.
    ///
    /// The point of the whole crate: this is what feeds the connection
    /// allowlist, rather than anything in a config file.
    pub fn membership(&self) -> MembershipState {
        self.peek().state.clone()
    }

    /// The durable, applied Raft configuration, including changes that do not
    /// alter application membership. Effective (uncommitted) configurations
    /// must never authorize retirement.
    pub(crate) fn raft_membership(&self) -> watch::Receiver<StoredMembership<NodeId, NodeAddr>> {
        self.inner.raft_membership.subscribe()
    }

    fn announce_raft(&self, membership: StoredMembership<NodeId, NodeAddr>) {
        self.inner.raft_membership.send_if_modified(|current| {
            if *current == membership {
                return false;
            }
            *current = membership;
            true
        });
    }

    /// The last log index this node has applied.
    ///
    /// What a follower may be served up to: entries beyond it are in the log
    /// but not yet part of anybody's membership, and serving them would hand
    /// out a decision the group has not finished making.
    pub fn last_applied_index(&self) -> u64 {
        self.peek().last_applied.map_or(0, |log_id| log_id.index)
    }

    /// How far this node has got through the log, whichever way it gets it.
    ///
    /// A core node advances `last_applied` through Raft and never follows; a
    /// follower advances `followed_upto` by fetching and never applies. Taking
    /// the larger needs no knowledge of which this node is, and is monotonic
    /// either way — including across a promotion, when a node stops doing one
    /// and starts doing the other.
    ///
    /// Used as the freshness of an address announcement, where what matters is
    /// exactly that: a number that only ever goes up for a given node, and that
    /// survives a restart because it is derived from a log this node has
    /// already written down. See [`distlib_core::SignedAddress::applied`].
    pub fn position(&self) -> u64 {
        let state = self.peek();
        state
            .last_applied
            .map_or(0, |log_id| log_id.index)
            .max(state.followed_upto)
    }

    /// How far this node has followed a log it does not vote on.
    pub fn followed_upto(&self) -> u64 {
        self.peek().followed_upto
    }

    /// Folds fetched events in, and records how far they reached.
    ///
    /// The follower's counterpart to openraft's `apply`, and deliberately the
    /// same fold: [`MembershipState::apply`] decides what a core node accepts,
    /// so a follower running anything else could reach a membership no core
    /// node agrees with.
    ///
    /// `up_to` is the serving node's applied index rather than the last event's
    /// index, because most entries carry no membership event: a cursor taken
    /// from the last event would re-request everything in between, forever.
    ///
    /// Refused events are skipped rather than fatal, for the reason they are on
    /// a core node — every node reaches the same verdict, so skipping keeps
    /// them in agreement.
    ///
    /// **Stops at a raise beyond [`PROTOCOL_MAX`]** (5d-8): what follows it may
    /// be under rules this build does not know, so it is left unapplied, after
    /// a restart too, and `followed_upto` stays at the raise, where a newer
    /// build resumes.
    pub async fn apply_followed(
        &self,
        up_to: u64,
        events: &[(u64, SignedEvent)],
    ) -> StorageResult<Vec<Result<(), ConsensusError>>> {
        let mut verdicts = Vec::with_capacity(events.len());
        let mut predecessors = read_key::<PromotionPredecessors>(
            &self.inner.db,
            SM,
            PROMOTION_PREDECESSORS,
            ErrorSubject::StateMachine,
        )?
        .unwrap_or_default();

        // The lock covers in-memory mutation and encoding only; the commit
        // happens after it is dropped, so no lock is held across an await.
        let (encoded, derived) = {
            let mut applied = self.lock()?;
            let mut followed_upto = up_to;
            let mut last_applied = applied.followed_upto;
            for (index, event) in events {
                if applied.state.protocol() > PROTOCOL_MAX {
                    followed_upto = last_applied;
                    break;
                }
                let before: BTreeSet<_> = applied.state.core().keys().copied().collect();
                let verdict = applied.state.apply(*index, event);
                if let Err(error) = &verdict {
                    tracing::error!(%index, %error, "a followed event was refused; skipping it");
                }
                // Observe the result of the signed fold, including approvals
                // that enact a pending core change. Address-only changes and
                // later events must not lose the leader that taught this seat.
                predecessors.retain(|member, _| applied.state.is_core(member));
                for member in applied.state.core().keys() {
                    if !before.contains(member) {
                        predecessors.insert(*member, before.clone());
                    }
                }
                verdicts.push(verdict);
                last_applied = *index;
            }
            applied.followed_upto = followed_upto;
            let encoded = encode(&*applied, ErrorSubject::StateMachine)?;
            (encoded, applied.state.clone())
        };

        let predecessors = encode(&predecessors, ErrorSubject::StateMachine)?;
        write_txn(&self.inner.db, ErrorSubject::StateMachine, move |txn| {
            let fail = writing(ErrorSubject::StateMachine);
            let mut table = txn.open_table(SM).map_err(|source| fail(&source))?;
            table
                .insert(APPLIED, encoded.as_slice())
                .map_err(|source| fail(&source))?;
            table
                .insert(PROMOTION_PREDECESSORS, predecessors.as_slice())
                .map_err(|source| fail(&source))?;
            Ok(())
        })
        .await?;

        // After the commit, for the reason openraft's `apply` does the same: an
        // observer told about a membership this node could still lose to a
        // crash would be enforcing one that never happened.
        self.announce(&derived);
        Ok(verdicts)
    }

    /// Resets the derived projection before a follower resumes Raft replay.
    ///
    /// A never-voting follower has no Raft membership of its own. Clearing its
    /// projection opens the bounded bootstrap window in `RaftProtocol`, whose
    /// trusted voters are captured before this call. It also prevents folding
    /// fetched events a second time over a projection already ahead of Raft.
    ///
    /// The Raft log, committed pointer and vote must survive. A demoted node
    /// can still be a retained learner at its leader when promotion starts;
    /// clearing entries it acknowledged would violate OpenRaft's monotonic
    /// replication progress and can panic the leader. With whole-log retention,
    /// `Raft::new` can rebuild the projection from the preserved committed log.
    /// The role's `seated_at` boundary prevents historical replay of a demotion
    /// from retiring this new seat before the promotion has been replayed.
    ///
    /// Clear the old snapshot and follower cursor with the projection. The
    /// endpoint keeps its last application allowlist during the blank window.
    pub async fn reset_for_promotion(&self) -> StorageResult<()> {
        self.reset_projection(None).await
    }

    pub(crate) async fn prepare_promotion(&self, me: MemberId) -> StorageResult<Promotion> {
        let mut predecessors = read_key::<PromotionPredecessors>(
            &self.inner.db,
            SM,
            PROMOTION_PREDECESSORS,
            ErrorSubject::StateMachine,
        )?
        .unwrap_or_default();
        let membership = self.membership();
        let voters = membership
            .core()
            .keys()
            .copied()
            .chain(predecessors.remove(&me).into_iter().flatten())
            .filter(|member| membership.is_member(member))
            .collect();
        let promotion = Promotion {
            at: membership.changed_at(),
            voters,
        };
        self.reset_projection(Some(promotion.clone())).await?;
        Ok(promotion)
    }

    /// Trust expires only when Raft itself reaches the promotion's boundary.
    /// Replaying an older founded projection must not close this window.
    pub(crate) fn promotion(&self) -> Option<Promotion> {
        self.inner
            .promotion
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .filter(|promotion| {
                self.inner
                    .raft_membership
                    .borrow()
                    .log_id()
                    .is_none_or(|id| id.index < promotion.at)
            })
    }

    async fn reset_projection(&self, promotion: Option<Promotion>) -> StorageResult<()> {
        let authority = encode(&promotion, ErrorSubject::StateMachine)?;
        let encoded = {
            let mut applied = self.lock()?;
            *applied = Applied::default();
            self.inner.generation.fetch_add(1, Ordering::Relaxed);
            encode(&*applied, ErrorSubject::StateMachine)?
        };

        // The projection and its snapshot reset together. Raft history is
        // deliberately untouched, including its durable commit and vote.
        write_txn(&self.inner.db, ErrorSubject::StateMachine, move |txn| {
            let fail = writing(ErrorSubject::StateMachine);
            let mut table = txn.open_table(SM).map_err(|source| fail(&source))?;
            table
                .insert(APPLIED, encoded.as_slice())
                .map_err(|source| fail(&source))?;
            table.remove(SNAPSHOT).map_err(|source| fail(&source))?;
            table
                .insert(PROMOTION, authority.as_slice())
                .map_err(|source| fail(&source))?;
            Ok(())
        })
        .await?;

        *self
            .inner
            .promotion
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = promotion;

        // Announced like any other change, and this one matters more than most:
        // it is what tells the allowlist task to stop publishing and hold what
        // it has.
        self.announce_raft(StoredMembership::default());
        self.announce(&MembershipState::new());
        Ok(())
    }

    /// Points the follow cursor at what this node has already applied, for a
    /// node that has just stopped voting.
    ///
    /// The mirror of [`Self::reset_for_promotion`], and much the smaller half:
    /// a demoted node's projection is correct and stays, because it was built
    /// from the same log the follow loop is about to go on reading. What is
    /// wrong is only the cursor, which a voter never touched — leaving it at
    /// zero would have the node re-fetch the whole log on its first poll and
    /// log a refusal per entry. Bandwidth and noise rather than correctness,
    /// as `catch_up` says: the fold refuses a replayed event and a refusal
    /// leaves the state alone. Persisted rather than set in memory so that a
    /// restart before the first poll does not lose it.
    ///
    /// Both are log indices in the same space — the memberlog serves entries
    /// by their Raft log index, which is what `apply` records — so the two
    /// cursors are comparable, and this is the one place that relies on it.
    pub async fn resume_following(&self) -> StorageResult<()> {
        let encoded = {
            let mut applied = self.lock()?;
            applied.followed_upto = applied.last_applied.map_or(0, |at| at.index);
            encode(&*applied, ErrorSubject::StateMachine)?
        };
        write_key(
            &self.inner.db,
            SM,
            APPLIED,
            encoded,
            ErrorSubject::StateMachine,
        )
        .await
    }

    /// The core group with an address for each, as Raft has it.
    ///
    /// [`MembershipState::core`] gives the same members and no addresses — the
    /// log records who votes, and Raft's own configuration records where they
    /// are. Anything that has to *reach* a core node needs this one: serving a
    /// follower, and handing out a join ticket.
    pub fn core_addresses(&self) -> Vec<(MemberId, NodeAddr)> {
        // The projection, not openraft's `StoredMembership`. Both hold this
        // once they agree, but only the projection is built from the log, and
        // a follower runs no Raft at all — reading openraft's copy meant a
        // follower answered "no core nodes" about the group it was following.
        self.peek()
            .state
            .core()
            .iter()
            .map(|(member, addr)| (*member, addr.clone()))
            .collect()
    }

    /// Watches the membership, for whoever has to react to it changing.
    ///
    /// Each subscriber gets its own cursor, so a caller cannot miss a change by
    /// sharing a receiver with somebody else.
    pub fn subscribe(&self) -> watch::Receiver<MembershipState> {
        self.inner.membership.subscribe()
    }

    /// Publishes the membership if applying changed it.
    ///
    /// Compared rather than sent unconditionally, because most entries do not
    /// touch the membership — a `Blank` from a new leader, or Raft's own voter
    /// configuration — and a spurious notification would make every observer
    /// re-derive an allowlist that has not moved.
    fn announce(&self, state: &MembershipState) {
        if *self.inner.membership.borrow() != *state {
            self.inner.membership.send_replace(state.clone());
        }
    }

    /// The applied state, for anything that will persist it or hand it on.
    ///
    /// **A poisoned lock is a storage failure**, and so fatal to Raft. A panic
    /// while holding it can only come from the fold — `apply` and
    /// `apply_followed` run a whole batch under one guard — so what it leaves
    /// behind may be half a batch, or half an event. Everything that takes this
    /// lock goes on to write what it finds to disk or into a snapshot a peer
    /// installs, and doing that with a half-applied state would persist a
    /// membership no other node has: a divergence a restart could no longer
    /// undo. Refused instead, the disk keeps the last whole state, and a
    /// restart resumes from it.
    ///
    /// On a core node openraft stops at the first such error. A follower runs
    /// no Raft: its loop retries, and fails and logs, until the node restarts.
    fn lock(&self) -> StorageResult<MutexGuard<'_, Applied>> {
        self.inner.applied.lock().map_err(|_| poisoned())
    }

    /// The applied state, for a getter: tolerant of a poisoned lock.
    ///
    /// What it returns is only read — never written, never announced; the
    /// membership watch moves only after a commit — so after a panic the worst
    /// a reader sees is the half batch [`Self::lock`] refuses to persist, until
    /// the restart that poisoning calls for anyway. Failing here instead would
    /// turn every caller, from the allowlist to the API, fallible over a state
    /// that cannot reach them otherwise.
    fn peek(&self) -> MutexGuard<'_, Applied> {
        self.inner
            .applied
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// The error a poisoned lock is reported as — see [`StateMachineStore::lock`].
///
/// Built from a message rather than from the `PoisonError`, which borrows the
/// store and so cannot be the error's source.
fn poisoned() -> StorageError<NodeId> {
    StorageIOError::new(
        ErrorSubject::StateMachine,
        ErrorVerb::Read,
        anyerror::AnyError::error("a panic while applying entries poisoned the applied state"),
    )
    .into()
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> StorageResult<(Option<LogId<NodeId>>, StoredMembership<NodeId, NodeAddr>)> {
        let applied = self.lock()?;
        Ok((applied.last_applied, applied.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> StorageResult<Vec<Result<(), ConsensusError>>>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let mut responses = Vec::new();

        // The lock covers in-memory mutation and encoding only; the commit
        // happens after it is dropped, so no lock is ever held across an await.
        let (encoded, derived, raft_membership) = {
            let mut applied = self.lock()?;
            for entry in entries {
                let index = entry.log_id.index;
                applied.last_applied = Some(entry.log_id);

                match entry.payload {
                    // A no-op a new leader commits to establish its term.
                    // Deliberately does not touch `changed_at`: a leader
                    // election must not invalidate proposals in flight.
                    EntryPayload::Blank => responses.push(Ok(())),

                    EntryPayload::Normal(event) => {
                        let verdict = applied.state.apply(index, &event);
                        if let Err(error) = &verdict {
                            // Raft has already committed this entry, so every
                            // node sees it and every node rejects it the same
                            // way — `MembershipState::apply` is deterministic
                            // and leaves the state untouched on error, so
                            // skipping keeps the cluster in agreement.
                            //
                            // Returning an error here instead would be a fatal
                            // storage failure on *every* node at once: one
                            // malformed proposal would take down the group.
                            //
                            // Nothing validates before submitting, and that is
                            // deliberate. The commonest rejection is a race —
                            // two members expelling the same peer, one arriving
                            // second — which no pre-check can catch, since it
                            // was valid when checked. The proposer learns the
                            // verdict from the write's response instead.
                            //
                            // The refused entry stays in the log until
                            // compaction, which is worth having: it records who
                            // proposed what and when the group disagreed with
                            // them. A `warn`, not an `error`: the proposer is
                            // told, nothing here stays broken, and the commonest
                            // case, a stale proposal, is sent again at once.
                            tracing::warn!(
                                %error,
                                log_id = %entry.log_id,
                                "committed membership event rejected; skipping it"
                            );
                        }
                        // Reported back to whoever proposed it, so they learn
                        // the entry committed but did not take effect.
                        responses.push(verdict);
                    }

                    // Raft's own voter configuration. The trait asks only that
                    // it be stored, so it is stored.
                    EntryPayload::Membership(membership) => {
                        applied.membership = StoredMembership::new(Some(entry.log_id), membership);
                        responses.push(Ok(()));
                    }
                }
            }
            let encoded = encode(&*applied, ErrorSubject::StateMachine)?;
            (encoded, applied.state.clone(), applied.membership.clone())
        };

        write_key(
            &self.inner.db,
            SM,
            APPLIED,
            encoded,
            ErrorSubject::StateMachine,
        )
        .await?;

        // After the commit: an observer told about a membership the node could
        // still lose to a crash would be enforcing one that never happened.
        self.announce_raft(raft_membership);
        self.announce(&derived);
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        // A copy taken now, so later applies cannot change what this builder
        // produces — which is what the trait asks for. None if the lock is
        // poisoned: the trait gives no way to fail here, so the builder fails
        // instead, before it writes anything.
        let captured = self.lock().ok().map(|applied| {
            (
                applied.clone(),
                self.inner.generation.load(Ordering::Relaxed),
            )
        });
        SnapshotBuilder {
            inner: Arc::clone(&self.inner),
            captured,
            seq: self.inner.snapshot_seq.fetch_add(1, Ordering::Relaxed),
        }
    }

    async fn begin_receiving_snapshot(&mut self) -> StorageResult<Box<Cursor<Vec<u8>>>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, NodeAddr>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> StorageResult<()> {
        let subject = ErrorSubject::Snapshot(Some(meta.signature()));
        let data = snapshot.into_inner();
        let applied: Applied =
            postcard::from_bytes(&data).map_err(|source| reading(subject.clone())(&source))?;

        let stored = encode(
            &StoredSnapshot {
                meta: meta.clone(),
                data: data.clone(),
            },
            subject.clone(),
        )?;

        let membership = applied.state.clone();
        let raft_membership = applied.membership.clone();
        *self.lock()? = applied;

        // Both keys in one transaction. The applied state and the snapshot it
        // came from cannot then disagree after a crash, and it is one fsync
        // rather than two. `data` is reused verbatim for APPLIED rather than
        // re-encoded: it decoded into `Applied` above, so the bytes already are
        // that value, and storing them twice from one source keeps the two keys
        // literally identical.
        let insert_subject = subject.clone();
        write_txn(&self.inner.db, subject, move |txn| {
            let fail = writing(insert_subject);
            let mut table = txn.open_table(SM).map_err(|source| fail(&source))?;
            table
                .insert(APPLIED, data.as_slice())
                .map_err(|source| fail(&source))?;
            table
                .insert(SNAPSHOT, stored.as_slice())
                .map_err(|source| fail(&source))?;
            Ok(())
        })
        .await?;

        // A snapshot replaces the membership wholesale, so observers need
        // telling just as much as after an apply — more so, because this is how
        // a node that fell behind far enough to be caught up by snapshot learns
        // about an expulsion. Without this the allowlist would keep admitting a
        // member the group removed while that node was away, until some later
        // entry happened to change the membership again.
        self.announce_raft(raft_membership);
        self.announce(&membership);
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> StorageResult<Option<Snapshot<TypeConfig>>> {
        Ok(self.stored_snapshot()?.map(|stored| Snapshot {
            meta: stored.meta,
            snapshot: Box::new(Cursor::new(stored.data)),
        }))
    }
}

/// Builds a snapshot from a copy of the state taken when it was created.
#[derive(Debug)]
pub struct SnapshotBuilder {
    inner: Arc<Inner>,
    /// The state and its generation, taken together; None if the state was
    /// poisoned when this was created.
    captured: Option<(Applied, u64)>,
    seq: u64,
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    async fn build_snapshot(&mut self) -> StorageResult<Snapshot<TypeConfig>> {
        let (applied, generation) = self.captured.as_ref().ok_or_else(poisoned)?;
        // Two snapshots can share a `last_log_id`, so the sequence number is
        // what keeps their ids distinct during a transfer.
        let snapshot_id = match applied.last_applied {
            Some(log_id) => format!("{}-{}-{}", log_id.leader_id, log_id.index, self.seq),
            None => format!("--{}", self.seq),
        };
        let meta = SnapshotMeta {
            last_log_id: applied.last_applied,
            last_membership: applied.membership.clone(),
            snapshot_id,
        };

        let subject = ErrorSubject::Snapshot(Some(meta.signature()));
        let data = encode(applied, subject.clone())?;
        let stored = encode(
            &StoredSnapshot {
                meta: meta.clone(),
                data: data.clone(),
            },
            subject.clone(),
        )?;

        let ours = applied.last_applied;
        let (inner, generation) = (Arc::clone(&self.inner), *generation);
        let insert_subject = subject.clone();
        write_txn(&self.inner.db, subject, move |txn| {
            let fail = writing(insert_subject);
            let mut table = txn.open_table(SM).map_err(|source| fail(&source))?;

            // openraft spawns `build_snapshot` onto its own task while the state
            // machine worker keeps running, so a builder started at an older log
            // id can still be in flight when a newer snapshot is installed from
            // the leader. Overwriting blindly would move `get_current_snapshot`
            // *backwards* — and since openraft purges the log up to an installed
            // snapshot, the entries needed to bridge the gap are already gone,
            // leaving this node unable to catch anyone up.
            let newer_exists = {
                let existing = table.get(SNAPSHOT).map_err(|source| fail(&source))?;
                match existing {
                    Some(value) => {
                        let stored: StoredSnapshot =
                            postcard::from_bytes(value.value()).map_err(|source| fail(&source))?;
                        stored.meta.last_log_id > ours
                    }
                    None => false,
                }
            };
            // Checked in here, so a reset's own transaction is either before
            // this one, and moved the generation first, or after it, and
            // removes what this writes.
            let reset_since = inner.generation.load(Ordering::Relaxed) != generation;
            if newer_exists || reset_since {
                return Ok(());
            }

            table
                .insert(SNAPSHOT, stored.as_slice())
                .map_err(|source| fail(&source))?;
            Ok(())
        })
        .await?;

        // Returned regardless: openraft asked this builder for a snapshot and
        // gets the one it built. Only the *stored* current snapshot is held
        // back from going backwards.
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

    use super::*;
    use crate::golden::{
        DEFAULT_SETTINGS, MEMBER_1, MEMBER_2, assert_golden, log_id, log_id_hex, member,
        raft_membership, raft_membership_hex,
    };

    /// What the state machine keeps in redb, each under its own key.
    #[test]
    fn the_stored_encodings_are_fixed() {
        let (log_id_hex, membership_hex) = (log_id_hex(), raft_membership_hex());
        let stored_membership = || StoredMembership::new(Some(log_id()), raft_membership());
        let stored_membership_hex = format!("01{log_id_hex}{membership_hex}");
        assert_golden(
            &Applied {
                last_applied: Some(log_id()),
                membership: stored_membership(),
                state: MembershipState::default(),
                followed_upto: 5,
            },
            // The empty state: no group, members, core, pending or change,
            // the default settings, and protocol 0.
            &format!("01{log_id_hex}{stored_membership_hex}0000000000{DEFAULT_SETTINGS}0005"),
        );
        assert_golden(
            &StoredSnapshot {
                meta: SnapshotMeta {
                    last_log_id: Some(log_id()),
                    last_membership: stored_membership(),
                    snapshot_id: "2-5-0".into(),
                },
                data: vec![1, 2],
            },
            &format!("01{log_id_hex}{stored_membership_hex}05322d352d30020102"),
        );
        assert_golden(
            &Some(Promotion {
                at: 5,
                voters: BTreeSet::from([member(1)]),
            }),
            &format!("010501{MEMBER_1}"),
        );
        assert_golden(
            &PromotionPredecessors::from([(member(1), BTreeSet::from([member(2)]))]),
            &format!("01{MEMBER_1}01{MEMBER_2}"),
        );
    }

    #[tokio::test]
    async fn a_poisoned_state_is_never_persisted() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut store = StateMachineStore::open(dir.path().join("sm.redb")).unwrap();
        store.apply_followed(3, &[]).await.unwrap();
        let before = store
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();

        // A fold that panics halfway: the guard is dropped mid-change.
        std::thread::scope(|scope| {
            let half_applied = scope.spawn(|| {
                let mut applied = store.inner.applied.lock().unwrap();
                applied.followed_upto = 99;
                panic!("a bug in the fold");
            });
            assert!(half_applied.join().is_err());
        });

        assert!(store.apply_followed(5, &[]).await.is_err());
        assert!(store.apply(Vec::new()).await.is_err());
        assert!(store.resume_following().await.is_err());
        assert!(store.reset_for_promotion().await.is_err());
        assert!(store.applied_state().await.is_err());
        let snapshot = Box::new(Cursor::new(before.snapshot.get_ref().clone()));
        assert!(
            store
                .install_snapshot(&before.meta, snapshot)
                .await
                .is_err()
        );
        assert!(
            store
                .get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .is_err()
        );

        // Readers still answer, with what the panic left behind…
        assert_eq!(store.followed_upto(), 99);
        // …but the disk holds the last whole state, which is what a restart
        // resumes from.
        let restarted = StateMachineStore::from_database(Arc::clone(&store.inner.db)).unwrap();
        assert_eq!(restarted.followed_upto(), 3);
        let current = restarted.stored_snapshot().unwrap().unwrap();
        assert_eq!(current.meta.snapshot_id, before.meta.snapshot_id);
    }
}
