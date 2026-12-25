//! `distlib/memberlog/0`: what any member asks of a core node about the log, to
//! commit a proposal (§4.3), to fetch entries, or to say where members are.
//!
//! Apart from `distlib/raft/0` for safety: Raft's own requests from a non-voter
//! could disrupt consensus, so that protocol is for voters only, and this one,
//! open to every member, can only ask.

use distlib_core::{MemberId, NodeAddr, RawMemberId, SignedAddress};
use distlib_net::{
    AddressBook, Connections, Directory, IsRejection, NOT_A_VOTER_REASON, NetError, alpn,
    close_code,
};
use iroh::{
    Endpoint,
    endpoint::Connection,
    protocol::{AcceptError, ProtocolHandler},
};
use openraft::{
    Raft,
    error::{ClientWriteError, ForwardToLeader, RaftError},
};
use serde::{Deserialize, Serialize};

use std::time::Duration;

use crate::{
    error::ConsensusError,
    raft::seat::Seat,
    raft::{
        core_group,
        log_store::{LogPage, LogStore},
        network::MAX_RPC_BYTES,
        state_machine::StateMachineStore,
        types::TypeConfig,
    },
    signed::SignedEvent,
};

/// How long a core node will wait for a proposal to commit before answering.
///
/// `client_write` waits for the entry to be committed, and a leader that has
/// lost quorum waits for one that is not coming. Without a bound that parks
/// this node's accept-loop task — it cannot even notice the peer hanging up —
/// and every later proposal on the same connection queues behind it.
const COMMIT_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a proposer waits for the whole exchange.
///
/// Independent of [`COMMIT_TIMEOUT`] rather than derived from it: this bounds a
/// peer that stops answering at all, which is the case the server-side bound
/// cannot help with. Longer, so a peer that is merely slow gets to answer
/// before this fires and reports it as unreachable.
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(45);

/// How long to wait for a connection to a peer. Much shorter than
/// [`EXCHANGE_TIMEOUT`], which covers a commit: a peer not reached in a few
/// seconds is gone, and `MembershipNode::propose` has to find that out soon
/// enough to ask who leads now.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// How long a follower waits for the log before it asks another core node.
/// Shorter than [`EXCHANGE_TIMEOUT`]: a fetch can go to any of them, and a
/// follower waiting on a dead one enforces an old membership meanwhile.
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);

/// What a member asks a core node.
#[derive(Debug, Serialize, Deserialize)]
enum Request {
    /// A membership event the sender wants committed.
    ///
    /// Only the leader can commit one, so a core node that is not the leader
    /// hands a member's proposal on to the leader it knows of. One hop only:
    /// a proposal from another core node is not handed on again.
    Propose(SignedEvent),

    /// Everything committed since `cursor`.
    ///
    /// §4.2's non-core members hold the whole log and derive from it; this is
    /// how they get it. A cursor of zero asks for the group from its founding.
    From { cursor: u64 },

    /// Where the rest of the group said it can be reached.
    ///
    /// A core node has heard every announcement on the gossip topic, each made
    /// only once (P2-14); a node that has just arrived has not. The answer is
    /// the members' own signed statements, which the asker verifies one by one,
    /// so it trusts the core node with nothing.
    Directory,
}

/// What the core node answers.
#[derive(Debug, Serialize, Deserialize)]
enum Response {
    Proposed(ProposeOutcome),
    Fetched(Fetched),
    /// Every address the answering node has heard, minus anyone the log no
    /// longer admits.
    ///
    /// Unpaged: there is one per member, and at under 320 bytes each,
    /// [`MAX_RPC_BYTES`] holds over fifty thousand.
    Directory(Vec<SignedAddress>),
}

/// What came back from asking for the log.
#[derive(Debug, Serialize, Deserialize)]
pub enum Fetched {
    /// Committed membership events, and how far they reach.
    Entries {
        /// The caller's next cursor: the serving node's applied index, or the
        /// last event served when there are more than one answer holds.
        ///
        /// Not always the last event's index, because most entries carry no
        /// event: a cursor taken from the last event would re-request the gap
        /// forever.
        up_to: u64,
        /// The events in `(cursor, up_to]`, each with its log index: at most
        /// [`EVENTS_PER_FETCH`] of them, in at most [`BYTES_PER_FETCH`].
        events: Vec<(u64, SignedEvent)>,
        /// Whether events past `up_to` are applied already, to be asked for at
        /// once rather than at the next poll.
        more: bool,
        /// Where to ask next time.
        source: Source,
    },

    /// The serving node has no group yet, so there is nothing to hand over.
    NoGroup,

    /// A retired voter points callers at the core its committed projection names.
    Redirect(Source),
}

/// The most events one answer holds. The log is never purged (C43), so a
/// joiner reads all of it, a page at a time: an event is a few hundred bytes,
/// so a page of them is under a megabyte.
pub const EVENTS_PER_FETCH: usize = 1_000;

/// The most bytes of events one answer holds, as stored, so it stays below
/// [`MAX_RPC_BYTES`] whatever they are: a core group change carries a list of
/// addresses bounded only by the request that proposed it. One event is
/// always served, however large, and it fitted in that request.
pub const BYTES_PER_FETCH: usize = 4 * 1024 * 1024;

/// Where a follower should ask next, and who is worth asking first.
///
/// Carried on every answer rather than configured: §4.5 has `CoreGroupChanged`
/// tell followers where to fetch from, but the event carries member ids and no
/// addresses, so the addresses have to travel with the log itself.
#[derive(Debug, Serialize, Deserialize)]
pub struct Source {
    /// The current core group, with somewhere to reach each of them.
    pub core: Vec<(MemberId, NodeAddr)>,

    /// The leader, if this node knows of one.
    ///
    /// Worth preferring: Raft guarantees the leader holds every committed
    /// entry, so reading from it is as current as a follower can get.
    pub leader: Option<MemberId>,
}

/// What became of a forwarded proposal.
#[derive(Debug, Serialize, Deserialize)]
pub enum ProposeOutcome {
    /// Committed and applied, as the log entry at `index`: the key by which
    /// [`crate::MembershipState::pending`] tells whether it still waits for
    /// approvals.
    Applied { index: u64 },
    /// Committed, then refused by the rules — the log has it, the state does not.
    Rejected(ConsensusError),
    /// Never made it into the log.
    NotCommitted(String),
}

/// Why asking for the log produced nothing.
///
/// One case, because the outcome that is not a failure — no group yet — is a
/// [`Fetched`] variant rather than an error.
#[derive(Debug, thiserror::Error)]
#[error("could not fetch the log from {member}: {message}")]
pub struct FetchFailed {
    pub member: MemberId,
    pub message: String,
    pub why: Failure,
}

/// Why an exchange with one peer failed, as a follower acts on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// It could not be completed: try somebody else, or this one again later.
    Unreachable,

    /// The peer refused us at the allowlist, rather than failing to answer: in
    /// its copy of the log this node is not in the group, so only being
    /// re-admitted helps, not retrying.
    Refused,

    /// The peer answered in an encoding this build cannot read: it speaks a
    /// newer protocol, and only upgrading this node will help (5d-8).
    Undecodable,
}

impl Failure {
    /// What a failure to talk to a peer says: a refusal, or nothing.
    fn of(error: &NetError) -> Self {
        match error {
            NetError::Rejected {
                by_remote: true, ..
            } => Self::Refused,
            _ => Self::Unreachable,
        }
    }
}

/// Why a forwarded proposal did not take effect.
#[derive(Debug, thiserror::Error)]
pub enum ProposeError {
    /// The peer could not be reached, or answered nonsense.
    #[error("could not reach {member}: {message}")]
    Unreachable { member: MemberId, message: String },

    /// The peer was reached but did not commit — it may have lost the term.
    #[error("the leader did not commit the proposal: {0}")]
    NotCommitted(String),

    /// The event committed and was then refused by the rules.
    ///
    /// Distinct from the others because retrying cannot help: every node
    /// reaches the same verdict.
    #[error(transparent)]
    Rejected(ConsensusError),
}

/// The answering side of `distlib/memberlog/0`. Every node serves it, but only
/// one with a Raft can commit a proposal; asking takes no more than a
/// connection ([`MemberlogClient`]).
#[derive(Clone)]
pub struct MemberlogProtocol {
    /// The Raft that commits what is proposed here — if this node has one.
    ///
    /// Empty on a node that does not vote. Every node's router serves this
    /// protocol regardless, because a router's protocols are fixed when it
    /// spawns: a node that may be promoted has to be listening before it has
    /// anything to answer with. See [`Seat`].
    seat: Seat,
    /// A second handle on the database openraft writes through. redb gives
    /// readers a consistent snapshot without blocking the writer, so serving a
    /// follower cannot slow consensus down.
    log: LogStore,
    state_machine: StateMachineStore,
    /// What this node has heard members say about where they are.
    ///
    /// Shared with the gossip listener that fills it — the same handle, not a
    /// copy. A core node listens to `ReachableAt` for no other reason than to
    /// be able to answer this.
    directory: Directory,
    /// For handing a member's proposal on to the leader.
    memberlog: MemberlogClient,
}

// `ProtocolHandler` requires `Debug`, and `Raft` does not implement it.
impl std::fmt::Debug for MemberlogProtocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemberlogProtocol").finish_non_exhaustive()
    }
}

impl MemberlogProtocol {
    /// Serves the log backed by `raft`.
    pub(crate) fn new(
        seat: Seat,
        log: LogStore,
        state_machine: StateMachineStore,
        directory: Directory,
        memberlog: MemberlogClient,
    ) -> Self {
        Self {
            seat,
            log,
            state_machine,
            directory,
            memberlog,
        }
    }

    async fn answer(
        &self,
        raft: &Raft<TypeConfig>,
        sender: MemberId,
        request: Request,
    ) -> Response {
        match request {
            Request::Propose(event) => Response::Proposed(self.propose(raft, sender, event).await),
            Request::From { cursor } => Response::Fetched(self.fetch(Some(raft), cursor)),
            Request::Directory => Response::Directory(self.serve_directory()),
        }
    }

    /// What this node has heard, minus anyone the log no longer admits.
    ///
    /// Filtered here, when it is served, and not in the directory, which holds
    /// what was said and not who is admitted. A stale address would admit
    /// nobody, since `AllowlistHooks` reads the log, but a core node should not
    /// hand it out.
    fn serve_directory(&self) -> Vec<SignedAddress> {
        let membership = self.state_machine.membership();
        self.directory
            .everything()
            .into_iter()
            .filter(|signed| membership.is_member(&signed.member()))
            .collect()
    }

    /// What is committed since `cursor`, a page at a time.
    fn fetch(&self, raft: Option<&Raft<TypeConfig>>, cursor: u64) -> Fetched {
        if self.state_machine.membership().group_id().is_none() {
            return Fetched::NoGroup;
        }

        // Only what has been *applied*. Entries beyond it are committed but not
        // yet part of anybody's membership, and serving them would hand over a
        // decision the group has not finished making.
        let applied = self.state_machine.last_applied_index();

        match self
            .log
            .events_after(cursor, applied, EVENTS_PER_FETCH, BYTES_PER_FETCH)
        {
            Ok(LogPage { events, cut_short }) => {
                let up_to = match events.last() {
                    Some((last, _)) if cut_short => *last,
                    _ => applied,
                };
                Fetched::Entries {
                    up_to,
                    events,
                    more: up_to < applied,
                    source: raft.map_or_else(
                        || {
                            let applied = self.state_machine.raft_membership().borrow().clone();
                            Source {
                                core: applied
                                    .voter_ids()
                                    .filter_map(|id| {
                                        Some((
                                            MemberId::try_from(id).ok()?,
                                            applied.membership().get_node(&id)?.clone(),
                                        ))
                                    })
                                    .collect(),
                                leader: None,
                            }
                        },
                        source,
                    ),
                }
            }
            Err(error) => {
                // Nothing to hand over rather than a protocol error: the caller
                // will ask another core node, which is the right response to
                // one node's storage misbehaving.
                tracing::warn!(%error, "could not read the log for a follower");
                Fetched::NoGroup
            }
        }
    }

    async fn propose(
        &self,
        raft: &Raft<TypeConfig>,
        sender: MemberId,
        event: SignedEvent,
    ) -> ProposeOutcome {
        // The other way into the log beside this node's own caller: a follower
        // forwards a signed event here. So it is held to
        // [`MembershipEvent::within_limits`], and a raise the voters cannot all speak
        // is refused before it is written (#183), as every forwarded proposal
        // reaches the leader here.
        let refused = event.event().and_then(|decoded| {
            decoded.within_limits()?;
            core_group::raise_waits_for_voters(
                &raft.metrics().borrow(),
                &self.state_machine.membership(),
                decoded,
            )
        });
        if let Err(refused) = refused {
            return ProposeOutcome::Rejected(refused);
        }

        // Around the forward too, so the sender hears an answer before its
        // own `EXCHANGE_TIMEOUT` gives up on this node.
        tokio::time::timeout(COMMIT_TIMEOUT, self.commit_or_forward(raft, sender, event))
            .await
            .unwrap_or_else(|_| {
                ProposeOutcome::NotCommitted(format!(
                    "the entry did not commit within {COMMIT_TIMEOUT:?}"
                ))
            })
    }

    async fn commit_or_forward(
        &self,
        raft: &Raft<TypeConfig>,
        sender: MemberId,
        event: SignedEvent,
    ) -> ProposeOutcome {
        match raft.client_write(event.clone()).await {
            // The write reached the log; `data` is the state machine's verdict
            // on whether it then took effect.
            Ok(written) => match written.data {
                Ok(()) => ProposeOutcome::Applied {
                    index: written.log_id.index,
                },
                Err(rejected) => ProposeOutcome::Rejected(rejected),
            },
            // Handed on only for a member without a Raft of its own. A core
            // sender is already forwarding, to us on a stale hint; its own
            // Raft learns the new leader, so it asks again itself. That keeps
            // it to one hop.
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(ForwardToLeader {
                leader_id: Some(leader),
                leader_node: Some(addr),
            }))) if !self.state_machine.membership().is_core(&sender) => {
                self.forward(leader, &addr, event).await
            }
            Err(error) => ProposeOutcome::NotCommitted(error.to_string()),
        }
    }

    /// Hands a member's proposal to the leader and passes its answer back.
    async fn forward(
        &self,
        leader: RawMemberId,
        addr: &NodeAddr,
        event: SignedEvent,
    ) -> ProposeOutcome {
        match self.memberlog.propose_to_leader(leader, addr, event).await {
            Ok(index) => ProposeOutcome::Applied { index },
            Err(ProposeError::Rejected(error)) => ProposeOutcome::Rejected(error),
            Err(ProposeError::NotCommitted(message)) => ProposeOutcome::NotCommitted(message),
            Err(unreachable @ ProposeError::Unreachable { .. }) => {
                ProposeOutcome::NotCommitted(unreachable.to_string())
            }
        }
    }
}

/// Who to ask next time, from Raft's own view of the group.
fn source(raft: &Raft<TypeConfig>) -> Source {
    {
        let metrics = raft.metrics();
        let metrics = metrics.borrow();

        Source {
            core: metrics
                .membership_config
                .voter_ids()
                .filter_map(|id| {
                    Some((
                        MemberId::try_from(id).ok()?,
                        metrics
                            .membership_config
                            .membership()
                            .get_node(&id)?
                            .clone(),
                    ))
                })
                .collect(),
            leader: metrics
                .current_leader
                .and_then(|id| MemberId::try_from(id).ok()),
        }
    }
}

impl ProtocolHandler for MemberlogProtocol {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        // No authorisation here: every member may propose (§4.3, §4.4), and
        // what they may propose is decided by `MembershipState::apply`, which
        // every node runs identically.
        loop {
            let Ok((mut send, mut recv)) = connection.accept_bi().await else {
                // The peer closed the connection: the normal way this ends.
                return Ok(());
            };

            let encoded = recv
                .read_to_end(MAX_RPC_BYTES)
                .await
                .map_err(AcceptError::from_err)?;
            let request: Request = postcard::from_bytes(&encoded).map_err(AcceptError::from_err)?;

            let sender = MemberId::from(connection.remote_id());
            // Re-read the seat after receiving: it may change on an idle connection.
            let response = if let Some(raft) = self.seat.raft() {
                self.answer(&raft, sender, request).await
            } else {
                match request {
                    Request::From { cursor }
                        if cursor < self.state_machine.last_applied_index() =>
                    {
                        // A stale member must learn signed admissions before it
                        // can dial a newly admitted successor. Serve the retained
                        // committed prefix, with the voters at its retirement.
                        Response::Fetched(self.fetch(None, cursor))
                    }
                    Request::From { .. } => Response::Fetched(Fetched::Redirect(Source {
                        core: self
                            .state_machine
                            .membership()
                            .core()
                            .iter()
                            .map(|(id, addr)| (*id, addr.clone()))
                            .collect(),
                        leader: None,
                    })),
                    _ => {
                        connection.close(close_code::NOT_A_VOTER, NOT_A_VOTER_REASON);
                        return Ok(());
                    }
                }
            };
            let encoded = postcard::to_stdvec(&response).map_err(AcceptError::from_err)?;

            send.write_all(&encoded)
                .await
                .map_err(AcceptError::from_err)?;
            send.finish().map_err(AcceptError::from_err)?;
        }
    }
}

/// Talks `distlib/memberlog/0` to one core node.
#[derive(Debug, Clone)]
pub struct MemberlogClient {
    endpoint: Endpoint,
    connections: Connections,
    /// Where the core nodes are, kept current by what they answer with.
    ///
    /// This is the only place a follower learns addresses at all: it holds no
    /// `StoredMembership`, so the core group it is told about in every reply is
    /// its whole picture of where the group lives.
    addresses: AddressBook,
    /// Where members said *they* are, as opposed to where the log says the core
    /// group is.
    ///
    /// Held here for the reason `addresses` is: a directory answer arrives in
    /// this type and nowhere else, and a caller that forgot to record it would
    /// leave the group unresolvable by id with nothing to show why.
    directory: Directory,
}

impl MemberlogClient {
    /// Dials core nodes from `endpoint`, reusing the node's connections.
    pub fn new(
        endpoint: Endpoint,
        connections: Connections,
        addresses: AddressBook,
        directory: Directory,
    ) -> Self {
        Self {
            endpoint,
            connections,
            addresses,
            directory,
        }
    }

    /// Asks `member`, which should be a core node, to commit `event`.
    pub async fn propose(
        &self,
        member: MemberId,
        addr: &NodeAddr,
        event: SignedEvent,
    ) -> Result<u64, ProposeError> {
        let unreachable = |message: String| ProposeError::Unreachable { member, message };

        let exchange = self.exchange(member, addr, Request::Propose(event));
        let answer = tokio::time::timeout(EXCHANGE_TIMEOUT, exchange)
            .await
            .map_err(|_| unreachable(format!("no answer within {EXCHANGE_TIMEOUT:?}")))?
            .map_err(|rebuffed| unreachable(rebuffed.message))?;

        match answer {
            Response::Fetched(_) | Response::Directory(_) => Err(ProposeError::NotCommitted(
                "the peer answered something other than a proposal".to_owned(),
            )),
            Response::Proposed(ProposeOutcome::Applied { index }) => Ok(index),
            Response::Proposed(ProposeOutcome::Rejected(error)) => {
                Err(ProposeError::Rejected(error))
            }
            Response::Proposed(ProposeOutcome::NotCommitted(error)) => {
                Err(ProposeError::NotCommitted(error))
            }
        }
    }

    /// Asks the leader Raft named to commit `event`.
    pub(crate) async fn propose_to_leader(
        &self,
        leader: RawMemberId,
        addr: &NodeAddr,
        event: SignedEvent,
    ) -> Result<u64, ProposeError> {
        tracing::debug!(%leader, "forwarding a proposal to the leader");
        // Not `Unreachable`: that names a member who could not be reached, and
        // the only id we have here is one that is not a member id at all.
        let leader = MemberId::try_from(leader).map_err(|error| {
            ProposeError::NotCommitted(format!(
                "the leader's id {leader} is not a member id: {error}"
            ))
        })?;
        self.propose(leader, addr, event).await
    }

    /// Asks `member` for what is committed since `cursor`, a page at a time.
    ///
    /// The answer is an outcome, not a success or a failure: a node with no
    /// group yet has answered correctly, and a follower does something
    /// different with that.
    pub async fn fetch(
        &self,
        member: MemberId,
        addr: &NodeAddr,
        cursor: u64,
    ) -> Result<Fetched, FetchFailed> {
        let failed = |message: String| FetchFailed {
            member,
            message,
            why: Failure::Unreachable,
        };
        let exchange = self.exchange(member, addr, Request::From { cursor });

        match tokio::time::timeout(FETCH_TIMEOUT, exchange)
            .await
            .map_err(|_| failed(format!("no answer within {FETCH_TIMEOUT:?}")))?
            .map_err(|rebuffed| FetchFailed {
                member,
                message: rebuffed.message,
                why: rebuffed.why,
            })? {
            Response::Fetched(fetched) => {
                // Every answer names the current core group with addresses, so
                // learn them here rather than at each caller: this is where they
                // arrive, and a caller that forgot would leave the group
                // unreachable by id for no visible reason.
                if let Fetched::Entries { source, .. } | Fetched::Redirect(source) = &fetched {
                    self.addresses
                        .learn_all(source.core.iter().map(|(member, addr)| (*member, addr)));
                }
                Ok(fetched)
            }
            Response::Proposed(_) | Response::Directory(_) => Err(failed(
                "the peer answered something other than a fetch".to_owned(),
            )),
        }
    }

    /// Asks `member` where the rest of the group is, and records what it says;
    /// answers with how many statements were new. A core node that refuses or
    /// is not reached is one to move on from, as in [`Self::fetch`].
    pub async fn directory(&self, member: MemberId, addr: &NodeAddr) -> Result<usize, FetchFailed> {
        let failed = |message: String| FetchFailed {
            member,
            message,
            why: Failure::Unreachable,
        };
        let exchange = self.exchange(member, addr, Request::Directory);

        match tokio::time::timeout(FETCH_TIMEOUT, exchange)
            .await
            .map_err(|_| failed(format!("no answer within {FETCH_TIMEOUT:?}")))?
            .map_err(|rebuffed| FetchFailed {
                member,
                message: rebuffed.message,
                why: rebuffed.why,
            })? {
            Response::Directory(addresses) => Ok(learn_all(&self.directory, member, addresses)),
            Response::Fetched(_) | Response::Proposed(_) => Err(failed(
                "the peer answered something other than a directory".to_owned(),
            )),
        }
    }

    /// One request, one answer.
    ///
    /// A failure drops the cached connection: a half-open one that is never
    /// replaced would fail every later call to this peer.
    async fn exchange(
        &self,
        member: MemberId,
        addr: &NodeAddr,
        request: Request,
    ) -> Result<Response, Rebuffed> {
        match self.try_exchange(member, addr, request).await {
            Ok(response) => Ok(response),
            Err(error) => {
                // Only this peer's memberlog connection. A failure here says
                // nothing about other peers, or about Raft's connection to this
                // one.
                self.connections.forget(member, alpn::MEMBERLOG);
                Err(error)
            }
        }
    }

    async fn try_exchange(
        &self,
        member: MemberId,
        addr: &NodeAddr,
        request: Request,
    ) -> Result<Response, Rebuffed> {
        let encoded = postcard::to_stdvec(&request).map_err(failed("encoding the request"))?;
        let addr = addr
            .to_endpoint_addr(member)
            .map_err(|error| error.to_string())?;
        let connecting =
            self.connections
                .get_or_connect(&self.endpoint, member, addr, alpn::MEMBERLOG);
        let connection = tokio::time::timeout(CONNECT_TIMEOUT, connecting)
            .await
            .map_err(|_| format!("connecting: no answer within {CONNECT_TIMEOUT:?}"))?
            .map_err(|error| Rebuffed {
                why: Failure::of(&error),
                message: format!("connecting: {error}"),
            })?;

        let (mut send, mut recv) = connection
            .open_bi()
            .await
            .map_err(Rebuffed::from_peer(member, "opening a stream"))?;
        send.write_all(&encoded)
            .await
            .map_err(Rebuffed::from_peer(member, "sending"))?;
        send.finish().map_err(failed("sending"))?;

        let encoded = recv
            .read_to_end(MAX_RPC_BYTES)
            .await
            .map_err(Rebuffed::from_peer(member, "reading the answer"))?;
        postcard::from_bytes(&encoded).map_err(|error| Rebuffed {
            message: format!("decoding the answer: {error}"),
            why: Failure::Undecodable,
        })
    }
}

/// Verifies and records each relayed statement, and answers how many changed
/// anything. Each is judged alone: a forged one must not cost the asker those
/// after it.
fn learn_all(directory: &Directory, from: MemberId, addresses: Vec<SignedAddress>) -> usize {
    addresses
        .into_iter()
        .filter(|signed| match directory.learn(signed) {
            Ok(changed) => changed,
            // A warning rather than a debug line: a core node relaying a
            // statement whose signature does not check out is either running
            // something else or making things up, and neither is ordinary.
            Err(error) => {
                tracing::warn!(
                    %from,
                    member = %signed.member(),
                    %error,
                    "ignoring a relayed address that did not verify"
                );
                false
            }
        })
        .count()
}

/// Why an exchange failed, and whether the peer refused this node outright,
/// which says it is not in the group by that peer's log. Any other failure is
/// the same to a caller, and the message names the step that failed.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct Rebuffed {
    message: String,
    why: Failure,
}

impl Rebuffed {
    /// A failure that says nothing about membership.
    fn new(message: String) -> Self {
        Self {
            message,
            why: Failure::Unreachable,
        }
    }

    /// A failure from talking to a peer, which may be either.
    ///
    /// Every step of an exchange goes through here, not just the dial. A
    /// remote's `after_handshake` hook refuses *after* the connection looks
    /// established, so the initiator often sees `connect` succeed and the first
    /// stream operation fail instead — classifying only the dial would miss the
    /// common shape of the very thing this is for.
    fn from_peer<E>(member: MemberId, what: &'static str) -> impl FnOnce(E) -> Self
    where
        E: IsRejection + std::error::Error + Send + Sync + 'static,
    {
        move |error| {
            let error = NetError::peer(member, error);
            Self {
                why: Failure::of(&error),
                message: format!("{what}: {error}"),
            }
        }
    }
}

impl From<String> for Rebuffed {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

/// Labels a failure with the step it happened at.
///
/// The steps are worth telling apart when a proposal does not land: failing to
/// connect means the peer is down, while failing to decode its answer means it
/// is running something else.
fn failed<E: std::fmt::Display>(what: &'static str) -> impl FnOnce(E) -> String {
    move |error| format!("{what}: {error}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::SecretKey;
    use std::net::{Ipv4Addr, SocketAddr};

    #[test]
    fn rpc_encodings_are_fixed() {
        use crate::golden::{
            assert_golden, signed, signed_address, signed_address_hex, signed_hex,
        };

        assert_golden(&Request::Propose(signed()), &format!("00{}", signed_hex()));
        assert_golden(&Request::From { cursor: 5 }, "0105");
        assert_golden(&Request::Directory, "02");
        assert_golden(
            &Response::Proposed(ProposeOutcome::Applied { index: 5 }),
            "000005",
        );
        assert_golden(&Response::Fetched(Fetched::NoGroup), "0101");
        assert_golden(
            &Response::Directory(vec![signed_address()]),
            &format!("0201{}", signed_address_hex()),
        );
    }

    fn somewhere(port: u16) -> NodeAddr {
        NodeAddr {
            relay: None,
            direct: [SocketAddr::from((Ipv4Addr::LOCALHOST, port))]
                .into_iter()
                .collect(),
        }
    }

    /// A statement about `claimant` carrying somebody else's signature.
    ///
    /// postcard writes fields in order, so replacing the leading member id
    /// yields bytes that decode as a `SignedAddress` about the wrong member —
    /// which is exactly what a core node inventing an address would have to
    /// produce, and what verification is for.
    fn forged(claimant: MemberId, by: &SecretKey, port: u16) -> SignedAddress {
        let honest = SignedAddress::sign(by, somewhere(port), 1).expect("signing must work");
        let encoded = postcard::to_stdvec(&honest).expect("encoding must work");
        let skip = postcard::to_stdvec(&honest.member())
            .expect("encoding must work")
            .len();
        let mut bytes = postcard::to_stdvec(&claimant).expect("encoding must work");
        bytes.extend_from_slice(&encoded[skip..]);
        postcard::from_bytes(&bytes).expect("a forgery still decodes")
    }

    /// The claim `learn_all`'s doc makes: a core node cannot make its forgery
    /// cost the asker the honest entries around it.
    #[test]
    fn one_forged_entry_does_not_cost_the_others() {
        let relaying = MemberId::from(SecretKey::generate().public());
        let alice = SecretKey::generate();
        let bob = SecretKey::generate();
        let liar = SecretKey::generate();
        let impersonated = MemberId::from(SecretKey::generate().public());

        let batch = vec![
            SignedAddress::sign(&alice, somewhere(7101), 1).expect("signing must work"),
            forged(impersonated, &liar, 7102),
            SignedAddress::sign(&bob, somewhere(7103), 1).expect("signing must work"),
        ];

        // An address with one direct socket and no relay url takes 139 bytes;
        // the bound leaves room for both. Even at the bound, `MAX_RPC_BYTES` is
        // enough for more than fifty thousand members, and §2 allows for
        // thousands.
        for signed in &batch {
            let encoded = postcard::to_stdvec(signed).expect("encoding must work");
            assert!(
                encoded.len() < 320,
                "a statement is {} bytes; the unpaged answer's size argument \
                 assumes a few hundred",
                encoded.len()
            );
        }

        let directory = Directory::default();
        assert_eq!(learn_all(&directory, relaying, batch), 2);

        // Both honest members landed — including bob, who was *behind* the
        // forgery in the batch and is the one an aborting loop would lose.
        assert!(
            directory
                .address_of(MemberId::from(alice.public()))
                .is_some()
        );
        assert!(directory.address_of(MemberId::from(bob.public())).is_some());
        assert_eq!(directory.address_of(impersonated), None);
    }

    /// The count is of *changes*, not of entries: a node asking a second core
    /// node must not be told it learned everything again.
    #[test]
    fn hearing_the_same_batch_twice_learns_nothing_the_second_time() {
        let relaying = MemberId::from(SecretKey::generate().public());
        let alice = SecretKey::generate();
        let batch = || vec![SignedAddress::sign(&alice, somewhere(7104), 1).expect("signing")];

        let directory = Directory::default();
        assert_eq!(learn_all(&directory, relaying, batch()), 1);
        assert_eq!(learn_all(&directory, relaying, batch()), 0);
    }
}
