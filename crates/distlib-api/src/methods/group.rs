//! `group.*`: who is in the group, what is proposed, and this node's pledge.

use std::{
    collections::{BTreeMap, HashSet},
    time::SystemTime,
};

use distlib_consensus::{ConsensusError, MemberProfile, MembershipEvent, MembershipState};
use distlib_core::{ItemId, MemberId, NodeAddr, PledgeStanding, Ticket};
use distlib_custody::{Suspect, evidence_reason, suspects};
use distlib_sync::SyncError;
use serde::{Deserialize, Serialize};

use super::Api;
use crate::{
    answers::{
        Approvals, Approved, Checked, Expulsion, FailedProbe, Member, Members, Pending,
        PendingProposal, PledgeChange, ProposalOutcome, ProtocolRaise, SuspectMember, Suspects,
        TicketIssued, UnderPledged, Withdrawal,
    },
    rpc::Error,
};

impl Api {
    /// `group.ticket` — directions for somebody who has been admitted (§4.3).
    /// Built here, as only a running node has the core group's addresses; the
    /// relay settings are this node's own.
    ///
    /// Not a credential: without a committed `MemberAdded` its holder is
    /// refused at the allowlist.
    pub(super) fn ticket(&self) -> Result<TicketIssued, Error> {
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

        Ok(TicketIssued {
            ticket: ticket.to_string(),
            group,
        })
    }

    /// `group.members` — the membership as this node has it.
    pub(super) async fn members(&self) -> Result<Members, Error> {
        let added = self.store.added_bytes().await?;
        let membership = self.node.membership();
        let red: HashSet<MemberId> = self
            .suspects_now(&membership)
            .await?
            .into_iter()
            .filter(Suspect::is_red)
            .map(|suspect| suspect.member)
            .collect();
        let settings = membership.settings();
        let members = membership
            .members()
            .map(|record| {
                let member = record.member_id;
                let added = added.get(&member).copied().unwrap_or(0);
                Member {
                    member,
                    name: record.display_name.clone(),
                    pledge_bytes: record.pledge_bytes,
                    required_pledge_bytes: settings.required_pledge(added),
                    core: membership.is_core(&member),
                    coverage: self.coverage.of(&member),
                    red: red.contains(&member),
                }
            })
            .collect();

        Ok(Members {
            group: membership.group_id(),
            changed_at: membership.changed_at(),
            members,
        })
    }

    /// The members with probe failures that count (D12); none before the
    /// catalogue opens, which is a moment after the group is known.
    async fn suspects_now(&self, membership: &MembershipState) -> Result<Vec<Suspect>, Error> {
        let failures = match self.catalogue.probe_failures().await {
            Ok(failures) => failures,
            Err(SyncError::NoGroupYet) => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        Ok(suspects(failures, membership, SystemTime::now()))
    }

    /// `group.suspects` — the members with probe failures that count, the
    /// most probers first (D12), each with every prober's latest failure.
    pub(super) async fn suspects(&self) -> Result<Suspects, Error> {
        let membership = self.node.membership();
        let name = |member: &MemberId| {
            membership
                .member(member)
                .map(|record| record.display_name.clone())
        };
        let mut listed = Vec::new();
        for suspect in self.suspects_now(&membership).await? {
            let mut failures = Vec::with_capacity(suspect.failures.len());
            for recorded in &suspect.failures {
                let title = self
                    .store
                    .item(recorded.item)
                    .await?
                    .and_then(|stored| stored.item.title);
                failures.push(FailedProbe {
                    prober: recorded.prober,
                    prober_name: name(&recorded.prober),
                    item: recorded.item,
                    title,
                    blob: recorded.failure.blob,
                    chunk: recorded.failure.chunk,
                    in_a_row: recorded.failure.in_a_row,
                    written: recorded.written,
                });
            }
            listed.push(SuspectMember {
                member: suspect.member,
                name: name(&suspect.member),
                red: suspect.is_red(),
                failures,
            });
        }
        Ok(Suspects { suspects: listed })
    }

    /// `group.check` — probes a member now, from this node (D12's check now):
    /// `outcome` is `passed`, `failed`, `unreachable`, or null with nothing
    /// of it to probe.
    pub(super) async fn check(&self, params: Check) -> Result<Checked, Error> {
        Ok(Checked {
            outcome: self.probes.check(params.member).await?,
        })
    }

    /// `group.pending` — the changes waiting for approvals (§4.4 step 2).
    ///
    /// `needed` and `approvals` are both measured against the core group as it
    /// is now, as the fold will when the next approval lands, so either can
    /// change while a proposal waits.
    pub(super) fn pending(&self) -> Pending {
        let membership = self.node.membership();
        let me = self.node.id();
        let pending = membership
            .pending()
            .map(|(proposal, entry)| {
                let approvals: Vec<_> = membership.approvals_counting(entry).collect();
                PendingProposal {
                    proposal,
                    proposer: entry.proposer(),
                    what: describe(entry.event(), &membership),
                    approved_by_you: approvals.contains(&me),
                    approvals,
                    needed: membership.approvals_needed(entry.event()),
                    expires_after_changes: membership.expires_after(proposal),
                }
            })
            .collect();

        Pending {
            changed_at: membership.changed_at(),
            pending,
        }
    }

    /// `group.approve` — agree to a pending proposal (§4.4 step 2).
    ///
    /// **Answers about the proposal, not about the approval**, which always
    /// applies.
    ///
    /// A repeat is committed, not refused, as `MembershipState::approve` says,
    /// but answered with `already_approved`, read before committing since
    /// afterwards the two cases look the same.
    pub(super) async fn approve(&self, params: Proposal) -> Result<Approved, Error> {
        let me = self.node.id();
        let membership = self.node.membership();
        let already_approved = membership
            .pending()
            .find(|(index, _)| *index == params.proposal)
            .is_some_and(|(_, entry)| membership.approvals_counting(entry).any(|a| a == me));

        self.commit(MembershipEvent::Approved {
            proposal: params.proposal,
        })
        .await?;
        Ok(Approved {
            outcome: self.outcome(params.proposal),
            already_approved,
        })
    }

    /// `group.raise_protocol` — propose raising the group one protocol up
    /// (5d-7), which a majority of the core decides.
    ///
    /// Refused here, before anything is proposed, while a core member does not
    /// speak it: the fold would refuse it too, and a refused proposal is still
    /// an entry in the log.
    pub(super) async fn raise_protocol(&self) -> Result<ProtocolRaise, Error> {
        let membership = self.node.membership();
        let to = membership.protocol() + 1;
        if let Some(member) = membership.core_not_speaking(to).next() {
            let refused = ConsensusError::CoreLacksProtocol {
                member,
                protocol: to,
            };
            return Err(refused.into());
        }
        Ok(ProtocolRaise {
            outcome: self.propose(MembershipEvent::ProtocolRaised { to }).await?,
            to,
        })
    }

    /// `group.withdraw` — take back a proposal of your own.
    ///
    /// No member parameter, for the same reason `group.pledge_set` has none:
    /// only the proposer may withdraw, so accepting one would only produce
    /// proposals the group refuses.
    pub(super) async fn withdraw(&self, params: Proposal) -> Result<Withdrawal, Error> {
        self.commit(MembershipEvent::Withdrawn {
            proposal: params.proposal,
        })
        .await?;
        // Not `outcome`: a withdrawn proposal is not pending, and reporting
        // that as "applied" would say the change had taken effect when the
        // point of withdrawing was that it will not.
        Ok(Withdrawal {
            changed_at: self.node.membership().changed_at(),
            proposal: params.proposal,
            withdrawn: true,
        })
    }

    /// `group.propose_add` — admit a member (§4.3).
    pub(super) async fn propose_add(&self, params: ProposeAdd) -> Result<ProposalOutcome, Error> {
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
    pub(super) async fn propose_expel(&self, params: ProposeExpel) -> Result<Expulsion, Error> {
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
        let outcome = self
            .propose(MembershipEvent::MemberExpelled {
                member,
                reason: reason.clone(),
            })
            .await?;
        Ok(Expulsion { outcome, reason })
    }

    /// `group.propose_core` — move, add or drop one core node (§4.2).
    ///
    /// **The caller names one member, though the event carries the whole core
    /// group.** Built here, the map is read and signed by one node, against the
    /// same `changed_at`, so a change that lands in between refuses the
    /// proposal ([`ConsensusError::StaleProposal`]). A caller sending a whole
    /// map could revert a change it had not seen.
    ///
    /// An address given replaces what the log holds: a node that moved is not
    /// at both. Removal is a demotion; they stay a member.
    ///
    /// [`ConsensusError::StaleProposal`]: distlib_consensus::ConsensusError::StaleProposal
    pub(super) async fn propose_core(&self, params: ProposeCore) -> Result<ProposalOutcome, Error> {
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

    /// `group.pledge_set` — set this node's storage pledge. It takes no member,
    /// as a pledge may only be set by its own.
    ///
    /// Refused before proposing when below the group's minimum, and when what
    /// this node added requires more than twice the pledge (D8).
    pub(super) async fn pledge_set(&self, params: PledgeSet) -> Result<PledgeChange, Error> {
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
            .map_err(|error| Error::invalid_params_because(&error))?;
        let requirement = Requirement {
            pledge_bytes: params.bytes,
            ..self
                .requirement(0, &mut *self.unprojected_adds.0.lock().await)
                .await?
        };
        if requirement.standing() == PledgeStanding::FarUnder {
            return Err(Error::invalid_params(requirement.far_under("this pledge")));
        }
        let weight_bytes = self
            .node
            .membership()
            .settings()
            .weight_rule()
            .weight(params.bytes);
        let outcome = self
            .propose(MembershipEvent::PledgeChanged {
                member: self.node.id(),
                pledge_bytes: params.bytes,
            })
            .await?;
        Ok(PledgeChange {
            outcome,
            under_pledged: requirement.under_pledged(),
            weight_bytes,
        })
    }

    /// This node's pledge, and what it would be required to pledge with
    /// `more_bytes` of content added (D8), on top of what the read model
    /// says it added and its `unprojected` adds, those the read model has
    /// now let go of.
    pub(super) async fn requirement(
        &self,
        more_bytes: u64,
        unprojected: &mut BTreeMap<ItemId, u64>,
    ) -> Result<Requirement, Error> {
        let projected = self
            .store
            .projected(unprojected.keys().copied().collect())
            .await?;
        unprojected.retain(|item, _| !projected.contains(item));
        // Read after: an add projected between the two counts twice, which
        // asks too much for a moment rather than too little.
        let me = self.node.id();
        let added = self.store.added_bytes().await?;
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

    /// Commits an event, and reports what became of it: a committed proposal
    /// may be waiting for core approvals rather than in effect.
    async fn propose(&self, event: MembershipEvent) -> Result<ProposalOutcome, Error> {
        let proposal = self.commit(event).await?;
        Ok(self.outcome(proposal))
    }

    /// Commits an event, answering with the log index it was applied at.
    async fn commit(&self, event: MembershipEvent) -> Result<u64, Error> {
        Ok(self.node.propose(event, &self.secret).await?)
    }

    /// Where the proposal at `proposal` now stands, by this node's membership:
    /// it is waiting while that has it pending. `MembershipNode::propose`
    /// returns once the entry is applied here, so the answer is current.
    fn outcome(&self, proposal: u64) -> ProposalOutcome {
        let membership = self.node.membership();
        let waiting = membership
            .pending()
            .find(|(index, _)| *index == proposal)
            .map(|(_, entry)| Approvals {
                approvals: membership.approvals_counting(entry).count(),
                needed: membership.approvals_needed(entry.event()),
            });

        ProposalOutcome {
            changed_at: membership.changed_at(),
            proposal,
            applied: waiting.is_none(),
            waiting,
        }
    }
}

/// A pledge against what it is required to be (D8).
#[derive(Debug, Clone, Copy)]
pub(super) struct Requirement {
    pledge_bytes: u64,
    required_pledge_bytes: u64,
}

impl Requirement {
    pub(super) fn standing(self) -> PledgeStanding {
        PledgeStanding::of(self.pledge_bytes, self.required_pledge_bytes)
    }

    /// Why `what` is refused.
    pub(super) fn far_under(self, what: &str) -> String {
        format!(
            "{what} would require a pledge of {} bytes, more than twice the pledge of {} bytes; \
             a pledge of {} bytes would be enough",
            self.required_pledge_bytes, self.pledge_bytes, self.required_pledge_bytes
        )
    }

    /// The warning for an answer; `None` when the pledge is enough.
    pub(super) fn under_pledged(self) -> Option<UnderPledged> {
        UnderPledged::of(self.pledge_bytes, self.required_pledge_bytes)
    }
}

/// A one-line description of a proposal, for an operator deciding about it.
///
/// A [`MembershipEvent::CoreGroupChanged`] carries the whole core group it
/// wants (P1-23), so it is compared with the core group as it is now, to say
/// who would go: a demotion waits for approval, and that is what an approver
/// has to see.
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

/// What a proposed core group would change, said as changes: every one of them,
/// and a move with its new address, so that nobody agrees to something they
/// were not told.
///
/// Names the whole group when it would change nothing, which only somebody
/// proposing the event directly can do.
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
pub(super) struct ProposeAdd {
    member: MemberId,
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Check {
    member: MemberId,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProposeExpel {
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
/// Tagged, rather than told by whether an address was given: a forgotten field
/// would then demote a voter.
#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "change", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum ProposeCore {
    /// Where to reach `member` once they vote — moving them if they are
    /// already a core node, adding them if they are not.
    Set { member: MemberId, addr: NodeAddr },

    /// Stop counting `member` as a voter. They stay a member.
    Remove { member: MemberId },
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PledgeSet {
    bytes: u64,
}

/// What `group.approve` and `group.withdraw` name: the log index a proposal was
/// made at, which is what `group.pending` reports and what the log itself
/// speaks in.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Proposal {
    proposal: u64,
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use distlib_consensus::{SignedEvent, Timestamp};
    use distlib_core::GroupSettings;
    use iroh::SecretKey;

    use super::*;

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
}
