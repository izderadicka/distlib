//! The group's commands: who is in it, who votes, and what waits for
//! approval.

use std::net::SocketAddr;

use anyhow::{Result, bail};
use distlib_api::answers::{
    Approvals, Approved, Expulsion, Member, Members, Pending, PledgeChange, ProposalOutcome,
    ProtocolRaise, TicketIssued, UnderPledged, Withdrawal,
};
use distlib_core::{GroupId, MemberId, NodeAddr};
use distlib_custody::MemberCoverage;
use serde_json::{Value, json};

use super::{
    Paths, ask,
    names::{MemberNames, display, named},
    stored_membership,
};

/// `distlib admit`
pub async fn admit(paths: &Paths, member: MemberId, name: Option<String>) -> Result<()> {
    let params = match name {
        Some(name) => json!({ "member": member, "name": name }),
        None => json!({ "member": member }),
    };
    let answer: ProposalOutcome = ask(paths, "group.propose_add", params).await?;
    println!("{}", report("admitted", &member.to_string(), &answer));
    Ok(())
}

/// `distlib expel`
pub async fn expel(
    paths: &Paths,
    member: MemberId,
    reason: Option<String>,
    with_evidence: bool,
) -> Result<()> {
    let answer: Expulsion = ask(
        paths,
        "group.propose_expel",
        json!({ "member": member, "reason": reason, "with_evidence": with_evidence }),
    )
    .await?;
    println!(
        "{}",
        report("expelled", &member.to_string(), &answer.outcome)
    );
    if with_evidence {
        println!("reason      {}", answer.reason);
    }
    Ok(())
}

/// What became of a proposal, said plainly.
///
/// The gap this closes: before approvals existed every proposal took effect, so
/// `admitted <member>` was always true. Since 2.2-1 it may be waiting for core
/// members to agree, and a command that printed `admitted` anyway would report
/// something that has not happened — leaving the operator to wonder why the
/// person they admitted still cannot connect.
fn report(done: &str, subject: &str, outcome: &ProposalOutcome) -> String {
    // The two counts as they are, not subtracted here: that is how a display
    // comes to say "waiting for 0 more".
    let Some(Approvals { approvals, needed }) = outcome.waiting else {
        return format!("{done:<12}{subject}");
    };
    format!(
        "proposed    {subject}\n            waiting for core approval — {approvals} of {needed} so \
         far\n            a core member approves it with `distlib approve {}`",
        outcome.proposal
    )
}

/// `distlib pending`
pub async fn pending(paths: &Paths) -> Result<()> {
    let answer: Pending = ask(paths, "group.pending", Value::Null).await?;
    if answer.pending.is_empty() {
        println!("nothing is waiting for approval");
        return Ok(());
    }

    let names = MemberNames::of(ask(paths, "group.members", Value::Null).await?);
    for proposal in &answer.pending {
        println!("{:<8}{}", proposal.proposal, proposal.what);
        let yours = if proposal.approved_by_you {
            " (yours among them)"
        } else {
            ""
        };
        println!(
            "        {} of {} approvals{yours}, proposed by {}",
            proposal.approvals.len(),
            proposal.needed,
            names.named(&proposal.proposer)
        );
        // "changes" rather than a time, because that is what it counts: the
        // number sits still while the group is quiet and then moves in a
        // burst.
        println!(
            "        stops waiting after {} more change(s) to the group",
            proposal.expires_after_changes
        );
    }
    println!();
    println!("Approve one with `distlib approve <index>`, or take back your own");
    println!("with `distlib withdraw <index>`.");
    Ok(())
}

/// `distlib approve`
pub async fn approve(paths: &Paths, proposal: u64) -> Result<()> {
    let answer: Approved = ask(paths, "group.approve", json!({ "proposal": proposal })).await?;
    // Reported on the *proposal*, not on the approval. The approval always
    // commits — it is not itself a proposal — so saying "approved" and stopping
    // would tell an operator a change had happened when it may still be one
    // approval short. `group.approve` answers about the proposal for exactly
    // this reason.
    let again = if answer.already_approved {
        " (you had already)"
    } else {
        ""
    };
    match answer.outcome.waiting {
        None => println!("approved    {proposal}{again} — it has taken effect"),
        Some(Approvals { approvals, needed }) => println!(
            "approved    {proposal}{again} — {approvals} of {needed}, still waiting for others"
        ),
    }
    Ok(())
}

/// `distlib withdraw`
pub async fn withdraw(paths: &Paths, proposal: u64) -> Result<()> {
    ask::<Withdrawal>(paths, "group.withdraw", json!({ "proposal": proposal })).await?;
    println!("withdrew    {proposal}");
    Ok(())
}

/// `distlib core set`
///
/// At least one address is required. The alternative — an empty
/// [`NodeAddr`], meaning "reachable by lookup alone" — is a real thing to want
/// under `relay_mode = "default"`, but it is also what a mistyped flag produces,
/// and this command replaces whatever the log held. Silently clearing a core
/// node's only address is the one mistake here that takes the group down, so it
/// has to be asked for some other way than by leaving the arguments off.
pub async fn core_set(
    paths: &Paths,
    member: MemberId,
    addrs: Vec<SocketAddr>,
    relay: Option<String>,
) -> Result<()> {
    if addrs.is_empty() && relay.is_none() {
        bail!(
            "say where {member} is: `distlib core set {member} --addr HOST:PORT` \
             (and/or --relay URL)"
        );
    }

    let addr = NodeAddr {
        relay,
        direct: addrs.iter().copied().collect(),
    };
    let answer: ProposalOutcome = ask(
        paths,
        "group.propose_core",
        json!({ "change": "set", "member": member, "addr": addr }),
    )
    .await?;

    println!(
        "{}",
        report(
            "core set",
            &format!("{member} at {}", where_it_is(&addr)),
            &answer,
        )
    );
    Ok(())
}

/// `distlib core remove`
pub async fn core_remove(paths: &Paths, member: MemberId) -> Result<()> {
    let answer: ProposalOutcome = ask(
        paths,
        "group.propose_core",
        json!({ "change": "remove", "member": member }),
    )
    .await?;

    println!("{}", report("demoted", &member.to_string(), &answer));
    Ok(())
}

/// Where a node is, in as many words as it takes.
///
/// Named for what it renders rather than `describe`, which `distlib-api` uses
/// for the other half of the same event — what a proposal *says*, as against
/// where it puts somebody.
fn where_it_is(addr: &NodeAddr) -> String {
    let mut parts: Vec<String> = addr.direct.iter().map(SocketAddr::to_string).collect();
    parts.extend(addr.relay.iter().map(|relay| format!("via {relay}")));
    parts.join(", ")
}

/// `distlib pledge`
pub async fn pledge(paths: &Paths, bytes: u64) -> Result<()> {
    let answer: PledgeChange = ask(paths, "group.pledge_set", json!({ "bytes": bytes })).await?;
    println!("pledged     {bytes} bytes");
    print_under_pledged(answer.under_pledged);
    if let Some(warning) = weighs_nothing_warning(bytes, answer.weight_bytes) {
        println!("{warning}");
    }
    Ok(())
}

/// The warning for a pledge below one of the group's weight steps: it counts
/// as nothing, so the group places no copies on this node.
fn weighs_nothing_warning(bytes: u64, weight_bytes: u64) -> Option<String> {
    (bytes > 0 && weight_bytes == 0).then(|| {
        "            this pledge weighs nothing: it is below the group's weight_step_bytes \
         (`distlib status` shows it), so this node keeps no copies for the group"
            .to_owned()
    })
}

/// `distlib raise-protocol`
pub async fn raise_protocol(paths: &Paths) -> Result<()> {
    let answer: ProtocolRaise = ask(paths, "group.raise_protocol", Value::Null).await?;
    let subject = format!("the group protocol to {}", answer.to);
    println!("{}", report("raised", &subject, &answer.outcome));
    Ok(())
}

/// The warning an add or a pledge answers with when this node pledges less
/// than what it added requires (phase 5's D8); nothing when it is enough.
pub(super) fn print_under_pledged(under_pledged: Option<UnderPledged>) {
    if let Some(under_pledged) = under_pledged {
        println!("{}", under_pledged_warning(under_pledged));
    }
}

fn under_pledged_warning(under_pledged: UnderPledged) -> String {
    let UnderPledged {
        pledge_bytes: pledge,
        required_pledge_bytes: required,
        refused_above_bytes: refused_above,
    } = under_pledged;
    format!(
        "WARNING     under-pledged: done even so, but this node pledges {pledge} bytes and \
         what it added requires {required}; adds that would require more than \
         {refused_above} will be refused. Raise it with `distlib pledge {required}`"
    )
}

/// `distlib ticket`
pub async fn ticket(paths: &Paths) -> Result<()> {
    let answer: TicketIssued = ask(paths, "group.ticket", Value::Null).await?;
    println!("{}", answer.ticket);
    println!();
    println!("Send this to somebody you have already admitted with `distlib admit`.");
    println!("It says where the group is, not who may join it — until their");
    println!("`MemberAdded` is committed, a ticket gets them nowhere.");
    Ok(())
}

/// `distlib members`
pub async fn members(paths: &Paths) -> Result<()> {
    // The running node first, its database second. Only one of the two can
    // answer at a time — the node holds the database exclusively — so this
    // works whether or not it is up, which is the whole point of asking twice.
    let listing = match ask::<Members>(paths, "group.members", Value::Null).await {
        Ok(answer) => Listing::from(answer),
        Err(error) => {
            tracing::debug!(?error, "the api did not answer; reading the database");
            stored_members(paths)?
        }
    };

    let Some(group) = &listing.group else {
        println!("no group yet — found one with `distlib run --found-group`");
        return Ok(());
    };
    println!("group       {group}");
    println!(
        "members     {} ({} core)",
        listing.members.len(),
        listing.members.iter().filter(|member| member.core).count()
    );
    for member in &listing.members {
        println!("{}", member_line(member));
    }
    Ok(())
}

/// A membership, however it was obtained.
#[derive(Default)]
struct Listing {
    group: Option<GroupId>,
    members: Vec<Listed>,
}

struct Listed {
    name: String,
    core: bool,
    /// Only a running node works it out.
    coverage: Option<MemberCoverage>,
    /// Failed by at least two probers (D12). Only a running node knows.
    red: bool,
}

impl From<Members> for Listing {
    fn from(answer: Members) -> Self {
        Self {
            group: answer.group,
            members: answer.members.iter().map(Listed::from).collect(),
        }
    }
}

impl From<&Member> for Listed {
    fn from(member: &Member) -> Self {
        Self {
            name: named(&member.member.to_string(), &member.name),
            core: member.core,
            coverage: member.coverage,
            red: member.red,
        }
    }
}

/// The membership as this node's database has it.
fn stored_members(paths: &Paths) -> Result<Listing> {
    let membership = stored_membership(paths)?.unwrap_or_default();
    Ok(Listing {
        group: membership.group_id(),
        members: membership
            .members()
            .map(|member| Listed {
                name: display(member),
                core: membership.is_core(&member.member_id),
                coverage: None,
                red: false,
            })
            .collect(),
    })
}

/// One member's line in `distlib members`.
fn member_line(member: &Listed) -> String {
    format!(
        "  {}{}{}{}",
        member.name,
        if member.core { "  core" } else { "" },
        coverage_clause(member.coverage),
        if member.red {
            "  red: failed probes by two or more members"
        } else {
            ""
        }
    )
}

/// A member's coverage (D10) as a clause: none while it is not judged or
/// has nothing to hold of what this node holds.
fn coverage_clause(coverage: Option<MemberCoverage>) -> String {
    coverage
        .filter(|coverage| coverage.expected > 0)
        .map(
            |MemberCoverage {
                 expected,
                 announced,
             }| { format!("  coverage {announced} of {expected}") },
        )
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use distlib_core::DataDir;

    use super::*;
    use crate::commands::names::tests::{an_id, member};

    #[test]
    fn an_under_pledged_answer_warns_with_the_pledge_needed() {
        let warning = under_pledged_warning(UnderPledged {
            pledge_bytes: 100,
            required_pledge_bytes: 120,
            refused_above_bytes: 200,
        });
        assert!(warning.contains("done even so"), "{warning}");
        assert!(warning.contains("pledges 100 bytes"), "{warning}");
        assert!(
            warning.contains("more than 200 will be refused"),
            "{warning}"
        );
        assert!(warning.contains("`distlib pledge 120`"), "{warning}");
    }

    #[test]
    fn a_pledge_that_weighs_nothing_warns_and_one_that_weighs_or_withdraws_does_not() {
        let warning = weighs_nothing_warning(5, 0).expect("a pledge weighing nothing warns");
        assert!(warning.contains("weighs nothing"), "{warning}");
        assert!(warning.contains("weight_step_bytes"), "{warning}");
        assert_eq!(weighs_nothing_warning(5, 5), None);
        assert_eq!(weighs_nothing_warning(0, 0), None);
    }

    #[test]
    fn a_live_member_carries_its_coverage_when_judged() {
        let carol = an_id(3);
        let line = |name: &str, coverage, red| {
            member_line(&Listed::from(&Member {
                coverage,
                red,
                ..member(carol, name)
            }))
        };
        let coverage = MemberCoverage {
            expected: 4,
            announced: 3,
        };
        assert_eq!(
            line("carol", Some(coverage), false),
            format!("  carol ({carol})  coverage 3 of 4")
        );
        assert_eq!(line("", None, false), format!("  {carol}"));
        assert_eq!(
            line("", None, true),
            format!("  {carol}  red: failed probes by two or more members")
        );
    }

    #[test]
    fn coverage_is_a_clause_only_when_there_is_something_to_cover() {
        let coverage = |expected, announced| {
            Some(MemberCoverage {
                expected,
                announced,
            })
        };
        assert_eq!(coverage_clause(coverage(4, 3)), "  coverage 3 of 4");
        assert_eq!(coverage_clause(coverage(4, 4)), "  coverage 4 of 4");
        assert_eq!(coverage_clause(coverage(0, 0)), "");
        assert_eq!(coverage_clause(None), "");
    }

    /// The line this whole sub-phase exists for.
    ///
    /// Before approvals every proposal took effect, so `admitted <member>` was
    /// always true. It is a string rather than a `println!` so that this can
    /// check it: the operator reads this and nothing else, and a wrong word
    /// here is the failure — somebody wondering why the person they admitted
    /// still cannot connect.
    #[tokio::test]
    async fn core_set_refuses_to_record_nowhere() {
        // The one mistake here that takes a group down. An empty `NodeAddr`
        // means "reachable by lookup alone", which is a real thing to want with
        // relays on — and is also what a mistyped flag produces, against a
        // command that replaces whatever the log held. So it has to be asked for
        // some other way than by leaving the arguments off.
        //
        // Refused before anything is dialled, which is what lets this be a unit
        // test: there is no node here to ask.
        let paths = Paths {
            config_file: PathBuf::from("/nonexistent/config.toml"),
            data_dir: DataDir::new("/nonexistent"),
        };

        let refused = core_set(&paths, an_id(7), vec![], None)
            .await
            .expect_err("an address is required");
        let said = refused.to_string();
        assert!(
            said.contains("--addr"),
            "the refusal has to name the way out; got: {said}"
        );
    }

    #[test]
    fn an_address_is_rendered_as_somewhere_you_could_go() {
        // What `distlib core set` echoes back, and what `manual-check.md` reads
        // to confirm the right port went in.
        let addr = NodeAddr {
            relay: Some("https://relay.example".to_owned()),
            direct: ["127.0.0.1:11204".parse().expect("a literal address")]
                .into_iter()
                .collect(),
        };
        assert_eq!(
            where_it_is(&addr),
            "127.0.0.1:11204, via https://relay.example"
        );
    }

    fn outcome(proposal: u64, waiting: Option<(usize, usize)>) -> ProposalOutcome {
        ProposalOutcome {
            changed_at: 0,
            proposal,
            applied: waiting.is_none(),
            waiting: waiting.map(|(approvals, needed)| Approvals { approvals, needed }),
        }
    }

    #[test]
    fn a_proposal_that_took_effect_reads_differently_from_one_that_is_waiting() {
        let applied = report("admitted", "alice", &outcome(12, None));
        assert_eq!(applied, "admitted    alice");

        let waiting = report("admitted", "alice", &outcome(12, Some((1, 3))));
        assert!(
            !waiting.contains("admitted"),
            "it has not been admitted: {waiting}"
        );
        assert!(waiting.contains("waiting for core approval"), "{waiting}");
        assert!(waiting.contains("1 of 3"), "{waiting}");
        assert!(
            waiting.contains("distlib approve 12"),
            "the next step has to name the proposal: {waiting}"
        );
    }

    /// Two numbers that contradict each other must still print something true.
    ///
    /// They should not arrive — the API counts only approvals that still count
    /// toward the threshold, and a proposal with enough of those is not pending
    /// — but this line is the one an operator acts on, and an earlier draft
    /// subtracted them here and printed "waiting for 0 more" on exactly this
    /// input, which reads as a broken group rather than a display doing
    /// arithmetic it had no business doing.
    #[test]
    fn a_waiting_line_states_the_counts_rather_than_deriving_one() {
        let waiting = report("expelled", "bob", &outcome(3, Some((5, 2))));
        assert!(!waiting.contains("waiting for 0"), "{waiting}");
        assert!(waiting.contains("5 of 2"), "{waiting}");
    }
}
