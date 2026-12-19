//! A group whose allowlist comes from the log rather than from configuration.
//!
//! This is the Phase 1 claim end to end: found a group, admit a member, expel
//! one, and watch what each node will talk to follow the committed log without
//! anybody editing a config file.

#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point
#![allow(clippy::too_many_lines)] // a test is a scenario, read top to bottom
#![allow(clippy::result_large_err)] // openraft's error types, in its own signatures

use std::time::Duration;

use std::net::{Ipv4Addr, SocketAddr};

use distlib_consensus::{
    ConsensusError, FIRST_PROTOCOL, Failure, MemberProfile, MemberlogClient, MembershipEvent,
    MembershipState, PROTOCOL_MAX, ProposeError, SignedEvent, Timestamp, UpgradeRequired,
    announce_protocol_support, node::NodeError,
};
use distlib_core::{GroupSettings, MemberId, NodeAddr, RawMemberId};
use distlib_net::{AddressBook, Directory};
use iroh::{
    Endpoint, SecretKey,
    endpoint::{Connection, RelayMode, presets},
    protocol::{AcceptError, ProtocolHandler, Router},
};

mod common;
use common::{Peer, pending_on, until, wait_for};
// Only the slow lane waits this long, and importing them unconditionally is a
// warning in every `--no-default-features` build.
#[cfg(feature = "slow-tests")]
use common::{PATIENTLY, until_upto, wait_for_upto};

/// A pledge the group's minimum allows.
const PLEDGE: u64 = 500_000_000_000;

/// The endpoint's ALPN list and the router's handlers are two declarations of
/// the same fact, and only one of them can be derived from the other.
///
/// The endpoint is built before any handler exists — the node needs the
/// endpoint — so `alpns()` has to state the set in advance, and an endpoint
/// that advertises a protocol nothing handles negotiates it and then refuses
/// every stream (P1-11). Now that the caller assembles the router, that drift
/// is one forgotten line away in a crate that no longer sees the list.
///
/// Compared as sorted lists rather than as sets, so a duplicate ALPN fails
/// here too: iroh's protocol map is a `BTreeMap`, and a second handler for an
/// ALPN silently replaces the first.
#[tokio::test]
async fn a_node_serves_exactly_the_protocols_its_endpoint_advertises() {
    let peer = Peer::start(SecretKey::generate(), vec![]).await;

    let mut served: Vec<String> = peer
        .node
        .protocols()
        .into_iter()
        .map(|(alpn, _)| String::from_utf8_lossy(&alpn).into_owned())
        .collect();
    let mut advertised: Vec<String> = distlib_consensus::alpns()
        .into_iter()
        .map(|alpn| String::from_utf8_lossy(&alpn).into_owned())
        .collect();
    served.sort();
    advertised.sort();

    assert_eq!(
        served, advertised,
        "what the router is given must be what the endpoint offers"
    );
    peer.shutdown().await;
}

#[tokio::test]
async fn a_founded_group_derives_its_membership_from_the_log() {
    let founder = Peer::start(SecretKey::generate(), vec![]).await;

    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();

    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    let membership = founder.node.membership();
    assert!(membership.is_member(&founder.id));
    assert!(
        membership.is_core(&founder.id),
        "founders are the initial voters"
    );
    founder.shutdown().await;
}

#[tokio::test]
async fn admitting_a_member_reaches_every_node() {
    // Two core nodes, each seeded with the other so they can replicate at all.
    let one = SecretKey::generate();
    let two = SecretKey::generate();
    let (one_id, two_id) = (MemberId::from(one.public()), MemberId::from(two.public()));

    let first = Peer::start(one, vec![two_id]).await;
    let second = Peer::start(two, vec![one_id]).await;

    first
        .node
        .init_group(
            vec![
                (first.profile("first"), first.addr.clone()),
                (second.profile("second"), second.addr.clone()),
            ],
            Default::default(),
            &first.secret,
        )
        .await
        .unwrap();

    wait_for(&second, "the founding event to replicate", |membership| {
        membership.group_id().is_some()
    })
    .await;

    // A third member, admitted through the log rather than a config file.
    let newcomer = MemberId::from(SecretKey::generate().public());
    first
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: newcomer,
                    display_name: "newcomer".to_owned(),
                },
            },
            &first.secret,
        )
        .await
        .unwrap();

    for peer in [&first, &second] {
        wait_for(peer, "the new member to reach every node", |membership| {
            membership.is_member(&newcomer)
        })
        .await;
    }

    first.shutdown().await;
    second.shutdown().await;
}

#[tokio::test]
async fn the_bootstrap_seed_survives_until_a_group_exists() {
    // The circular-start problem, pinned. Core nodes cannot replicate the
    // founding entry without connecting to each other, and cannot connect
    // without an allowlist — so an unfounded node must keep the seed rather
    // than adopt the log's empty membership.
    let peer = SecretKey::generate();
    let seeded = MemberId::from(SecretKey::generate().public());
    let node = Peer::start(peer, vec![seeded]).await;

    // Long enough for the follow task to have run and, if it were wrong,
    // overwritten the seed with the log's empty set.
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert!(
        node.node.membership().group_id().is_none(),
        "no group has been founded, so the log says nothing about membership"
    );
    assert!(
        node.hooks.allowlist().is_allowed(&seeded),
        "the seed must still be enforced; without it core nodes could never \
         reach each other to replicate the founding entry"
    );
    node.shutdown().await;
}

#[tokio::test]
async fn founding_replaces_the_seed_with_the_log() {
    // The other half of the rule. Once `GroupFounded` is applied the log is
    // authoritative, so a member who was only ever in the seed stops being
    // admitted — otherwise a stale config would keep granting access forever.
    let founder_key = SecretKey::generate();
    let stale = MemberId::from(SecretKey::generate().public());
    let founder = Peer::start(founder_key, vec![stale]).await;

    assert!(
        founder.hooks.allowlist().is_allowed(&stale),
        "seeded before founding"
    );

    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();

    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    // The bridge publishes on the next change; give it a moment to land.
    tokio::time::timeout(Duration::from_secs(5), async {
        while founder.hooks.allowlist().is_allowed(&stale) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("a member only ever in the seed must stop being admitted once the log speaks");

    assert!(founder.hooks.allowlist().is_allowed(&founder.id));
    founder.shutdown().await;
}

#[tokio::test]
async fn a_follower_can_propose() {
    // §4.3 has a member submit a proposal to *any* core node, and most core
    // nodes are not the leader: one admitted to the core group later is a
    // follower, and so is a node that restarted while somebody else held the
    // term. Only the leader can commit, so a follower has to hand it on.
    let one = SecretKey::generate();
    let two = SecretKey::generate();
    let (one_id, two_id) = (MemberId::from(one.public()), MemberId::from(two.public()));

    let first = Peer::start(one, vec![two_id]).await;
    let second = Peer::start(two, vec![one_id]).await;

    // `first` founds, so `first` is the leader and `second` is not.
    first
        .node
        .init_group(
            vec![
                (first.profile("first"), first.addr.clone()),
                (second.profile("second"), second.addr.clone()),
            ],
            Default::default(),
            &first.secret,
        )
        .await
        .unwrap();
    wait_for(&second, "the founding event to replicate", |membership| {
        membership.group_id().is_some()
    })
    .await;

    assert_ne!(
        second
            .node
            .raft()
            .unwrap()
            .metrics()
            .borrow()
            .current_leader,
        Some(distlib_core::RawMemberId::from(second.id)),
        "this test is only meaningful while `second` is a follower"
    );

    // The follower proposes. Without forwarding this fails with
    // ForwardToLeader and the group can never be grown by anyone but its
    // founder.
    let newcomer = MemberId::from(SecretKey::generate().public());
    second
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: newcomer,
                    display_name: "admitted by a follower".to_owned(),
                },
            },
            &second.secret,
        )
        .await
        .expect("a follower must be able to propose");

    for peer in [&first, &second] {
        wait_for(peer, "the proposal to reach every node", |membership| {
            membership.is_member(&newcomer)
        })
        .await;
    }

    first.shutdown().await;
    second.shutdown().await;
}

#[tokio::test]
async fn a_proposal_the_rules_refuse_is_reported_as_refused() {
    // Committing and applying are different things. A committed event whose
    // rules do not hold is skipped rather than fatal, so returning Ok on the
    // strength of the commit would tell a caller their change took effect when
    // the membership never moved.
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    // Expelling somebody who is not a member: it commits, and every state
    // machine refuses it.
    let stranger = MemberId::from(SecretKey::generate().public());
    let error = founder
        .node
        .propose(
            MembershipEvent::MemberExpelled {
                member: stranger,
                reason: "never joined".to_owned(),
            },
            &founder.secret,
        )
        .await
        .expect_err("a refused event must not be reported as success");

    assert!(
        format!("{error}").contains(&stranger.to_string()),
        "the caller should learn which member was not found; got {error}"
    );
    assert!(founder.node.membership().is_member(&founder.id));
    founder.shutdown().await;
}

#[tokio::test]
async fn three_founders_converge_on_one_group() {
    // The shape people actually start with: a few friends who all want a say
    // from the beginning. Worth its own test because quorum stops being trivial
    // here — with three voters the founder needs one of the other two to grant
    // its vote before it can commit anything, where with one it needed nobody.
    let keys: Vec<SecretKey> = (0..3).map(|_| SecretKey::generate()).collect();
    let ids: Vec<MemberId> = keys
        .iter()
        .map(|key| MemberId::from(key.public()))
        .collect();

    let mut peers = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let others = ids
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != index)
            .map(|(_, id)| *id)
            .collect();
        peers.push(Peer::start(key.clone(), others).await);
    }

    let founders = peers
        .iter()
        .enumerate()
        .map(|(index, peer)| (peer.profile(&format!("founder-{index}")), peer.addr.clone()))
        .collect();
    peers[0]
        .node
        .init_group(founders, Default::default(), &peers[0].secret)
        .await
        .unwrap();

    for peer in &peers {
        wait_for(
            peer,
            "the founding event to reach every founder",
            |membership| membership.group_id().is_some(),
        )
        .await;
    }

    let group = peers[0].node.membership().group_id();
    for peer in &peers {
        let membership = peer.node.membership();
        assert_eq!(membership.group_id(), group, "one group, not three");
        assert_eq!(membership.core().len(), 3, "all three founders are voters");
        for id in &ids {
            assert!(membership.is_member(id));
        }
    }

    for peer in peers {
        peer.shutdown().await;
    }
}

/// Three founders, all voters, with the group founded and settled.
async fn a_founded_trio() -> Vec<Peer> {
    let keys: Vec<SecretKey> = (0..3).map(|_| SecretKey::generate()).collect();
    let ids: Vec<MemberId> = keys
        .iter()
        .map(|key| MemberId::from(key.public()))
        .collect();

    let mut peers = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let others = ids
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != index)
            .map(|(_, id)| *id)
            .collect();
        peers.push(Peer::start(key.clone(), others).await);
    }

    let founders = peers
        .iter()
        .enumerate()
        .map(|(index, peer)| (peer.profile(&format!("founder-{index}")), peer.addr.clone()))
        .collect();
    peers[0]
        .node
        .init_group(founders, Default::default(), &peers[0].secret)
        .await
        .unwrap();
    for peer in &peers {
        wait_for(peer, "the group to be founded", |m| m.group_id().is_some()).await;
    }
    peers
}

/// What openraft — not the projection — currently holds for `peer`.
///
/// The distinction is the whole point of these two tests: the projection is
/// what the log says, and openraft's membership is what consensus actually
/// uses. P1-23 was that the second never moved.
fn raft_voters(peer: &Peer) -> Vec<(MemberId, NodeAddr)> {
    let raft = peer.node.raft().expect("a voter has a raft");
    let metrics = raft.server_metrics();
    let membership = metrics.borrow().membership_config.clone();
    let voters: Vec<_> = membership.voter_ids().collect();
    membership
        .nodes()
        .filter(|(id, _)| voters.contains(id))
        .map(|(id, addr)| {
            (
                MemberId::try_from(*id).expect("a voter id is a member id"),
                addr.clone(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_core_node_that_moves_is_dialled_at_its_new_address() {
    // P1-23, the half that bites first: `raft.initialize` writes the voter map
    // once and nothing rewrote it, so with `relay_mode = "disabled"` a core node
    // that changed IP or port was out of its own group for good. Machines get
    // renumbered far more often than founders get replaced.
    let peers = a_founded_trio().await;

    // A second address for the third node, keeping the one that works — the
    // realistic shape of a machine gaining an interface, and it leaves the
    // cluster able to carry on while the change commits.
    let mut moved = peers[2].addr.clone();
    moved
        .direct
        .insert(SocketAddr::from((Ipv4Addr::LOCALHOST, 11299)));

    let core: Vec<(MemberId, NodeAddr)> = peers
        .iter()
        .map(|peer| {
            if peer.id == peers[2].id {
                (peer.id, moved.clone())
            } else {
                (peer.id, peer.addr.clone())
            }
        })
        .collect();

    peers[0]
        .node
        .propose(MembershipEvent::CoreGroupChanged { core }, &peers[0].secret)
        .await
        .unwrap();

    // The projection is what the log says; openraft's membership is what
    // consensus dials. Before this, only the first of the two ever moved.
    //
    // Every voter, not just the leader. Only the leader can *submit* a
    // membership change — it is a write — but openraft carries it as log
    // entries, so the others receive it by ordinary replication rather than by
    // doing anything themselves. That is the whole reason the reconciliation
    // loop does nothing on a non-leader, so it is worth a test rather than a
    // comment.
    for peer in &peers {
        until("every voter's raft to be told the new address", || {
            raft_voters(peer).contains(&(peers[2].id, moved.clone()))
        })
        .await;
    }

    for peer in &peers {
        wait_for(peer, "every node to record the new address", |m| {
            m.core().get(&peers[2].id) == Some(&moved)
        })
        .await;
    }

    for peer in peers {
        peer.shutdown().await;
    }
}

#[tokio::test]
async fn a_core_node_the_log_drops_stops_voting() {
    // Also the fix for a bug that was quietly there all along: expulsion
    // already removed a member from the projection's core group, and openraft
    // kept counting them as a voter — a vote the group could never collect, so
    // expelling core members silently ate the fault tolerance they provided.
    let peers = a_founded_trio().await;
    assert_eq!(raft_voters(&peers[0]).len(), 3, "all three founders vote");

    peers[0]
        .node
        .propose(
            MembershipEvent::MemberExpelled {
                member: peers[2].id,
                reason: "went away".to_owned(),
            },
            &peers[0].secret,
        )
        .await
        .unwrap();

    // Removing a voter takes a majority of the voters (§4.4), so one core node
    // saying so is not enough — and this is the first place that rule meets
    // real consensus rather than a folded log. The second approval comes from
    // the other survivor; the third node is the one being removed and could not
    // approve it anyway.
    //
    // Waited for on the node about to approve, not read off the proposer: an
    // approval names a log index, and signing one against a membership this
    // node has not applied yet is the race that has broken tests here before.
    let proposal = pending_on(&peers[1], "the expulsion to be pending on the second voter").await;
    assert_eq!(
        raft_voters(&peers[0]).len(),
        3,
        "one core node's word must not remove a voter"
    );
    peers[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[1].secret)
        .await
        .unwrap();

    // Both survivors, for the same reason: the change replicates, it is not
    // re-derived independently. The expelled node is not asked — the group has
    // stopped talking to it, which is the point of expelling it.
    for peer in &peers[..2] {
        until(
            "every surviving voter to stop counting the expelled node",
            || {
                let voters = raft_voters(peer);
                voters.len() == 2 && !voters.iter().any(|(member, _)| *member == peers[2].id)
            },
        )
        .await;
    }

    for peer in peers {
        peer.shutdown().await;
    }
}

/// MEM-06: free text on a proposal is bounded, at both doors into the log.
///
/// The limit itself is `mem_06_free_text_on_a_proposal_is_bounded` in
/// `tests/proof_issues.rs`; this is the wiring. Two doors, because there are
/// two ways an entry gets proposed and only one of them is this node's own
/// caller: `MembershipNode::propose`, and a peer forwarding an already-signed
/// event over `distlib/memberlog/0`. The second is the one a check in the API
/// layer would have missed.
#[tokio::test]
async fn an_over_long_name_is_refused_at_both_doors_into_the_log() {
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    let newcomer = MemberId::from(SecretKey::generate().public());
    let oversized = MembershipEvent::MemberAdded {
        member: MemberProfile {
            member_id: newcomer,
            display_name: "x".repeat(distlib_consensus::MAX_DISPLAY_NAME + 1),
        },
    };

    // Door one: proposed here. Refused before it is signed, so nothing of it
    // reaches the log at all.
    let refused = founder
        .node
        .propose(oversized.clone(), &founder.secret)
        .await
        .expect_err("an over-long display name must not commit");
    assert!(
        refused.to_string().contains("display_name"),
        "unexpected refusal: {refused}"
    );

    // Door two: signed elsewhere and forwarded. A member with no Raft of its
    // own hands the event to a core node, which is the path a check in the
    // API layer would never see.
    let bystander_key = SecretKey::generate();
    let bystander_id = MemberId::from(bystander_key.public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: bystander_id,
                    display_name: "bystander".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();
    let bystander = Peer::start(bystander_key, vec![founder.id]).await;
    let founder_addr = NodeAddr {
        relay: None,
        direct: founder.addr.direct.clone(),
    };

    let signed = distlib_consensus::SignedEvent::sign(
        &bystander.secret,
        oversized,
        distlib_consensus::Timestamp::now(),
        founder.node.membership().changed_at(),
    )
    .unwrap();

    let refused = distlib_consensus::MemberlogClient::new(
        bystander.node.endpoint().clone(),
        bystander.node.connections().clone(),
        distlib_net::AddressBook::default(),
        distlib_net::Directory::default(),
    )
    .propose(founder.id, &founder_addr, signed)
    .await
    .expect_err("a forwarded proposal is held to the same limit");
    assert!(
        refused.to_string().contains("display_name"),
        "unexpected refusal: {refused}"
    );

    assert!(
        !founder.node.membership().is_member(&newcomer),
        "and neither door let it through"
    );

    bystander.shutdown().await;
    founder.shutdown().await;
}

// Waits out a real timer rather than doing work, so it belongs in the slow
// lane — see the carried item C10.
#[cfg(feature = "slow-tests")]
/// MEM-04: a core node the log demotes gives up its seat and starts following.
///
/// Before this it kept the Raft, went on answering `distlib/raft/0` to anyone
/// who would still speak it, and — the part that actually hurt — never started
/// a follow loop, so it froze at the membership it held and went on enforcing
/// that allowlist for as long as the process lived.
///
/// The slow half of the claim, that it then catches up on changes made after
/// it stood down, is `a_demoted_node_catches_up_on_what_it_missed` below; that
/// its follow cursor starts from what it had applied rather than from zero is
/// `mem_04_a_demoted_node_follows_on_from_what_it_applied` in
/// `tests/proof_issues.rs`, because nothing visible from out here tells the
/// two apart — a cursor left at zero re-fetches the log and converges anyway.
#[tokio::test]
async fn a_core_node_the_log_demotes_stands_down_and_starts_following() {
    let peers = a_founded_trio().await;
    assert!(
        peers[2].node.raft().is_some(),
        "a founder starts out voting"
    );

    // Drop the third founder from the core group, leaving them a member.
    // Changing who votes takes a majority, so the other two both have to say so.
    peers[0]
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: vec![
                    (peers[0].id, peers[0].addr.clone()),
                    (peers[1].id, peers[1].addr.clone()),
                ],
            },
            &peers[0].secret,
        )
        .await
        .unwrap();
    let proposal = pending_on(&peers[1], "the demotion to be pending on the second voter").await;
    peers[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[1].secret)
        .await
        .unwrap();

    wait_for(
        &peers[2],
        "the demoted node to read its own demotion",
        |m| !m.is_core(&peers[2].id),
    )
    .await;
    assert!(
        peers[2].node.membership().is_member(&peers[2].id),
        "demoting is not expelling"
    );

    until("the demoted node to give up its seat", || {
        peers[2].node.raft().is_none()
    })
    .await;
    assert!(!peers[2].node.is_core());

    // And it proposes the way a follower does — forwarded to a core node —
    // rather than through a Raft it no longer has. This is the demotion
    // reaching every path that asks "do I vote", not just the seat.
    peers[2]
        .node
        .propose(
            MembershipEvent::PledgeChanged {
                member: peers[2].id,
                pledge_bytes: PLEDGE,
            },
            &peers[2].secret,
        )
        .await
        .unwrap();
    wait_for(&peers[0], "the demoted node's pledge to commit", |m| {
        m.member(&peers[2].id)
            .is_some_and(|r| r.pledge_bytes == PLEDGE)
    })
    .await;

    for peer in peers {
        peer.shutdown().await;
    }
}

#[tokio::test]
async fn a_demoted_node_restarted_with_a_stale_config_does_not_vote() {
    // Configuration says who votes only until there is a log. A node the log
    // has demoted, restarted with a config that still names it core, must come
    // back as a follower: once seated, only a newer membership can stand it
    // down, and the one it would have sat down on is already the latest.
    let mut peers = a_founded_trio().await;
    peers[0]
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: vec![
                    (peers[0].id, peers[0].addr.clone()),
                    (peers[1].id, peers[1].addr.clone()),
                ],
            },
            &peers[0].secret,
        )
        .await
        .unwrap();
    let proposal = pending_on(&peers[1], "the demotion to be pending on the second voter").await;
    peers[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[1].secret)
        .await
        .unwrap();
    until("the demoted node to give up its seat", || {
        peers[2].node.raft().is_none()
    })
    .await;

    let demoted = peers.pop().unwrap();
    let restarted = demoted.restart(vec![peers[0].id, peers[1].id]).await;

    assert!(
        restarted.node.raft().is_none() && !restarted.node.is_core(),
        "the log, not the stale config, decides that it does not vote"
    );

    restarted.shutdown().await;
    for peer in peers {
        peer.shutdown().await;
    }
}

/// MEM-04's other half: the demoted node keeps up with changes made after it
/// stood down, instead of freezing at the membership it held.
///
/// Slow, and for a reason that is recorded rather than incidental: gossip does
/// not change sides (the phase-2 register), so a demoted node keeps the
/// announcing half it had as a voter and nothing pokes its new follow loop.
/// What it waits on is the idle poll, which is thirty seconds.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_demoted_node_catches_up_on_what_it_missed() {
    let peers = a_founded_trio().await;

    peers[0]
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: vec![
                    (peers[0].id, peers[0].addr.clone()),
                    (peers[1].id, peers[1].addr.clone()),
                ],
            },
            &peers[0].secret,
        )
        .await
        .unwrap();
    let proposal = pending_on(&peers[1], "the demotion to be pending").await;
    peers[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[1].secret)
        .await
        .unwrap();
    until("the demoted node to give up its seat", || {
        peers[2].node.raft().is_none()
    })
    .await;

    // Something the demoted node can only learn by asking: it is not a voter,
    // so nothing replicates to it.
    let newcomer = MemberId::from(SecretKey::generate().public());
    peers[0]
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: newcomer,
                    display_name: "newcomer".to_owned(),
                },
            },
            &peers[0].secret,
        )
        .await
        .unwrap();

    wait_for_upto(
        &peers[2],
        PATIENTLY,
        "the demoted node to fetch a change made after it stood down",
        |m| m.is_member(&newcomer),
    )
    .await;

    for peer in peers {
        peer.shutdown().await;
    }
}

/// C12: a node demoted and then promoted again, in one process, votes again.
///
/// Two ways it used to fail, and this catches both. The role task promoted at
/// most once, so the second promotion was never acted on. And with that fixed
/// alone, the node flapped: `Raft::new` re-applied the log it still held from
/// before its demotion, rebuilt a core group without it, and it stood down as
/// soon as it had sat down. The seating boundary must protect that replay;
/// clearing acknowledged log entries instead races retained-learner cleanup
/// and violates the leader's replication progress (PR #160 CI regression).
///
/// Slow for the reason `a_demoted_node_catches_up_on_what_it_missed` is: the
/// demoted node learns of its promotion by its follow loop's idle poll.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_demoted_node_promoted_again_votes_again() {
    let peers = a_founded_trio().await;
    let trio: Vec<_> = peers
        .iter()
        .map(|peer| (peer.id, peer.addr.clone()))
        .collect();

    peers[0]
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: trio[..2].to_vec(),
            },
            &peers[0].secret,
        )
        .await
        .unwrap();
    let proposal = pending_on(&peers[1], "the demotion to be pending").await;
    peers[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[1].secret)
        .await
        .unwrap();
    until("the demoted node to give up its seat", || {
        peers[2].node.raft().is_none()
    })
    .await;

    peers[0]
        .node
        .propose(
            MembershipEvent::CoreGroupChanged { core: trio.clone() },
            &peers[0].secret,
        )
        .await
        .unwrap();
    let proposal = pending_on(&peers[1], "the promotion to be pending").await;
    peers[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[1].secret)
        .await
        .unwrap();
    until_upto(PATIENTLY, "the node to take its seat again", || {
        peers[2].node.raft().is_some()
    })
    .await;
    // One config of three, not three voters counted. openraft adds a voter
    // through a joint config, `[{0, 1}, {0, 1, 2}]`, whose `voter_ids` is the
    // union — three already — while a commit still needs a majority of the old
    // pair as well. Stopping a voter below in that window leaves nothing able
    // to commit, and the proposal after it waited for ever (macOS and Windows
    // CI, about one local run in six).
    until_upto(PATIENTLY, "openraft to count it a voter again", || {
        peers[0].node.raft().is_some_and(|raft| {
            let metrics = raft.metrics();
            let configs = metrics
                .borrow()
                .membership_config
                .membership()
                .get_joint_config()
                .clone();
            configs.len() == 1 && configs[0].len() == 3
        })
    })
    .await;
    wait_for_upto(&peers[2], PATIENTLY, "it to be caught up", |m| {
        *m == peers[0].node.membership()
    })
    .await;

    // Nothing commits now without it: two of three is the majority. The one
    // stopped is not the leader, so what is measured is its vote rather than
    // how fast an election settles.
    let leader = peers[0]
        .node
        .raft()
        .and_then(|raft| raft.metrics().borrow().current_leader)
        .map(|id| MemberId::try_from(id).expect("a leader id is a member id"));
    let (stays, goes) = if leader == Some(peers[1].id) {
        (&peers[1], &peers[0])
    } else {
        (&peers[0], &peers[1])
    };
    goes.shutdown().await;
    let newcomer = MemberId::from(SecretKey::generate().public());
    stays
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: newcomer,
                    display_name: "newcomer".to_owned(),
                },
            },
            &stays.secret,
        )
        .await
        .unwrap();
    wait_for_upto(&peers[2], PATIENTLY, "a change it had to vote for", |m| {
        m.is_member(&newcomer)
    })
    .await;
    assert!(
        peers[2].node.raft().is_some() && peers[2].node.is_core(),
        "and it is still seated, rather than standing down again"
    );

    stays.shutdown().await;
    peers[2].shutdown().await;
}

#[tokio::test]
async fn a_follower_proposing_a_core_expulsion_needs_a_majority_of_the_core() {
    // §4.4 end to end, and the sub-phase's own acceptance: any member may
    // *submit* a change, and a quorum of core nodes decides it. Before this,
    // one signed proposal from anybody at all removed a voter — so a handful of
    // them shrank the group's ability to commit anything, and a mistyped id in
    // `distlib expel` did it by accident.
    let peers = a_founded_trio().await;

    // A member who does not vote. Admitted by a core node, so that step is one
    // step and this test is about the expulsion rather than the admission.
    let follower_key = SecretKey::generate();
    let follower_id = MemberId::from(follower_key.public());
    peers[0]
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: follower_id,
                    display_name: "the proposer".to_owned(),
                },
            },
            &peers[0].secret,
        )
        .await
        .unwrap();
    let follower = Peer::start_with(
        follower_key,
        peers.iter().map(|peer| peer.id).collect(),
        peers
            .iter()
            .map(|peer| (peer.id, peer.addr.clone()))
            .collect(),
    )
    .await;
    wait_for(&follower, "the log to reach the follower", |m| {
        m.is_member(&follower_id)
    })
    .await;

    // The follower proposes removing a voter. It commits — submitting is open
    // to every member — and decides nothing.
    let proposal = follower
        .node
        .propose(
            MembershipEvent::MemberExpelled {
                member: peers[2].id,
                reason: "proposed by somebody who does not vote".to_owned(),
            },
            &follower.secret,
        )
        .await
        .unwrap();
    // Asked at once, not waited for. `propose` returns once the entry is
    // applied *here*, which is what lets the API say "waiting" rather than
    // finding nothing under the index and calling it done — the follower's own
    // `distlib expel` printed `expelled` for exactly this, found by hand.
    assert!(
        follower
            .node
            .membership()
            .pending()
            .any(|(index, _)| index == proposal),
        "the proposer's own node must already hold its proposal as pending"
    );
    assert_eq!(
        raft_voters(&peers[0]).len(),
        3,
        "a follower's proposal must not remove a voter by itself"
    );

    // One core member agreeing is still not enough: three voters, so it takes
    // two, and the third is the one being removed and gets no say.
    pending_on(&peers[0], "the proposal to reach the first voter").await;
    peers[0]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[0].secret)
        .await
        .unwrap();
    assert!(
        peers[0].node.membership().is_member(&peers[2].id),
        "one of three voters is not a majority"
    );
    assert_eq!(
        peers[0].node.membership().pending().count(),
        1,
        "and the proposal is still waiting"
    );

    // The second decides it, and 2.1-2's reconciliation loop takes the voter
    // out of openraft rather than leaving a vote the group can never collect.
    pending_on(&peers[1], "the proposal to reach the second voter").await;
    peers[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[1].secret)
        .await
        .unwrap();

    for peer in &peers[..2] {
        until("every surviving voter to drop the expelled one", || {
            let voters = raft_voters(peer);
            voters.len() == 2 && !voters.iter().any(|(member, _)| *member == peers[2].id)
        })
        .await;
        // Waited for rather than asserted, and the two waits are on different
        // mechanisms on purpose. openraft puts a membership change into effect
        // when the entry is *appended*, not when it is applied — which is what
        // `server_metrics` reports and what the reconciliation loop relies on —
        // so a node can already be down to two voters while its state machine
        // has yet to apply the approval that caused it. Asserting the
        // projection the instant the voter set moves is reading a second
        // mechanism through the first, which is how this failed about one fast
        // lane run in nine.
        wait_for(peer, "a decided proposal to stop pending", |m| {
            m.pending().count() == 0
        })
        .await;
    }

    follower.shutdown().await;
    for peer in peers {
        peer.shutdown().await;
    }
}

/// A demoted node is the one follower gossip does not wake — it keeps the
/// announcing half it had as a voter — so its follow loop sits out the idle
/// poll. `propose` waits for its own entry to be applied here, and without the
/// nudge it gives its own follow loop that wait is the whole poll, about as
/// long as the bound it waits under: a change that committed, reported as one
/// this node never caught up with.
#[tokio::test]
async fn a_demoted_node_hears_its_own_proposal_at_once() {
    let peers = a_founded_trio().await;
    let pair: Vec<_> = peers[..2]
        .iter()
        .map(|peer| (peer.id, peer.addr.clone()))
        .collect();
    peers[0]
        .node
        .propose(
            MembershipEvent::CoreGroupChanged { core: pair },
            &peers[0].secret,
        )
        .await
        .unwrap();
    let proposal = pending_on(&peers[1], "the demotion to be pending").await;
    peers[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[1].secret)
        .await
        .unwrap();
    until("the demoted node to give up its seat", || {
        peers[2].node.raft().is_none()
    })
    .await;

    let newcomer = MemberId::from(SecretKey::generate().public());
    let proposed = tokio::time::timeout(
        Duration::from_secs(10),
        peers[2].node.propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: newcomer,
                    display_name: "proposed by the demoted".to_owned(),
                },
            },
            &peers[2].secret,
        ),
    )
    .await
    .expect("not the idle poll's thirty seconds");
    let index = proposed.unwrap();
    // Waiting, not applied: it no longer votes, so its own approval does not
    // count. What matters is that it already knows that.
    assert!(
        peers[2]
            .node
            .membership()
            .pending()
            .any(|(pending, _)| pending == index)
    );

    for peer in peers {
        peer.shutdown().await;
    }
}

/// The voter removed is the one leading, which no other test does: they remove
/// whichever voter is not. Here the survivors stop talking to the leader the
/// moment they apply its expulsion, so whatever takes it out of openraft's
/// voters has to happen without its help — and the group has to commit again
/// afterwards. Asked about after the phase 3 manual check.
#[tokio::test]
async fn expelling_the_leader_leaves_a_group_that_still_commits() {
    let peers = a_founded_trio().await;
    let leader = peers[0]
        .node
        .raft()
        .and_then(|raft| raft.metrics().borrow().current_leader)
        .map(|id| MemberId::try_from(id).expect("a leader id is a member id"))
        .expect("a founded group has a leader");
    let (gone, rest): (Vec<_>, Vec<_>) = peers.into_iter().partition(|peer| peer.id == leader);

    // A core member proposing is its own first approval, so it stands at one
    // of the two a trio needs.
    let proposal = rest[0]
        .node
        .propose(
            MembershipEvent::MemberExpelled {
                member: leader,
                reason: "the leader goes".to_owned(),
            },
            &rest[0].secret,
        )
        .await
        .unwrap();
    let membership = rest[0].node.membership();
    let (_, entry) = membership
        .pending()
        .find(|(index, _)| *index == proposal)
        .expect("one approval of two is still waiting");
    assert_eq!(membership.approvals_counting(entry).count(), 1);

    wait_for(&rest[1], "the proposal to reach the other survivor", |m| {
        m.pending().any(|(index, _)| index == proposal)
    })
    .await;
    // Not unwrapped, and that is a known gap rather than a tolerance. The
    // approval is forwarded to the leader, which commits it; this node applies
    // it, finds the leader expelled and closes its connection to it — the one
    // the answer was coming back on. So the change takes effect and the caller
    // may still be told the leader was unreachable. What is pinned is that the
    // group gets past it on its own.
    let _ = rest[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &rest[1].secret)
        .await;

    for peer in &rest {
        until("the survivors to drop the old leader", || {
            let voters = raft_voters(peer);
            voters.len() == 2 && !voters.iter().any(|(member, _)| *member == leader)
        })
        .await;
    }
    until("a survivor to lead", || {
        rest[0]
            .node
            .raft()
            .and_then(|raft| raft.metrics().borrow().current_leader)
            .is_some_and(|id| MemberId::try_from(id).is_ok_and(|id| id != leader))
    })
    .await;

    let newcomer = MemberId::from(SecretKey::generate().public());
    rest[0]
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: newcomer,
                    display_name: "after the leader".to_owned(),
                },
            },
            &rest[0].secret,
        )
        .await
        .unwrap();
    wait_for(&rest[1], "a change only the survivors could commit", |m| {
        m.is_member(&newcomer) && !m.is_member(&leader)
    })
    .await;

    for peer in gone.into_iter().chain(rest) {
        peer.shutdown().await;
    }
}

#[tokio::test]
async fn a_member_who_is_not_a_voter_is_refused_raft_but_may_propose() {
    // The reason `distlib/raft/0` and `distlib/memberlog/0` are two protocols.
    // Being in the allowlist proves you are a member; it is not licence to take
    // part in consensus, because a `Vote` from a non-voter can disrupt a term.
    // Proposing is the opposite: §4.3 and §4.4 open it to every member.
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    // A member of the group who was never made a voter.
    let bystander = Peer::start_with(SecretKey::generate(), vec![founder.id], Vec::new()).await;
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: bystander.profile("bystander"),
            },
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the bystander to be admitted", |membership| {
        membership.is_member(&bystander.id)
    })
    .await;
    assert!(
        !founder.node.membership().is_core(&bystander.id),
        "this test is only meaningful while the bystander is not a voter"
    );

    let founder_addr = NodeAddr {
        relay: None,
        direct: founder.addr.direct.clone(),
    };

    // Raft: refused. The ALPN is advertised, so the connection is established
    // and then closed — which is the earliest point the peer's identity is
    // proven and the voter set can be consulted.
    let raft = bystander
        .node
        .endpoint()
        .connect(
            founder_addr.to_endpoint_addr(founder.id).unwrap(),
            distlib_net::alpn::RAFT,
        )
        .await
        .expect("a member may open the connection; it is the RPCs that are refused");
    let closed = tokio::time::timeout(Duration::from_secs(10), raft.closed())
        .await
        .expect("the core node must close a raft connection from a non-voter");
    assert!(
        format!("{closed}").contains("not a voter"),
        "closed for the wrong reason: {closed}"
    );

    // Memberlog: served. Same peer, same node, different conversation.
    let newcomer = MemberId::from(SecretKey::generate().public());
    let event = distlib_consensus::SignedEvent::sign(
        &bystander.secret,
        MembershipEvent::MemberAdded {
            member: MemberProfile {
                member_id: newcomer,
                display_name: "invited by a non-voter".to_owned(),
            },
        },
        distlib_consensus::Timestamp::now(),
        founder.node.membership().changed_at(),
    )
    .unwrap();

    distlib_consensus::MemberlogClient::new(
        bystander.node.endpoint().clone(),
        bystander.node.connections().clone(),
        distlib_net::AddressBook::default(),
        distlib_net::Directory::default(),
    )
    .propose(founder.id, &founder_addr, event)
    .await
    .expect("every member may propose, voter or not");

    // Committed — as a *proposal*. §4.4 opens submitting to every member and
    // gives the decision to the core group, so a non-voter's admission waits
    // for a core member to agree to it. That is the half this test now proves
    // in both directions: the entry reached the log, and it did not take effect
    // on its own.
    let proposal = pending_on(&founder, "the non-voter's proposal to be committed").await;
    assert!(
        !founder.node.membership().is_member(&newcomer),
        "a non-voter's proposal must not admit anybody by itself"
    );

    founder
        .node
        .propose(MembershipEvent::Approved { proposal }, &founder.secret)
        .await
        .unwrap();
    wait_for(
        &founder,
        "the approved proposal to take effect",
        |membership| membership.is_member(&newcomer),
    )
    .await;

    founder.shutdown().await;
    bystander.shutdown().await;
}

#[tokio::test]
async fn a_node_that_founds_nothing_serves_raft_to_nobody() {
    // The other direction of the gate, and the one that matters most. A node
    // that is never initialised has an empty Raft voter set for its whole life,
    // so "empty means we are founding" would leave it serving consensus to
    // every member in its allowlist forever. A member could then send it a
    // `Vote`, then an `AppendEntries` carrying a `GroupFounded` naming only
    // themselves — validly signed, `changed_at` 0 against an empty state — and
    // the victim would apply it, rebuild its allowlist from that log and evict
    // the real group.
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    // A node that talks to the founder but founds nothing with anybody.
    let bystander = Peer::start_with(SecretKey::generate(), vec![founder.id], Vec::new()).await;
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: bystander.profile("bystander"),
            },
            &founder.secret,
        )
        .await
        .unwrap();

    let bystander_addr = NodeAddr {
        relay: None,
        direct: bystander.addr.direct.clone(),
    };

    // Even the founder — a real voter of a real group, and the only member the
    // bystander will talk to — gets nothing here. Being a voter somewhere else
    // is not being a voter of a Raft this node does not run.
    //
    // **Refused after the handshake rather than during it, which changed in
    // 2.3-2.** A follower used not to advertise `distlib/raft/0` at all, so the
    // connection failed with "no known protocol" — earlier, and stronger. That
    // is no longer available: a router's protocols are fixed when it spawns, so
    // a node that may be promoted has to be listening before it has a Raft to
    // listen with. What replaces it is this: the connection opens and is closed
    // with a reason, and the RPC underneath is never answered.
    //
    // The claim in the comment above is unchanged and is what this checks. The
    // bystander's stand-in voter set is its own `[consensus] core`, which is
    // empty — it was configured to found nothing — so there is nobody it will
    // accept consensus from, the founder included.
    let opened = founder
        .node
        .endpoint()
        .connect(
            bystander_addr.to_endpoint_addr(bystander.id).unwrap(),
            distlib_net::alpn::RAFT,
        )
        .await
        .expect("the alpn is advertised on every node now");
    let closed = tokio::time::timeout(Duration::from_secs(10), opened.closed())
        .await
        .expect("a node that founds nothing must close a raft connection");
    assert!(
        format!("{closed}").contains("not a voter"),
        "refused for the wrong reason: {closed}"
    );
    assert!(
        !bystander.node.is_core(),
        "and it is still not a voter of anything"
    );

    founder.shutdown().await;
    bystander.shutdown().await;
}

#[tokio::test]
async fn a_follower_catches_up_on_the_log_it_was_never_pushed() {
    // The claim of follower mode: a member who votes on nothing still ends up
    // enforcing exactly what the group decided, by fetching it.
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    // Not in the core group, so it follows rather than votes. It is given the
    // founder's address because it has no log yet to find one in.
    let follower_key = SecretKey::generate();
    let follower_id = MemberId::from(follower_key.public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: follower_id,
                    display_name: "follower".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();

    let follower = Peer::start_with(
        follower_key,
        vec![founder.id],
        vec![(founder.id, founder.addr.clone())],
    )
    .await;
    assert!(!follower.node.is_core(), "not in the core group");
    assert!(follower.node.raft().is_none(), "and so runs no raft");

    wait_for(&follower, "the group to arrive", |membership| {
        membership.group_id() == founder.node.membership().group_id()
    })
    .await;
    assert_eq!(
        follower.node.membership(),
        founder.node.membership(),
        "a follower must reach exactly the membership the group decided"
    );

    // And it keeps up: a change made after it caught up reaches it too.
    let newcomer = MemberId::from(SecretKey::generate().public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: newcomer,
                    display_name: "later".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();

    wait_for(&follower, "a later change to arrive", |membership| {
        membership.is_member(&newcomer)
    })
    .await;

    // And what it *enforces* follows from that, which is the point of holding
    // the log at all. The bridge from the projection to the allowlist is its
    // own task, so this is waited for rather than asserted outright.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !follower.hooks.allowlist().is_allowed(&newcomer) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("a follower must admit whoever the log says is a member");

    follower.shutdown().await;
    founder.shutdown().await;
}

#[tokio::test]
async fn a_follower_proposes_through_a_core_node() {
    // §4.3 opens proposing to any member, and a follower has no Raft to commit
    // with — so it hands the event to a core node, which commits it as if the
    // proposal had originated there.
    let (founder, follower) = a_founder_and_its_follower().await;

    // A pledge, because that is the one thing only its owner may propose — so
    // this could not have been committed by anybody else on its behalf.
    follower
        .node
        .propose(
            MembershipEvent::PledgeChanged {
                member: follower.id,
                pledge_bytes: PLEDGE,
            },
            &follower.secret,
        )
        .await
        .expect("a follower must be able to propose");

    wait_for(&founder, "the follower's pledge to commit", |membership| {
        membership
            .member(&follower.id)
            .is_some_and(|record| record.pledge_bytes == PLEDGE)
    })
    .await;

    follower.shutdown().await;
    founder.shutdown().await;
}

#[tokio::test]
async fn a_follower_hears_a_refusal_as_a_refusal() {
    // Every node reaches the same verdict, so a refusal is the answer — not a
    // core node that failed and is worth swapping for another.
    let (founder, follower) = a_founder_and_its_follower().await;

    let error = follower
        .node
        .propose(
            MembershipEvent::PledgeChanged {
                member: founder.id,
                pledge_bytes: PLEDGE,
            },
            &follower.secret,
        )
        .await
        .expect_err("only its owner may change a pledge");

    assert!(
        matches!(error, NodeError::Event(ConsensusError::PledgeNotOwn { .. })),
        "the rules' verdict, not a failure to reach anyone; got {error:?}"
    );
    follower.shutdown().await;
    founder.shutdown().await;
}

/// A protocol's support refused as stale is not sent again (`propose`'s
/// retry): `announce_protocol_support` looks again at what the caught-up log
/// says. The founder's change and the follower's proposal race, so a few
/// rounds are tried until one is stale.
#[tokio::test]
async fn a_stale_protocol_support_is_refused_rather_than_sent_again() {
    let (founder, follower) = a_founder_and_its_follower().await;

    let mut refused_as_stale = false;
    for round in 0..20 {
        founder
            .node
            .propose(
                MembershipEvent::PledgeChanged {
                    member: founder.id,
                    pledge_bytes: PLEDGE + round,
                },
                &founder.secret,
            )
            .await
            .unwrap();
        let answer = follower
            .node
            .propose(
                MembershipEvent::ProtocolSupported {
                    member: follower.id,
                    max: FIRST_PROTOCOL,
                },
                &follower.secret,
            )
            .await;
        if matches!(
            answer,
            Err(NodeError::Event(ConsensusError::StaleProposal { .. }))
        ) {
            refused_as_stale = true;
            break;
        }
    }
    assert!(refused_as_stale, "never refused as stale");
    follower.shutdown().await;
    founder.shutdown().await;
}

/// The allowlist observer may lag a freshly followed admission. Refusing our
/// own dial is not evidence that the remote core expelled this follower.
#[tokio::test]
async fn a_local_allowlist_refusal_is_not_a_remote_expulsion() {
    let source = Peer::start(SecretKey::generate(), vec![]).await;
    let follower = Peer::start(SecretKey::generate(), vec![]).await;
    let client = distlib_consensus::MemberlogClient::new(
        follower.node.endpoint().clone(),
        follower.node.connections().clone(),
        distlib_net::AddressBook::default(),
        distlib_net::Directory::default(),
    );
    let error = client.fetch(source.id, &source.addr, 0).await.unwrap_err();
    assert_eq!(
        error.why,
        Failure::Unreachable,
        "a local deny must be retryable: {error}"
    );
    follower.shutdown().await;
    source.shutdown().await;
}

// Six seconds: it waits out connect timeouts against a core node that is gone.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_follower_that_reaches_no_core_node_says_who_it_tried() {
    let (founder, follower) = a_founder_and_its_follower().await;
    founder.shutdown().await;

    let error = follower
        .node
        .propose(
            MembershipEvent::PledgeChanged {
                member: follower.id,
                pledge_bytes: PLEDGE,
            },
            &follower.secret,
        )
        .await
        .expect_err("nobody is there to commit it");

    assert!(
        matches!(
            &error,
            NodeError::Forward { leader, .. } if *leader == RawMemberId::from(founder.id)
        ),
        "names the core node it could not get to commit; got {error:?}"
    );
    follower.shutdown().await;
}

/// What a node reports as the membership, it already enforces: every member
/// in it is let in. A test or a caller that connects the moment a member
/// appears must not be refused as a stranger by a lagging allowlist.
#[tokio::test(flavor = "multi_thread")]
async fn every_member_a_node_reports_is_one_it_admits() {
    let one = SecretKey::generate();
    let two = SecretKey::generate();
    let (one_id, two_id) = (MemberId::from(one.public()), MemberId::from(two.public()));
    let first = Peer::start(one, vec![two_id]).await;
    let second = Peer::start(two, vec![one_id]).await;
    first
        .node
        .init_group(
            vec![
                (first.profile("first"), first.addr.clone()),
                (second.profile("second"), second.addr.clone()),
            ],
            Default::default(),
            &first.secret,
        )
        .await
        .unwrap();

    let mut reported = second.node.subscribe();
    let newcomers: Vec<MemberId> = (0..5)
        .map(|_| MemberId::from(SecretKey::generate().public()))
        .collect();
    let admitting = async {
        for (index, newcomer) in newcomers.iter().enumerate() {
            first
                .node
                .propose(
                    MembershipEvent::MemberAdded {
                        member: MemberProfile {
                            member_id: *newcomer,
                            display_name: format!("newcomer-{index}"),
                        },
                    },
                    &first.secret,
                )
                .await
                .unwrap();
            assert!(
                first.hooks.allowlist().is_allowed(newcomer),
                "propose returned before its change was enforced"
            );
        }
    };
    let all_reported = |membership: &MembershipState| {
        newcomers
            .iter()
            .all(|newcomer| membership.is_member(newcomer))
    };
    let admits_everyone_in = |membership: &MembershipState| {
        for member in membership.members() {
            assert!(
                second.hooks.allowlist().is_allowed(&member.member_id),
                "reported {} as a member before admitting them",
                member.member_id.fmt_short()
            );
        }
    };
    // Read as it is now, as often as possible.
    let polling = async {
        loop {
            let membership = second.node.membership();
            admits_everyone_in(&membership);
            if all_reported(&membership) {
                return;
            }
            tokio::task::yield_now().await;
        }
    };
    // And as it is announced.
    let watching = async {
        while !all_reported(&reported.borrow()) {
            reported.changed().await.unwrap();
            admits_everyone_in(&reported.borrow_and_update());
        }
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(admitting, polling, watching)
    })
    .await
    .expect("every newcomer reaches the second node");

    second.shutdown().await;
    first.shutdown().await;
}

#[tokio::test]
async fn a_core_node_that_is_not_the_leader_hands_a_members_proposal_on() {
    // A member may ask any core node, and only one of them is the leader. The
    // others hand the proposal on — once: a core node's own proposal is not
    // handed on again, because its own Raft finds the leader for it.
    let one = SecretKey::generate();
    let two = SecretKey::generate();
    let (one_id, two_id) = (MemberId::from(one.public()), MemberId::from(two.public()));
    let first = Peer::start(one, vec![two_id]).await;
    let second = Peer::start(two, vec![one_id]).await;

    // `first` founds, so `first` is the leader and `second` is not.
    first
        .node
        .init_group(
            vec![
                (first.profile("first"), first.addr.clone()),
                (second.profile("second"), second.addr.clone()),
            ],
            Default::default(),
            &first.secret,
        )
        .await
        .unwrap();

    // A member who is not a voter, so it has no Raft to find the leader with.
    let member = Peer::start_with(SecretKey::generate(), vec![first.id, second.id], vec![]).await;
    first
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: member.profile("member"),
            },
            &first.secret,
        )
        .await
        .unwrap();
    wait_for(&second, "the member to be admitted", |membership| {
        membership.is_member(&member.id)
    })
    .await;
    assert_ne!(
        second
            .node
            .raft()
            .unwrap()
            .metrics()
            .borrow()
            .current_leader,
        Some(RawMemberId::from(second.id)),
        "this test is only meaningful while `second` is not the leader"
    );

    // Against the leader's membership: `second` may not have applied what the
    // leader just committed, and a proposal signed against its older view is
    // refused as stale rather than for the reason being tested.
    let signed_by = |peer: &Peer, event: MembershipEvent| {
        SignedEvent::sign(
            &peer.secret,
            event,
            Timestamp::now(),
            first.node.membership().changed_at(),
        )
        .unwrap()
    };
    let client_of = |peer: &Peer| {
        MemberlogClient::new(
            peer.node.endpoint().clone(),
            peer.node.connections().clone(),
            AddressBook::default(),
            Directory::default(),
        )
    };

    // Handed on, and committed.
    let pledge = MembershipEvent::PledgeChanged {
        member: member.id,
        pledge_bytes: PLEDGE,
    };
    client_of(&member)
        .propose(second.id, &second.addr, signed_by(&member, pledge))
        .await
        .expect("a core node that is not the leader hands it on");
    wait_for(&first, "the member's pledge to commit", |membership| {
        membership
            .member(&member.id)
            .is_some_and(|record| record.pledge_bytes == PLEDGE)
    })
    .await;

    // The leader's verdict comes back as a verdict.
    let not_own = MembershipEvent::PledgeChanged {
        member: first.id,
        pledge_bytes: PLEDGE,
    };
    let refused = client_of(&member)
        .propose(second.id, &second.addr, signed_by(&member, not_own))
        .await
        .expect_err("only its owner may change a pledge");
    assert!(
        matches!(
            refused,
            ProposeError::Rejected(ConsensusError::PledgeNotOwn { .. })
        ),
        "got {refused:?}"
    );

    // A core node's proposal is not handed on.
    let own = MembershipEvent::PledgeChanged {
        member: first.id,
        pledge_bytes: PLEDGE,
    };
    let not_committed = client_of(&first)
        .propose(second.id, &second.addr, signed_by(&first, own))
        .await
        .expect_err("one hop only");
    assert!(
        matches!(not_committed, ProposeError::NotCommitted(_)),
        "got {not_committed:?}"
    );

    member.shutdown().await;
    second.shutdown().await;
    first.shutdown().await;
}

/// 5a-3's acceptance: what the founder decided is what every node reads, a
/// follower that only fetched the log included.
#[tokio::test]
async fn a_follower_reads_the_settings_the_group_was_founded_with() {
    let settings = GroupSettings {
        replicas: 2.try_into().unwrap(),
        ..GroupSettings::default()
    };
    let (founder, follower) = a_founder_and_its_follower_with(settings.clone()).await;

    assert_eq!(founder.node.membership().settings(), &settings);
    assert_eq!(follower.node.membership().settings(), &settings);

    follower.shutdown().await;
    founder.shutdown().await;
}

/// A single founder and a follower admitted by it that holds the log.
async fn a_founder_and_its_follower() -> (Peer, Peer) {
    a_founder_and_its_follower_with(GroupSettings::default()).await
}

/// [`a_founder_and_its_follower`], the group founded with `settings`.
async fn a_founder_and_its_follower_with(settings: GroupSettings) -> (Peer, Peer) {
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            settings,
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    let follower_key = SecretKey::generate();
    let follower_id = MemberId::from(follower_key.public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: follower_id,
                    display_name: "follower".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();

    let follower = Peer::start_with(
        follower_key,
        vec![founder.id],
        vec![(founder.id, founder.addr.clone())],
    )
    .await;
    wait_for(&follower, "the group to arrive", |membership| {
        membership.is_member(&follower.id)
    })
    .await;
    (founder, follower)
}

// Six seconds, and on its own the reason this binary took six: it waits out a
// connect timeout against a source that is deliberately dead.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_follower_moves_on_from_a_source_that_does_not_answer() {
    // A follower that gave up on the first core node it could not reach would
    // sit frozen at whatever it last saw — still enforcing it. So an
    // unreachable source is a reason to ask somebody else, not to stop.
    //
    // The dead source is first in the list and stays dead, which makes this
    // deterministic: the same rotation runs when a live source is killed
    // mid-follow, but that would need an election to finish before the group
    // could move again.
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    let absent = MemberId::from(SecretKey::generate().public());
    let follower_key = SecretKey::generate();
    let follower_id = MemberId::from(follower_key.public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: follower_id,
                    display_name: "follower".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();

    let follower = Peer::start_with(
        follower_key,
        vec![founder.id, absent],
        vec![
            // Nothing is listening here, and nothing ever will be.
            (
                absent,
                NodeAddr {
                    relay: None,
                    direct: [SocketAddr::from((Ipv4Addr::LOCALHOST, 1))]
                        .into_iter()
                        .collect(),
                },
            ),
            (founder.id, founder.addr.clone()),
        ],
    )
    .await;

    wait_for(&follower, "the log to arrive from the second source", |m| {
        m.group_id() == founder.node.membership().group_id()
    })
    .await;
    assert_eq!(follower.node.membership(), founder.node.membership());

    follower.shutdown().await;
    founder.shutdown().await;
}

// Waits out a real timer rather than doing work, so it belongs in the slow
// lane — see the carried item C10.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_change_reaches_a_follower_without_waiting_for_its_timer() {
    // What gossip buys. The follow loop's idle timer is 30 seconds — long on
    // purpose, since thousands of members polling three to seven core nodes is
    // what gossip exists to avoid — so a change that arrives in a second or two
    // cannot have come from the timer.
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    let follower_key = SecretKey::generate();
    let follower_id = MemberId::from(follower_key.public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: follower_id,
                    display_name: "follower".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();

    let follower = Peer::start_with(
        follower_key,
        vec![founder.id],
        vec![(founder.id, founder.addr.clone())],
    )
    .await;
    wait_for(&follower, "the first catch-up", |membership| {
        membership.is_member(&follower.id)
    })
    .await;

    // Let the gossip swarm form before making the change. Catching up says the
    // follow loop works, not that the topic is connected — and an announcement
    // made before this node can hear it is simply lost, since gossip is
    // best-effort and does not replay. That is by design, and it is what the
    // 30-second timer covers; without this pause the test would be asserting
    // promptness across a window where the design promises none.
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Caught up and now idle, so its next scheduled fetch is 30 seconds away.
    let newcomer = MemberId::from(SecretKey::generate().public());
    let announced = std::time::Instant::now();
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: newcomer,
                    display_name: "newcomer".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();

    wait_for(&follower, "the change to be announced and fetched", |m| {
        m.is_member(&newcomer)
    })
    .await;

    let took = announced.elapsed();
    assert!(
        took < Duration::from_secs(10),
        "the timer is 30s, so {took:?} means this waited for it rather than being told"
    );

    follower.shutdown().await;
    founder.shutdown().await;
}

#[tokio::test]
async fn voters_that_never_spoke_can_still_be_dialled_by_id() {
    // What iroh-gossip needs and cannot ask for. It subscribes with bare
    // endpoint ids, so a member is reachable to it only if the endpoint can
    // resolve one — and with no relay and no address lookup, the only ids that
    // resolve are those of peers already spoken to. Raft connects the leader to
    // each voter and never one voter to another, so without an address book two
    // non-leading voters can never become gossip neighbours, and the mesh
    // collapses to a star centred on the leader.
    let keys: Vec<SecretKey> = (0..3).map(|_| SecretKey::generate()).collect();
    let ids: Vec<MemberId> = keys
        .iter()
        .map(|key| MemberId::from(key.public()))
        .collect();

    // Seeded into every allowlist and into no founding set, so it is admitted
    // before the group exists and never after. That makes it a barrier: the
    // moment a node stops allowing it, that node's log-derived membership has
    // been published — and with it, in the same pass and just before, the
    // addresses of the core group. Without something to wait on, this test
    // dials while the task that fills the address book has not run, which is
    // how it came to fail one run in three under load.
    let stale = MemberId::from(SecretKey::generate().public());
    let core: Vec<(MemberId, NodeAddr)> = ids.iter().map(|id| (*id, NodeAddr::default())).collect();

    let mut peers = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let bootstrap = ids
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != index)
            .map(|(_, id)| *id)
            .chain([stale])
            .collect();
        peers.push(Peer::start_with(key.clone(), bootstrap, core.clone()).await);
    }

    let founders = peers
        .iter()
        .enumerate()
        .map(|(index, peer)| (peer.profile(&format!("voter-{index}")), peer.addr.clone()))
        .collect();
    peers[0]
        .node
        .init_group(founders, Default::default(), &peers[0].secret)
        .await
        .unwrap();
    for peer in &peers {
        wait_for(peer, "the group to be founded", |m| m.group_id().is_some()).await;
    }

    // Two voters that are not the leader, so neither has any reason to have
    // dialled the other: Raft replicates leader to voter, never voter to voter.
    let leader = peers
        .iter()
        .position(|peer| {
            peer.node
                .raft()
                .and_then(|raft| raft.metrics().borrow().current_leader)
                .is_some_and(|id| MemberId::try_from(id).is_ok_and(|id| id == peer.id))
        })
        .expect("a founded group has a leader");
    let (dialling, target) = peers
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != leader)
        .map(|(_, peer)| peer)
        .collect::<Vec<_>>()
        .split_first()
        .map(|(first, rest)| (*first, rest[0]))
        .expect("three voters leave two that do not lead");

    // Wait for the address book to have been filled, then dial *once*. Retrying
    // the dial instead would pass without it: given a few seconds, gossip
    // distributes peer addresses of its own accord, so a retry loop here
    // quietly stopped testing the thing it names — removing the address book's
    // only writer left it passing.
    until("the log-derived membership to be published", || {
        !dialling.hooks.allowlist().is_allowed(&stale)
    })
    .await;

    // The id and nothing else — no address, no relay, exactly what gossip has.
    let echo = distlib_net::ping::ping(
        dialling.node.endpoint(),
        iroh::EndpointAddr::new(target.id.endpoint_id()),
        b"by id alone",
    )
    .await
    .expect("a voter must be reachable by id, or gossip cannot reach it either");
    assert_eq!(echo, b"by id alone");

    for peer in &peers {
        peer.shutdown().await;
    }
}

#[tokio::test]
async fn a_follower_learns_the_rest_of_the_core_group_from_the_one_it_asks() {
    // A follower holds no `StoredMembership`. It learns the founding addresses
    // from the log itself — see the test below — but a node that joined the
    // core group later is not in `GroupFounded`, and the addresses it is told
    // about when it fetches are what fill that in. Here
    // it starts knowing one address — a ticket naming a single node, or the
    // only one still at the address it was founded with — and has to end up
    // able to reach the others, which is what rotating off a dead source and
    // joining the gossip mesh both need.
    let keys: Vec<SecretKey> = (0..2).map(|_| SecretKey::generate()).collect();
    let ids: Vec<MemberId> = keys
        .iter()
        .map(|key| MemberId::from(key.public()))
        .collect();

    let mut core = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let others = ids
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != index)
            .map(|(_, id)| *id)
            .collect();
        core.push(Peer::start(key.clone(), others).await);
    }

    let founders = core
        .iter()
        .enumerate()
        .map(|(index, peer)| (peer.profile(&format!("voter-{index}")), peer.addr.clone()))
        .collect();
    core[0]
        .node
        .init_group(founders, Default::default(), &core[0].secret)
        .await
        .unwrap();
    for peer in &core {
        wait_for(peer, "the group to be founded", |m| m.group_id().is_some()).await;
    }

    let key = SecretKey::generate();
    let joiner = MemberId::from(key.public());
    core[0]
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: joiner,
                    display_name: "late arrival".to_owned(),
                },
            },
            &core[0].secret,
        )
        .await
        .unwrap();

    // One address, not two: everything else has to come from the log's own
    // answers.
    let follower =
        Peer::start_with(key, ids.clone(), vec![(core[0].id, core[0].addr.clone())]).await;
    wait_for(&follower, "the log to reach the follower", |m| {
        m.is_member(&joiner)
    })
    .await;

    // Not retried, unlike the test above, and the difference is the point: a
    // follower's addresses arrive inside `MemberlogClient::fetch`, *before* the
    // entries it fetched are applied — so by the time the membership shows the
    // joiner, the address book has already been told. Nothing to wait for.
    let echo = distlib_net::ping::ping(
        follower.node.endpoint(),
        iroh::EndpointAddr::new(core[1].id.endpoint_id()),
        b"never introduced",
    )
    .await
    .expect("a follower must learn where the other core nodes are from the ones it asks");
    assert_eq!(echo, b"never introduced");

    follower.shutdown().await;
    for peer in &core {
        peer.shutdown().await;
    }
}

#[tokio::test]
async fn a_follower_reports_where_the_core_group_is() {
    // `core_addresses` is what a join ticket is made of and what a follower
    // rotates around, and it used to read openraft's `StoredMembership` — which
    // a follower never has, running no Raft at all. So a follower answered "no
    // core nodes" about the group it was following, and could hand out a ticket
    // naming nobody. It reads the projection now, which is built from the log,
    // and the log carries the founding addresses.
    let founder_key = SecretKey::generate();
    let founder_id = MemberId::from(founder_key.public());
    let joiner_key = SecretKey::generate();
    let joiner = MemberId::from(joiner_key.public());

    let founder = Peer::start(founder_key, vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("the founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the group to be founded", |m| {
        m.group_id().is_some()
    })
    .await;

    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: joiner,
                    display_name: "a follower".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();

    let follower = Peer::start_with(
        joiner_key,
        vec![founder_id],
        vec![(founder_id, founder.addr.clone())],
    )
    .await;
    wait_for(&follower, "the log to reach the follower", |m| {
        m.is_member(&joiner)
    })
    .await;

    assert_eq!(
        follower.node.core_addresses(),
        vec![(founder_id, founder.addr.clone())],
        "a follower must be able to say where the group's core nodes are"
    );

    follower.shutdown().await;
    founder.shutdown().await;
}

// Two seconds, most of it letting the gossip swarm form before taking it away.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn an_expelled_follower_stops_asking_and_says_so() {
    // §4.4 from the outside. An expelled member is refused by every core node,
    // so it never receives the entry expelling it — the only way it can find
    // out is by being turned away. Before this it kept asking about once a
    // second for the life of the process, filling every core node's log with
    // refusals, which is a denial of service against the group by a node that
    // is no longer in it.
    let core_key = SecretKey::generate();
    let core_id = MemberId::from(core_key.public());
    let follower_key = SecretKey::generate();
    let follower_id = MemberId::from(follower_key.public());

    let core = Peer::start(core_key, vec![follower_id]).await;
    core.node
        .init_group(
            vec![(core.profile("core"), core.addr.clone())],
            Default::default(),
            &core.secret,
        )
        .await
        .unwrap();
    core.node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: follower_id,
                    display_name: "for now".to_owned(),
                },
            },
            &core.secret,
        )
        .await
        .unwrap();

    let follower = Peer::start_with(
        follower_key,
        vec![core_id],
        vec![(core.id, core.addr.clone())],
    )
    .await;
    wait_for(&follower, "the log to reach the follower", |m| {
        m.is_member(&follower_id)
    })
    .await;

    // Let the gossip swarm form before taking it away. Joining the topic
    // happens after the first fetch, so without this the expulsion can land
    // while the follower has no neighbour to lose — which is a slower path
    // rather than a broken one, and not the one being measured here.
    tokio::time::sleep(Duration::from_secs(2)).await;

    core.node
        .propose(
            MembershipEvent::MemberExpelled {
                member: follower_id,
                reason: "the test says so".to_owned(),
            },
            &core.secret,
        )
        .await
        .unwrap();

    // Generous, because two mechanisms can deliver this and only one is quick:
    // a core node closing its connections shows up as a gossip neighbour going
    // away, which wakes the loop at once, and failing that its own timer comes
    // round within thirty seconds. What is being asserted is that it works out
    // it has been expelled at all — before this it never did.
    tokio::time::timeout(Duration::from_secs(45), follower.node.expelled())
        .await
        .expect("an expelled follower must work out that it has been expelled");

    // And it still holds the log it had: expulsion is not amnesia, and §4.4 is
    // explicit that an expelled member keeps what it already has.
    assert!(
        follower.node.membership().group_id().is_some(),
        "the node knows which group threw it out"
    );

    follower.shutdown().await;
    core.shutdown().await;
}

#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_follower_promoted_by_the_log_starts_voting_without_a_restart() {
    // 2.3-2, and the claim P1-30 deferred. Two halves have to meet without
    // either going first: openraft will not make a node a voter until it is a
    // learner it can replicate to, and it cannot replicate to a node with no
    // Raft. The log is the rendezvous — the leader and the promoted node read
    // the same committed `CoreGroupChanged`.
    //
    // **The assertion that matters is the last one**, not that the node votes.
    // Taking a seat means blanking the state machine so the log folds exactly
    // once, and the risk in doing that is ending up with a membership subtly
    // unlike everybody else's. So this compares the whole projection against a
    // founder's.
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |membership| {
        membership.group_id().is_some()
    })
    .await;

    // A member who follows: not in anybody's founding core group, so it starts
    // with no Raft at all.
    //
    // Admitted before it is started, as `acceptance.rs` does and for the same
    // reason: a node the log does not name yet is refused by every core node,
    // and a follower that has never held the log backs off a full minute
    // before asking again.
    let key = SecretKey::generate();
    let joining = MemberId::from(key.public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: joining,
                    display_name: "joiner".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();

    let joiner = Peer::start_with(
        key,
        vec![founder.id],
        vec![(founder.id, founder.addr.clone())],
    )
    .await;
    // Patient, because a follower learns by fetching: gossip makes it prompt
    // but promises nothing, and the guarantee underneath is its own 30-second
    // timer. Every wait in this test that depends on the joiner noticing
    // something is bounded the same way, for the same reason.
    wait_for_upto(
        &joiner,
        PATIENTLY,
        "the joiner to catch up as a follower",
        |m| m.is_member(&joiner.id),
    )
    .await;
    assert!(
        !joiner.node.is_core() && joiner.node.raft().is_none(),
        "a follower holds the log without voting on it"
    );

    // Something for it to have missed while it is being promoted, so the
    // comparison at the end is against a log with more than founding in it.
    let absentee = MemberId::from(SecretKey::generate().public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: absentee,
                    display_name: "absentee".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();

    // The one core member is a majority of one, so this applies at once.
    founder
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: vec![
                    (founder.id, founder.addr.clone()),
                    (joiner.id, joiner.addr.clone()),
                ],
            },
            &founder.secret,
        )
        .await
        .unwrap();

    // Both halves, in the order they can only happen in: the joiner reads the
    // entry, stops following, blanks itself and sits down; the leader adds it
    // as a learner, catches it up, and then makes it a voter.
    until_upto(PATIENTLY, "the joiner to take a seat in consensus", || {
        joiner.node.raft().is_some()
    })
    .await;
    until("openraft to make the joiner a voter", || {
        founder.node.raft().is_some_and(|raft| {
            raft.metrics()
                .borrow()
                .membership_config
                .voter_ids()
                .count()
                == 2
        })
    })
    .await;

    // And it is caught up, identically. `changed_at` included: it is what
    // every later proposal is checked against, so a promoted node that agreed
    // about the membership but not about *when* it last moved would refuse
    // proposals the rest of the group accepts.
    wait_for_upto(
        &joiner,
        PATIENTLY,
        "the promoted node to be caught up",
        |membership| *membership == founder.node.membership(),
    )
    .await;

    let promoted = joiner.node.membership();
    assert!(promoted.is_core(&joiner.id), "and it says so itself");
    assert!(
        promoted.is_member(&absentee),
        "including the entry it was never served as a follower"
    );
    assert_eq!(
        promoted.pending().count(),
        0,
        "a log folded twice would leave proposals behind that were already decided"
    );

    founder.shutdown().await;
    joiner.shutdown().await;
}

// In the slow lane with the test above, for the same reason: its waits are
// bounded by the follower's 30-second timer.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_node_promoted_after_the_log_was_purged_is_sent_a_snapshot() {
    // A promoted node starts with an empty log, and the entries it is missing
    // may be gone: a leader purges what a snapshot covers. Then the only way
    // to catch it up is `InstallSnapshot`, which openraft otherwise sends
    // only past 5000 entries.
    //
    // The snapshot predates `CoreGroupChanged`, so installing it briefly shows
    // a membership in which this node is not core. That used to stand it
    // down, and it looped: follow, be promoted, install the snapshot again.
    // Settings other than the defaults, so that a snapshot without them
    // would not pass for one with them.
    let settings = GroupSettings {
        replicas: 2.try_into().unwrap(),
        ..GroupSettings::default()
    };
    let (founder, joiner) = a_founder_and_its_follower_with(settings.clone()).await;
    let raft = founder.node.raft().unwrap();

    raft.trigger().snapshot().await.unwrap();
    let snapshot_index = founder.node.membership().changed_at();
    until("the founder to take a snapshot", || {
        raft.metrics()
            .borrow()
            .snapshot
            .is_some_and(|snapshot| snapshot.index >= snapshot_index)
    })
    .await;
    raft.trigger().purge_log(snapshot_index).await.unwrap();
    until("the founder to purge what the snapshot covers", || {
        raft.metrics()
            .borrow()
            .purged
            .is_some_and(|purged| purged.index >= snapshot_index)
    })
    .await;

    founder
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: vec![
                    (founder.id, founder.addr.clone()),
                    (joiner.id, joiner.addr.clone()),
                ],
            },
            &founder.secret,
        )
        .await
        .unwrap();

    until_upto(PATIENTLY, "the joiner to take a seat in consensus", || {
        joiner.node.raft().is_some()
    })
    .await;
    until("openraft to make the joiner a voter", || {
        raft.metrics()
            .borrow()
            .membership_config
            .voter_ids()
            .count()
            == 2
    })
    .await;
    wait_for_upto(
        &joiner,
        PATIENTLY,
        "the promoted node to be caught up",
        |membership| *membership == founder.node.membership(),
    )
    .await;
    let installed = joiner
        .node
        .raft()
        .expect("a promoted node votes")
        .metrics()
        .borrow()
        .snapshot;
    assert!(
        installed.is_some_and(|snapshot| snapshot.index >= snapshot_index),
        "caught up from the snapshot, the entries being gone; got {installed:?}"
    );
    assert_eq!(
        joiner.node.membership().settings(),
        &settings,
        "the settings travel in the snapshot"
    );

    // Ignoring older memberships must not keep it seated: a demotion is newer
    // than the promotion, so it still stands down.
    founder
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: vec![(founder.id, founder.addr.clone())],
            },
            &founder.secret,
        )
        .await
        .unwrap();
    let proposal = pending_on(&founder, "the demotion to be pending").await;
    joiner
        .node
        .propose(MembershipEvent::Approved { proposal }, &joiner.secret)
        .await
        .unwrap();
    until("the demoted node to give up its seat", || {
        joiner.node.raft().is_none()
    })
    .await;
    assert!(!joiner.node.is_core());

    joiner.shutdown().await;
    founder.shutdown().await;
}

/// Finding 1 in #154: applying CoreGroupChanged must not shut down the old
/// majority before it can commit its own replacement. Choose the current
/// leader as a departing voter so the successor must finish reconciliation.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn retiring_the_leader_and_old_majority_preserves_writes() {
    let peers = a_founded_trio().await;
    let leader = peers
        .iter()
        .find_map(|peer| {
            peer.node
                .raft()
                .and_then(|raft| raft.metrics().borrow().current_leader)
        })
        .unwrap();
    let survivor = peers
        .iter()
        .position(|peer| RawMemberId::from(peer.id) != leader)
        .unwrap();
    peers[0]
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: vec![(peers[survivor].id, peers[survivor].addr.clone())],
            },
            &peers[0].secret,
        )
        .await
        .unwrap();
    let proposal = pending_on(&peers[1], "the shrink proposal").await;
    peers[1]
        .node
        .propose(MembershipEvent::Approved { proposal }, &peers[1].secret)
        .await
        .unwrap();

    until_upto(
        PATIENTLY,
        "uniform singleton and retired old majority",
        || {
            peers.iter().enumerate().all(|(index, peer)| {
                if index != survivor {
                    return peer.node.raft().is_none();
                }
                peer.node.raft().is_some_and(|raft| {
                    let metrics = raft.metrics();
                    let seen = metrics.borrow();
                    seen.membership_config.membership().get_joint_config().len() == 1
                        && seen.membership_config.voter_ids().collect::<Vec<_>>()
                            == vec![RawMemberId::from(peer.id)]
                        && seen.last_applied >= *seen.membership_config.log_id()
                })
            })
        },
    )
    .await;
    peers[survivor]
        .node
        .propose(
            MembershipEvent::PledgeChanged {
                member: peers[survivor].id,
                pledge_bytes: PLEDGE,
            },
            &peers[survivor].secret,
        )
        .await
        .unwrap();
    until_upto(PATIENTLY, "retired learners to be forgotten", || {
        peers[survivor]
            .node
            .raft()
            .is_some_and(|raft| raft.metrics().borrow().membership_config.nodes().count() == 1)
    })
    .await;
    for peer in peers {
        peer.shutdown().await;
    }
}

/// A singleton cannot remove its only voter before introducing the new one.
/// The promoted follower must trust the old leader during its blank replay
/// window even though the requested core already excludes that leader.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn disjoint_singleton_replacement_converges_and_accepts_writes() {
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "founding", |m| m.group_id().is_some()).await;
    let key = SecretKey::generate();
    let joining = MemberId::from(key.public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: joining,
                    display_name: "replacement".into(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();
    let joiner = Peer::start_with(
        key,
        vec![founder.id],
        vec![(founder.id, founder.addr.clone())],
    )
    .await;
    wait_for_upto(&joiner, PATIENTLY, "the replacement to follow", |m| {
        m.is_member(&joining)
    })
    .await;
    founder
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: vec![(joiner.id, joiner.addr.clone())],
            },
            &founder.secret,
        )
        .await
        .unwrap();
    until_upto(PATIENTLY, "the old singleton to retire", || {
        founder.node.raft().is_none()
    })
    .await;
    until_upto(
        PATIENTLY,
        "the replacement to lead alone and clean up",
        || {
            joiner.node.raft().is_some_and(|raft| {
                let metrics = raft.metrics();
                let seen = metrics.borrow();
                seen.current_leader == Some(RawMemberId::from(joiner.id))
                    && seen.membership_config.membership().get_joint_config().len() == 1
                    && seen.membership_config.nodes().count() == 1
                    && seen.membership_config.voter_ids().collect::<Vec<_>>()
                        == vec![RawMemberId::from(joiner.id)]
            })
        },
    )
    .await;
    joiner
        .node
        .propose(
            MembershipEvent::PledgeChanged {
                member: joiner.id,
                pledge_bytes: PLEDGE,
            },
            &joiner.secret,
        )
        .await
        .unwrap();
    wait_for_upto(
        &founder,
        PATIENTLY,
        "retired founder to follow later writes",
        |m| {
            m.member(&joiner.id)
                .is_some_and(|record| record.pledge_bytes == PLEDGE)
        },
    )
    .await;
    joiner.shutdown().await;
    founder.shutdown().await;
}

/// A founder of a group of one, and a member it admitted that follows it.
async fn a_founder_and_a_follower() -> (Peer, Peer) {
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |m| {
        m.group_id().is_some()
    })
    .await;
    let follower_key = SecretKey::generate();
    let follower_id = MemberId::from(follower_key.public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: follower_id,
                    display_name: "follower".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();
    let follower = Peer::start_with(
        follower_key,
        vec![founder.id],
        vec![(founder.id, founder.addr.clone())],
    )
    .await;
    wait_for(&follower, "the log to reach the follower", |m| {
        m.is_member(&follower_id)
    })
    .await;
    (founder, follower)
}

/// How many entries `core`'s log holds, refused ones included: what
/// `changed_at`, which only accepted ones move, cannot show.
fn log_length(core: &Peer) -> Option<u64> {
    core.node.raft().unwrap().metrics().borrow().last_log_index
}

/// 5d-7: each member's node says in the log which protocols its build speaks
/// (a follower's through forwarding), once, and then the group can be raised.
/// Saying it again, as after a restart, or saying less writes nothing.
///
/// Both run this build and say 2, past it, so each is "a newer build ran it
/// before": the follower stops at its own record (#211). Watched on the
/// founder, whose seat it took before saying so.
#[tokio::test]
async fn each_node_says_which_protocols_it_speaks_once_and_then_the_group_can_be_raised() {
    let (founder, follower) = a_founder_and_a_follower().await;
    let speaks_2 = |member: MemberId| {
        move |m: &MembershipState| m.member(&member).is_some_and(|r| r.protocol_max == 2)
    };

    let mut upgrade_required = follower.node.subscribe_upgrade_required();
    tokio::select! {
        () = announce_protocol_support(&founder.node, &founder.secret, 2) => unreachable!(),
        () = announce_protocol_support(&follower.node, &follower.secret, 2) => unreachable!(),
        () = async {
            wait_for(&founder, "both to say they speak 2", |m| {
                speaks_2(founder.id)(m) && speaks_2(follower.id)(m)
            })
            .await;
            // It stops only once it has applied its own record, so it is not
            // behind on what it said.
            tokio::time::timeout(
                Duration::from_secs(10),
                upgrade_required.wait_for(Option::is_some),
            )
            .await
            .expect("the follower to stop")
            .unwrap();
        } => {}
    }
    assert!(matches!(
        follower.node.upgrade_required(),
        Some(UpgradeRequired::SpokeNewer { protocol: 2, .. })
    ));
    let said = log_length(&founder);
    tokio::select! {
        () = announce_protocol_support(&founder.node, &founder.secret, 2) => unreachable!(),
        () = announce_protocol_support(&follower.node, &follower.secret, 2) => unreachable!(),
        () = announce_protocol_support(&founder.node, &founder.secret, FIRST_PROTOCOL) => unreachable!(),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    assert_eq!(log_length(&founder), said, "nothing more to say");

    founder
        .node
        .propose(MembershipEvent::ProtocolRaised { to: 2 }, &founder.secret)
        .await
        .unwrap();
    wait_for(&founder, "the raise to apply", |m| m.protocol() == 2).await;
}

/// 5d-8: a running follower stops as soon as it applies a raise that is the
/// newest entry, not a quiet poll later (found in review on #179).
#[tokio::test]
async fn a_running_follower_stops_promptly_at_the_newest_entry_being_a_raise() {
    let (founder, follower) = a_founder_and_a_follower().await;
    founder
        .node
        .propose(
            MembershipEvent::ProtocolSupported {
                member: founder.id,
                max: 2,
            },
            &founder.secret,
        )
        .await
        .unwrap();
    founder
        .node
        .propose(MembershipEvent::ProtocolRaised { to: 2 }, &founder.secret)
        .await
        .unwrap();

    let mut upgrade_required = follower.node.subscribe_upgrade_required();
    tokio::time::timeout(
        Duration::from_secs(5),
        upgrade_required.wait_for(Option::is_some),
    )
    .await
    .expect("the follower to stop well before its next quiet poll")
    .unwrap();
}

/// A core node of a newer build, as an older one hears it: every answer it
/// sends is one this build cannot decode.
#[derive(Debug, Clone)]
struct AnswersInANewerFormat;

impl ProtocolHandler for AnswersInANewerFormat {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        while let Ok((mut send, mut recv)) = connection.accept_bi().await {
            let _ = recv.read_to_end(64 * 1024).await;
            let _ = send.write_all(&[0xff; 16]).await;
            let _ = send.finish();
        }
        Ok(())
    }
}

/// 5d-8: a follower whose only core node answers in a format it cannot read
/// stops, rather than asking forever or taking it for an expulsion.
#[tokio::test]
async fn a_follower_stops_when_the_core_answers_in_a_format_it_cannot_read() {
    let core_key = SecretKey::generate();
    let core_id = MemberId::from(core_key.public());
    let endpoint = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .secret_key(core_key)
        .alpns(vec![distlib_net::alpn::MEMBERLOG.to_vec()])
        .bind_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .unwrap()
        .bind()
        .await
        .unwrap();
    let core_addr = NodeAddr {
        relay: None,
        direct: endpoint.bound_sockets().into_iter().collect(),
    };
    let core = Router::builder(endpoint)
        .accept(distlib_net::alpn::MEMBERLOG, AnswersInANewerFormat)
        .spawn();

    let follower = Peer::start_with(
        SecretKey::generate(),
        vec![core_id],
        vec![(core_id, core_addr)],
    )
    .await;
    let mut upgrade_required = follower.node.subscribe_upgrade_required();
    let why = *tokio::time::timeout(
        Duration::from_secs(15),
        upgrade_required.wait_for(Option::is_some),
    )
    .await
    .expect("the follower to stop")
    .unwrap();

    assert_eq!(why, Some(UpgradeRequired::Undecodable { at: 0 }));
    tokio::select! {
        () = follower.node.expelled() => panic!("an unreadable answer is not a refusal"),
        () = tokio::time::sleep(Duration::from_millis(200)) => {}
    }
    let _ = core.shutdown().await;
}

/// 5d-8: a follower whose build speaks only protocol 1 applies the raise to
/// 2, stops there, and says so. Nothing after the raise is applied: it may be
/// under rules this build does not know. The follower starts once both raises
/// are in the log, so it reads them in one page and has to stop inside it.
#[tokio::test]
async fn a_follower_stops_at_a_raise_beyond_its_build() {
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |m| {
        m.group_id().is_some()
    })
    .await;
    let follower_key = SecretKey::generate();
    let follower_id = MemberId::from(follower_key.public());
    let propose = |event| founder.node.propose(event, &founder.secret);
    propose(MembershipEvent::MemberAdded {
        member: MemberProfile {
            member_id: follower_id,
            display_name: "follower".to_owned(),
        },
    })
    .await
    .unwrap();
    propose(MembershipEvent::ProtocolSupported {
        member: founder.id,
        max: 3,
    })
    .await
    .unwrap();
    propose(MembershipEvent::ProtocolRaised { to: 2 })
        .await
        .unwrap();
    let raised_to_2 = log_length(&founder).unwrap();
    propose(MembershipEvent::ProtocolRaised { to: 3 })
        .await
        .unwrap();

    let follower = Peer::start_with(
        follower_key,
        vec![founder.id],
        vec![(founder.id, founder.addr.clone())],
    )
    .await;
    let mut upgrade_required = follower.node.subscribe_upgrade_required();
    let why = *tokio::time::timeout(
        Duration::from_secs(15),
        upgrade_required.wait_for(Option::is_some),
    )
    .await
    .expect("the follower to stop")
    .unwrap();

    assert_eq!(
        why,
        Some(UpgradeRequired::Protocol {
            group: 2,
            at: raised_to_2
        })
    );
    assert_eq!(follower.node.followed_upto(), raised_to_2);
    assert_eq!(follower.node.membership().protocol(), 2);
}

/// Has `founder`, of a build that speaks only protocol 1, say it speaks 2 and
/// raise the group to it, as a newer build would; returns the raise's index.
async fn raise_past_this_build(founder: &Peer) -> u64 {
    let propose = |event| founder.node.propose(event, &founder.secret);
    propose(MembershipEvent::ProtocolSupported {
        member: founder.id,
        max: 2,
    })
    .await
    .unwrap();
    propose(MembershipEvent::ProtocolRaised { to: 2 })
        .await
        .unwrap();
    log_length(founder).unwrap()
}

/// #183: a follower stopped at a raise is stopped from the moment it
/// restarts, before it has asked anyone anything: custody keeps every copy on
/// that signal, so it must not be missing while the core is out of reach.
#[tokio::test]
async fn a_follower_stopped_at_a_raise_says_so_from_the_moment_it_restarts() {
    let (founder, follower) = a_founder_and_a_follower().await;
    let raised_at = raise_past_this_build(&founder).await;
    let mut upgrade_required = follower.node.subscribe_upgrade_required();
    tokio::time::timeout(
        Duration::from_secs(10),
        upgrade_required.wait_for(Option::is_some),
    )
    .await
    .expect("the follower to stop")
    .unwrap();
    founder.shutdown().await;

    let follower = follower
        .restart_with_core(vec![(founder.id, founder.addr.clone())])
        .await;

    assert_eq!(
        follower.node.upgrade_required(),
        Some(UpgradeRequired::Protocol {
            group: 2,
            at: raised_at
        })
    );
    follower.shutdown().await;
}

/// #183: a voter whose group has passed its build — a core node restarted on
/// an older binary — takes no seat, and says it has to be upgraded.
#[tokio::test]
async fn a_voter_whose_group_has_passed_its_build_takes_no_seat_on_restart() {
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |m| {
        m.group_id().is_some()
    })
    .await;
    raise_past_this_build(&founder).await;
    wait_for(&founder, "the raise to apply", |m| m.protocol() == 2).await;

    let founder = founder.restart(vec![]).await;

    // Long enough for the role task to have taken a seat, had it meant to.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(founder.node.raft().is_none(), "no seat");
    assert!(matches!(
        founder.node.upgrade_required(),
        Some(UpgradeRequired::Protocol { group: 2, .. })
    ));
    founder.shutdown().await;
}

/// #211: a voter that a newer build ran before still says it speaks that
/// build's protocol, and the leader would count it in on a raise it cannot
/// follow. Run by this build again, it takes no seat, and says why.
#[tokio::test]
async fn a_voter_a_newer_build_ran_before_takes_no_seat_on_restart() {
    let founder = Peer::start(SecretKey::generate(), vec![]).await;
    founder
        .node
        .init_group(
            vec![(founder.profile("founder"), founder.addr.clone())],
            Default::default(),
            &founder.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the founding event to apply", |m| {
        m.group_id().is_some()
    })
    .await;
    let newer = PROTOCOL_MAX + 1;
    // What the newer build's announcer said.
    tokio::select! {
        () = announce_protocol_support(&founder.node, &founder.secret, newer) => unreachable!(),
        () = wait_for(&founder, "the newer build's support", |m| m.speaks(&founder.id, newer)) => {}
    }

    let founder = founder.restart(vec![]).await;

    assert!(matches!(
        founder.node.upgrade_required(),
        Some(UpgradeRequired::SpokeNewer { protocol, .. }) if protocol == newer
    ));
    // Long enough for the role task to have taken a seat, had it meant to.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(founder.node.raft().is_none(), "no seat, so no vote");
    founder.shutdown().await;
}

/// #211: a follower whose own record comes to say more than its build
/// speaks stops following, as at a raise.
#[tokio::test]
async fn a_follower_whose_record_says_a_newer_protocol_stops() {
    let (founder, follower) = a_founder_and_a_follower().await;
    let newer = PROTOCOL_MAX + 1;
    let mut upgrade_required = follower.node.subscribe_upgrade_required();
    tokio::select! {
        () = announce_protocol_support(&follower.node, &follower.secret, newer) => unreachable!(),
        stopped = tokio::time::timeout(
            Duration::from_secs(10),
            upgrade_required.wait_for(Option::is_some),
        ) => {
            stopped.expect("the follower to stop").unwrap();
        }
    }
    assert!(matches!(
        follower.node.upgrade_required(),
        Some(UpgradeRequired::SpokeNewer { protocol, .. }) if protocol == newer
    ));
    follower.shutdown().await;
    founder.shutdown().await;
}

/// #183: a raise waits for Raft's voters, not only the core the log asks for.
/// The founder, of a build that speaks protocol 1 only, hands the core to a
/// member that speaks 2 and is stopped, so Raft can never promote it: the
/// founder stays the only voter. The fold would take a raise now; the leader
/// refuses it before anything is written, its own and one forwarded to it.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_raise_waits_for_a_voter_that_is_leaving_the_core() {
    let (founder, successor) = a_founder_and_a_follower().await;
    let bystander_key = SecretKey::generate();
    let bystander_id = MemberId::from(bystander_key.public());
    founder
        .node
        .propose(
            MembershipEvent::MemberAdded {
                member: MemberProfile {
                    member_id: bystander_id,
                    display_name: "bystander".to_owned(),
                },
            },
            &founder.secret,
        )
        .await
        .unwrap();
    let bystander = Peer::start_with(
        bystander_key,
        vec![founder.id],
        vec![(founder.id, founder.addr.clone())],
    )
    .await;
    wait_for(&bystander, "the bystander to follow", |m| {
        m.is_member(&bystander_id)
    })
    .await;
    // Proposed against what it has seen, so it must have seen the admission.
    wait_for(&successor, "the successor to see the bystander", |m| {
        m.is_member(&bystander_id)
    })
    .await;
    successor
        .node
        .propose(
            MembershipEvent::ProtocolSupported {
                member: successor.id,
                max: 2,
            },
            &successor.secret,
        )
        .await
        .unwrap();
    wait_for(&founder, "the successor's support", |m| {
        m.speaks(&successor.id, 2)
    })
    .await;
    successor.shutdown().await;
    founder
        .node
        .propose(
            MembershipEvent::CoreGroupChanged {
                core: vec![(successor.id, successor.addr.clone())],
            },
            &founder.secret,
        )
        .await
        .unwrap();
    assert!(!founder.node.membership().is_core(&founder.id));
    // The reconciler writes the successor in as a learner on its own time;
    // promoting it needs it caught up, so nothing else is written after that.
    until_upto(PATIENTLY, "the successor to be a learner", || {
        let metrics = founder.node.raft().unwrap().metrics();
        let seen = metrics.borrow();
        seen.membership_config
            .nodes()
            .any(|(id, _)| *id == RawMemberId::from(successor.id))
            && seen.last_applied >= *seen.membership_config.log_id()
    })
    .await;
    let written = log_length(&founder);

    for proposer in [&founder, &bystander] {
        let raised = proposer
            .node
            .propose(MembershipEvent::ProtocolRaised { to: 2 }, &proposer.secret)
            .await;

        assert!(
            matches!(
                raised,
                Err(NodeError::Event(ConsensusError::VoterLacksProtocol { member, protocol: 2 }))
                    if member == founder.id
            ),
            "{raised:?}"
        );
    }
    assert_eq!(log_length(&founder), written, "nothing written");
    bystander.shutdown().await;
    founder.shutdown().await;
}

/// A proposal refused as stale is sent again, and answered `Ok` only once it
/// is in effect (6g-8i3). The founder's pledges and the follower's race, so
/// the log holds refused entries beside the accepted ones: more entries than
/// the two a round that never raced would write.
#[tokio::test]
async fn a_proposal_refused_as_stale_is_answered_ok_only_once_in_effect() {
    let (founder, follower) = a_founder_and_its_follower().await;
    let applied = || {
        founder
            .node
            .raft()
            .expect("the founder runs raft")
            .metrics()
            .borrow()
            .last_applied
            .map_or(0, |log_id| log_id.index)
    };
    let before = applied();

    const ROUNDS: u64 = 10;
    for round in 0..ROUNDS {
        let pledge = PLEDGE + ROUNDS + round;
        let (founders, followers) = tokio::join!(
            founder.node.propose(
                MembershipEvent::PledgeChanged {
                    member: founder.id,
                    pledge_bytes: PLEDGE + round,
                },
                &founder.secret,
            ),
            follower.node.propose(
                MembershipEvent::PledgeChanged {
                    member: follower.id,
                    pledge_bytes: pledge,
                },
                &follower.secret,
            )
        );
        founders.unwrap();
        followers.unwrap();
        let now = follower
            .node
            .membership()
            .member(&follower.id)
            .map(|record| record.pledge_bytes);
        assert_eq!(
            now,
            Some(pledge),
            "round {round}: answered Ok, not in effect"
        );
    }
    assert!(
        applied() - before > 2 * ROUNDS,
        "no proposal was refused as stale, so nothing raced"
    );
    follower.shutdown().await;
    founder.shutdown().await;
}
