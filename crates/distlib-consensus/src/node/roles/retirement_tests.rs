//! Standing down, and taking a seat again, from the log alone.

#![allow(clippy::unwrap_used)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use distlib_core::NodeAddr;
use distlib_net::{AddressBook, AllowlistHooks, Connections, Directory};
use iroh::{Endpoint, SecretKey};
use openraft::{
    CommittedLeaderId, Entry, EntryPayload, LogId, Membership, StoredMembership,
    storage::RaftStateMachine,
};
use redb::Database;

use super::*;
use crate::{
    event::{MemberProfile, MembershipEvent, Timestamp},
    node::enforcement::follow_membership,
    signed::SignedEvent,
};

fn promotion_history() -> (SecretKey, MemberId, MemberId, Vec<(u64, SignedEvent)>) {
    let old = SecretKey::from_bytes(&[21; 32]);
    let promoted = SecretKey::from_bytes(&[22; 32]);
    let teacher = MemberId::from(old.public());
    let me = MemberId::from(promoted.public());
    let expelled = MemberId::from(SecretKey::from_bytes(&[23; 32]).public());
    let profile = |member_id| MemberProfile {
        member_id,
        display_name: "member".into(),
    };
    let founding = MembershipEvent::found(
        vec![(profile(teacher), NodeAddr::default())],
        Default::default(),
        Timestamp::from_millis(1),
    )
    .unwrap();
    let events = vec![
        (&old, founding),
        (
            &old,
            MembershipEvent::MemberAdded {
                member: profile(me),
            },
        ),
        (
            &old,
            MembershipEvent::MemberAdded {
                member: profile(expelled),
            },
        ),
        (
            &old,
            MembershipEvent::MemberExpelled {
                member: expelled,
                reason: "removed".into(),
            },
        ),
        (
            &old,
            MembershipEvent::CoreGroupChanged {
                core: vec![(me, NodeAddr::default())],
            },
        ),
        // A later address change must not replace the predecessor of this
        // promotion with the newly promoted node itself.
        (
            &promoted,
            MembershipEvent::CoreGroupChanged {
                core: vec![(
                    me,
                    NodeAddr::default().with_direct(([127, 0, 0, 1], 1234).into()),
                )],
            },
        ),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, (key, event))| {
        let at = i as u64 + 1;
        (
            at,
            SignedEvent::sign(key, event, Timestamp::from_millis(at), at - 1).unwrap(),
        )
    })
    .collect();
    (promoted, teacher, expelled, events)
}

#[tokio::test]
async fn promotion_does_not_trust_an_expelled_predecessor() {
    let (key, teacher, _, mut events) = promotion_history();
    let me = MemberId::from(key.public());
    // The teacher was recorded when it promoted this node. Expelling it
    // afterward must remove its authority even though the predecessor is
    // still remembered, including after a restart before seating.
    events.push((
        7,
        SignedEvent::sign(
            &key,
            MembershipEvent::MemberExpelled {
                member: teacher,
                reason: "former voter expelled".into(),
            },
            Timestamp::from_millis(7),
            6,
        )
        .unwrap(),
    ));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("expelled-predecessor.redb");
    let state = StateMachineStore::open(&path).unwrap();
    for verdict in state.apply_followed(7, &events).await.unwrap() {
        verdict.unwrap();
    }
    assert!(!state.membership().is_member(&teacher));
    drop(state);
    let state = StateMachineStore::open(&path).unwrap();
    let promotion = state.prepare_promotion(me).await.unwrap();
    assert_eq!(promotion.voters, BTreeSet::from([me]));
    assert_eq!(state.promotion().unwrap().voters, promotion.voters);
}

#[tokio::test]
async fn promotion_trust_ignores_referrals_and_keeps_the_signed_predecessor_after_restart() {
    let (key, teacher, expelled, events) = promotion_history();
    let me = MemberId::from(key.public());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("authority.redb");
    let state = StateMachineStore::open(&path).unwrap();
    assert!(
        state
            .apply_followed(6, &events)
            .await
            .unwrap()
            .iter()
            .all(|v| v.is_ok())
    );
    drop(state);
    let db = Arc::new(Database::create(&path).unwrap());
    let state = StateMachineStore::from_database(Arc::clone(&db)).unwrap();
    let endpoint = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(key)
        .relay_mode(iroh::endpoint::RelayMode::Disabled)
        .bind_addr(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
        .unwrap()
        .bind()
        .await
        .unwrap();
    let connections = Connections::new();
    let role = Role {
        me,
        config: Arc::new(
            Config {
                enable_tick: false,
                ..Default::default()
            }
            .validate()
            .unwrap(),
        ),
        network: RaftNetworkFactoryImpl::new(endpoint.clone(), connections.clone()),
        log: LogStore::from_database(db).unwrap(),
        state_machine: state.clone(),
        client: MemberlogClient::new(
            endpoint.clone(),
            connections,
            AddressBook::default(),
            Directory::default(),
        ),
        // A stale seatless source referred us to an expelled peer, and
        // omitted the legitimate old leader. Neither fact is authority.
        sources: Arc::new(Mutex::new(Sources {
            core: vec![(expelled, NodeAddr::default())],
            leader: Some(expelled),
        })),
        expelled: watch::channel(false).0,
        upgrade_required: watch::channel(None).0,
        raft_stopped: watch::channel(None).0,
        listens: watch::channel(gossip::Hint::MayHaveMissed).1,
        seat: Seat::default(),
        trusted: TrustedCore::default(),
        catch_up: CatchUp::default(),
        follow: RoleTask::default(),
        core_group: RoleTask::default(),
    };
    assert_eq!(take_the_seat(&role).await, Some(6));
    assert_eq!(
        state.promotion().unwrap().voters,
        BTreeSet::from([me, teacher])
    );
    assert!(role.trusted.contains(&teacher));
    assert!(
        !role.trusted.contains(&expelled),
        "referrals cannot grant bootstrap consensus authority"
    );
    stop(&role.core_group);
    role.seat.vacate().unwrap().shutdown().await.unwrap();
    endpoint.close().await;
}

#[tokio::test]
async fn promotion_replay_preserves_the_enforced_allowlist_until_the_boundary() {
    let (key, _, expelled, events) = promotion_history();
    let me = MemberId::from(key.public());
    let dir = tempfile::tempdir().unwrap();
    let mut state = StateMachineStore::open(dir.path().join("replay.redb")).unwrap();
    assert!(
        state
            .apply_followed(6, &events)
            .await
            .unwrap()
            .iter()
            .all(|v| v.is_ok())
    );
    let current = state.membership();
    state.prepare_promotion(me).await.unwrap();
    let entries: Vec<Entry<TypeConfig>> = events
        .into_iter()
        .map(|(at, event)| Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, RawMemberId::from(me)), at),
            payload: EntryPayload::Normal(event),
        })
        .collect();
    // The replayed historical projection still admits the expelled key.
    state.apply(entries[..3].to_vec()).await.unwrap();
    let (writer, mut allowlist) = distlib_net::allowlist(me, current.allowlist());
    let hooks = AllowlistHooks::new(allowlist.clone());
    let (published, mut enforced) = watch::channel(current.clone());
    let observer = tokio::spawn(follow_membership(
        state.clone(),
        CatchUp::default(),
        writer,
        AddressBook::default(),
        hooks,
        published,
    ));
    // Either publication is observable, including an unchanged allowlist
    // replacement. This also catches the two suppression mutations separately.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), async {
            tokio::select! { _ = allowlist.changed() => {}, _ = enforced.changed() => {} }
        })
        .await
        .is_err(),
        "historical replay must not publish membership or its allowlist"
    );
    assert!(!allowlist.is_allowed(&expelled));
    assert_eq!(*enforced.borrow(), current);
    state.apply(entries[3..].to_vec()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), enforced.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*enforced.borrow(), current);
    assert!(!allowlist.is_allowed(&expelled));
    observer.abort();
}

#[tokio::test]
async fn promotion_authority_survives_restart_and_expires_after_raft_catches_up() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("promotion.redb");
    let mut store = StateMachineStore::open(&path).unwrap();
    let key = SecretKey::from_bytes(&[1; 32]);
    let me = MemberId::from(key.public());
    let teacher = MemberId::from(SecretKey::from_bytes(&[2; 32]).public());
    let event = MembershipEvent::found(
        vec![(
            crate::MemberProfile {
                member_id: me,
                display_name: "me".into(),
            },
            NodeAddr::default(),
        )],
        Default::default(),
        Timestamp::from_millis(1),
    )
    .unwrap();
    let signed = SignedEvent::sign(&key, event, Timestamp::from_millis(1), 0).unwrap();
    let founded = Entry {
        log_id: LogId::new(CommittedLeaderId::new(1, RawMemberId::from(me)), 10),
        payload: EntryPayload::Normal(signed),
    };
    store.apply([founded.clone()]).await.unwrap();
    store.prepare_promotion(me).await.unwrap();
    drop(store);
    let mut store = StateMachineStore::open(&path).unwrap();
    assert!(
        starts_as_core(&store, me, &[]),
        "resume even in the blank window"
    );
    let promotion = store.promotion().unwrap();
    assert_eq!(promotion.at, 10);
    assert_eq!(promotion.voters, BTreeSet::from([me]));
    store.apply([founded]).await.unwrap();
    assert!(store.membership().group_id().is_some());
    assert!(
        store.promotion().is_some(),
        "old founded state does not close replay trust"
    );
    let replayed = configuration(5, vec![vec![teacher]]);
    store
        .apply([Entry {
            log_id: *replayed.log_id().as_ref().unwrap(),
            payload: EntryPayload::Membership(replayed.membership().clone()),
        }])
        .await
        .unwrap();
    assert!(
        store.promotion().is_some(),
        "nor does a Raft configuration from before the promotion"
    );
    let membership = configuration(11, vec![vec![teacher]]);
    store
        .apply([Entry {
            log_id: *membership.log_id().as_ref().unwrap(),
            payload: EntryPayload::Membership(membership.membership().clone()),
        }])
        .await
        .unwrap();
    assert!(store.promotion().is_none());
    drop(store);
    assert!(
        StateMachineStore::open(&path)
            .unwrap()
            .promotion()
            .is_none()
    );
}

/// Only a node that once voted, and that the log has expelled, waits on a
/// restart for its cleanup rather than following.
#[tokio::test]
async fn only_an_expelled_former_voter_starts_retired_and_expelled() {
    let dir = tempfile::tempdir().unwrap();
    let (promoted, teacher, expelled, events) = promotion_history();
    let me = MemberId::from(promoted.public());
    let mut store = StateMachineStore::open(dir.path().join("expelled.redb")).unwrap();
    store
        .apply_followed(events.len() as u64, &events)
        .await
        .unwrap();
    assert!(
        !retired_and_expelled(&store, expelled),
        "never voted: no cleanup to wait for"
    );

    let membership = configuration(events.len() as u64 + 1, vec![vec![teacher]]);
    store
        .apply([Entry {
            log_id: *membership.log_id().as_ref().unwrap(),
            payload: EntryPayload::Membership(membership.membership().clone()),
        }])
        .await
        .unwrap();
    assert!(retired_and_expelled(&store, expelled));
    assert!(!retired_and_expelled(&store, me), "still a member");
}

/// #194 finding 2: a follower that crashed after following its promotion,
/// before preparing it, starts as a follower; once Raft lists it, as a
/// learner on its way to voting, it starts as core.
#[tokio::test]
async fn a_promotion_followed_but_not_prepared_starts_as_a_follower() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("followed.redb");
    let (promoted, teacher, _, events) = promotion_history();
    let me = MemberId::from(promoted.public());
    let store = StateMachineStore::open(&path).unwrap();
    store
        .apply_followed(events.len() as u64, &events)
        .await
        .unwrap();
    drop(store);
    let mut store = StateMachineStore::open(&path).unwrap();
    assert!(store.membership().is_core(&me));
    assert!(store.promotion().is_none());
    assert!(!starts_as_core(&store, me, &[]), "no Raft knows it");

    let voters = BTreeSet::from([RawMemberId::from(teacher)]);
    let nodes: BTreeMap<_, _> = [teacher, me]
        .into_iter()
        .map(|member| (RawMemberId::from(member), NodeAddr::default()))
        .collect();
    store
        .apply([Entry {
            log_id: LogId::new(
                CommittedLeaderId::new(1, RawMemberId::from(teacher)),
                events.len() as u64 + 1,
            ),
            payload: EntryPayload::Membership(Membership::new(vec![voters], nodes)),
        }])
        .await
        .unwrap();
    assert!(starts_as_core(&store, me, &[]), "a learner on its way");
}

fn configuration(
    index: u64,
    voters: Vec<Vec<MemberId>>,
) -> StoredMembership<RawMemberId, NodeAddr> {
    let configs: Vec<BTreeSet<_>> = voters
        .into_iter()
        .map(|ids| ids.into_iter().map(RawMemberId::from).collect())
        .collect();
    let nodes: BTreeMap<_, _> = configs
        .iter()
        .flatten()
        .map(|id| (*id, NodeAddr::default()))
        .collect();
    StoredMembership::new(
        Some(LogId::new(
            CommittedLeaderId::new(1, RawMemberId::default()),
            index,
        )),
        Membership::new(configs, nodes),
    )
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // One restart scenario, kept in execution order.
async fn retirement_waits_for_durable_uniform_removal_and_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retirement.redb");
    let mut store = StateMachineStore::open(&path).unwrap();
    let key = SecretKey::from_bytes(&[1; 32]);
    let old = MemberId::from(key.public());
    let new = MemberId::from(SecretKey::from_bytes(&[2; 32]).public());
    let profile = |id| crate::MemberProfile {
        member_id: id,
        display_name: "member".into(),
    };
    let founded = MembershipEvent::found(
        vec![(profile(old), NodeAddr::default())],
        Default::default(),
        Timestamp::from_millis(1),
    )
    .unwrap();
    let events = [
        founded,
        MembershipEvent::MemberAdded {
            member: profile(new),
        },
        MembershipEvent::CoreGroupChanged {
            core: vec![(new, NodeAddr::default())],
        },
    ];
    for (index, event) in events.into_iter().enumerate() {
        let signed = SignedEvent::sign(
            &key,
            event,
            Timestamp::from_millis(1),
            store.membership().changed_at(),
        )
        .unwrap();
        let results = store
            .apply([Entry {
                log_id: LogId::new(
                    CommittedLeaderId::new(1, RawMemberId::from(old)),
                    index as u64 + 1,
                ),
                payload: EntryPayload::Normal(signed),
            }])
            .await
            .unwrap();
        assert!(results.iter().all(|result| result.is_ok()));
    }
    let wanted = store.membership();
    assert!(!wanted.is_core(&old));
    let at = wanted.changed_at();
    let old_config = configuration(at + 1, vec![vec![old, new]]);
    let joint = configuration(at + 2, vec![vec![old, new], vec![new]]);
    let final_config = configuration(at + 3, vec![vec![new]]);
    assert!(!may_retire(&wanted, &StoredMembership::default(), old, at));
    assert!(!may_retire(&wanted, &old_config, old, at));
    assert!(!may_retire(&wanted, &joint, old, at));
    assert!(may_retire(&wanted, &final_config, old, at));
    assert!(
        !may_retire(&wanted, &final_config, old, at + 10),
        "historical replay must not retire a new seat"
    );

    let mut changes = store.raft_membership();
    store
        .apply([Entry {
            log_id: *old_config.log_id().as_ref().unwrap(),
            payload: EntryPayload::Membership(old_config.membership().clone()),
        }])
        .await
        .unwrap();
    assert!(
        changes.has_changed().unwrap(),
        "Raft-only entries must wake retirement"
    );
    assert_eq!(*changes.borrow_and_update(), old_config);
    drop(changes);
    drop(store);
    let mut store = StateMachineStore::open(&path).unwrap();
    assert!(
        starts_as_core(&store, old, &[]),
        "pending removal must resume voting after restart"
    );
    assert_eq!(*store.raft_membership().borrow(), old_config);
    store
        .apply([Entry {
            log_id: *final_config.log_id().as_ref().unwrap(),
            payload: EntryPayload::Membership(final_config.membership().clone()),
        }])
        .await
        .unwrap();
    assert!(
        !starts_as_core(&store, old, &[(old, NodeAddr::default())]),
        "a completed removal overrides stale bootstrap config"
    );
    assert!(may_retire(
        &store.membership(),
        &store.raft_membership().borrow(),
        old,
        at
    ));
}
