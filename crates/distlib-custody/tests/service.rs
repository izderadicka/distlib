//! The custody task on its own: the sources are channels this test drives.

#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

use std::{collections::BTreeMap, time::Duration};

use distlib_consensus::{MemberProfile, MembershipEvent, MembershipState, SignedEvent, Timestamp};
use distlib_core::{ContentHash, FileRecord, Item, ItemId, MemberId, NodeAddr};
use distlib_custody::{Custody, CustodySources};
use distlib_store::{Store, StoredItem};
use iroh::SecretKey;
use tokio::sync::{broadcast, watch};

const GB: u64 = 1_000_000_000;

fn sign(key: &SecretKey, event: MembershipEvent, seen: u64) -> SignedEvent {
    SignedEvent::sign(key, event, Timestamp::from_millis(1), seen).unwrap()
}

/// A group of `keys`, founded by the first, with no pledges yet.
fn founded(keys: &[SecretKey]) -> MembershipState {
    let founders = keys
        .iter()
        .map(|key| {
            let member_id = MemberId::from(key.public());
            let display_name = member_id.to_string();
            (
                MemberProfile {
                    member_id,
                    display_name,
                },
                NodeAddr::default(),
            )
        })
        .collect();
    let event =
        MembershipEvent::found(founders, Default::default(), Timestamp::from_millis(1)).unwrap();
    let mut state = MembershipState::new();
    state.apply(1, &sign(&keys[0], event, 0)).unwrap();
    state
}

fn pledge(state: &mut MembershipState, key: &SecretKey) {
    let pledge = MembershipEvent::PledgeChanged {
        member: MemberId::from(key.public()),
        pledge_bytes: 100 * GB,
    };
    let seen = state.changed_at();
    state.apply(seen + 1, &sign(key, pledge, seen)).unwrap();
}

async fn until_custodian_of(custody: &Custody, items: usize, what: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while custody.status().is_none_or(|status| status.items != items) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect(what);
}

/// One item of one file, added by `creator`.
fn an_item(creator: MemberId) -> StoredItem {
    let hash = ContentHash::from_bytes([1; 32]);
    StoredItem {
        item: Item {
            files: BTreeMap::from([(
                "1.epub".to_owned(),
                FileRecord {
                    blob: hash,
                    format: "epub".to_owned(),
                    size: GB,
                    seq: None,
                    disc: None,
                    title: None,
                    duration: None,
                },
            )]),
            ..Item::new(ItemId::from_bytes([1; 32]))
        },
        ratings: BTreeMap::new(),
        reviews: BTreeMap::new(),
        creator,
        last_modified: 1,
    }
}

/// The read model's replay at a start can finish before custody sees the
/// group; custody's first pass must not be lost to it.
#[tokio::test]
async fn a_replay_finished_before_the_start_still_counts() {
    let other = SecretKey::generate();
    let my_key = SecretKey::generate();
    let me = MemberId::from(my_key.public());
    let store = Store::open(None).await.unwrap();
    store
        .upsert_item(an_item(MemberId::from(other.public())))
        .await
        .unwrap();

    let keys = [other, my_key];
    let mut group = founded(&keys);
    keys.iter().for_each(|key| pledge(&mut group, key));
    let (_membership_tx, membership) = watch::channel(group);
    let (_events_tx, events) = broadcast::channel(16);
    let (replays_tx, replays) = watch::channel(());
    replays_tx.send_replace(());

    let custody = Custody::start(
        me,
        CustodySources {
            membership,
            store,
            events,
            replays,
        },
    );
    until_custodian_of(
        &custody,
        1,
        "custody of the one item, from the replay that had finished",
    )
    .await;
    custody.shutdown();
}

/// A new group at its default settings, an hour's settling included: the
/// pledges that bring it enough custodians count at once, the next does not.
#[tokio::test]
async fn pledges_count_at_once_until_there_are_enough_custodians() {
    let keys: Vec<SecretKey> = (0..4).map(|_| SecretKey::generate()).collect();
    let member = |index: usize| MemberId::from(keys[index].public());
    let store = Store::open(None).await.unwrap();
    store.upsert_item(an_item(member(0))).await.unwrap();

    let mut group = founded(&keys);
    let (membership_tx, membership) = watch::channel(group.clone());
    let (_events_tx, events) = broadcast::channel(16);
    let (replays_tx, replays) = watch::channel(());
    replays_tx.send_replace(());
    let custody = Custody::start(
        member(1),
        CustodySources {
            membership,
            store,
            events,
            replays,
        },
    );
    until_custodian_of(&custody, 0, "custody before any pledge").await;

    for key in &keys[..3] {
        pledge(&mut group, key);
        membership_tx.send_replace(group.clone());
    }
    until_custodian_of(&custody, 1, "custodian as soon as it has pledged").await;
    let counted = |index| custody.group().unwrap().pledge_of(member(index));
    tokio::time::timeout(Duration::from_secs(5), async {
        while counted(2) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the third pledge counted at once");

    pledge(&mut group, &keys[3]);
    membership_tx.send_replace(group);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(counted(3), 0, "a fourth pledge waits to settle");
    custody.shutdown();
}
