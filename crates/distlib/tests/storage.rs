//! The storage limit (5b-3a): what this node keeps, counted against
//! `[storage] limit_bytes`, and what may not grow past it.

#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

use std::{num::NonZeroU64, path::Path, time::Duration};

use axum::body::Body;
use distlib::Runtime;
use distlib_api::{Api, uploads::UploadError};
use distlib_core::{Config, ContentHash, DataDir, FileRecord, Item, ItemId, KeepReason, MemberId};
use distlib_custody::{FreeSpace, Room, Storage, StorageError, StorageSources};
use iroh::SecretKey;
use serde_json::{Value, json};
use tempfile::TempDir;

mod common;
use common::{
    PLEDGE, api, collecting, config, found, group_settings, init_logging, until, until_released,
    until_within,
};

/// A group of one, founded, with its catalogue open and `limit` bytes of
/// storage.
async fn founded_alone(dir: &Path, limit: u64) -> (Runtime, Api) {
    let key = SecretKey::generate();
    let id = MemberId::from(key.public());
    let mut solo_config = config(&[id]);
    solo_config.storage.limit_bytes = NonZeroU64::new(limit);
    founded_alone_with(dir, &key, &solo_config).await
}

/// [`founded_alone`] as `solo_config` says, by `key`.
async fn founded_alone_with(dir: &Path, key: &SecretKey, solo_config: &Config) -> (Runtime, Api) {
    let runtime = Runtime::start(key, solo_config, &DataDir::new(dir.join("solo")))
        .await
        .unwrap();
    found(&[&runtime], &[(key, PLEDGE)], &group_settings()).await;
    runtime.catalogue().ready().await;
    let api = api(&runtime, key);
    (runtime, api)
}

/// Adds a file of `size` bytes, its bytes told apart by `seed`.
async fn add_a_file(api: &Api, dir: &Path, seed: u8, size: usize) -> Result<Value, String> {
    let path = dir.join(format!("book-{seed}.epub"));
    std::fs::write(&path, vec![seed; size]).unwrap();
    api.call(
        "library.add",
        Some(json!({ "kind": "ebook", "files": [path], "title": format!("Book {seed}") })),
    )
    .await
    .map_err(|error| error.to_string())
}

async fn storage(api: &Api) -> Value {
    api.call("node.status", None).await.unwrap()["storage"].clone()
}

/// Storage of `runtime`'s blobs under `limit`, none when 0, keeping
/// `min_free` percent of `dir`'s volume free.
fn storage_of(runtime: &Runtime, dir: &Path, limit: u64, min_free: u8) -> Storage {
    Storage::new(
        NonZeroU64::new(limit),
        FreeSpace {
            dir: dir.to_owned(),
            min_free: min_free.try_into().unwrap(),
        },
        StorageSources {
            me: runtime.node().id(),
            blobs: runtime.blobs().clone(),
            store: runtime.store().clone(),
            holdings: runtime.catalogue().holdings().clone(),
            availability: runtime.availability().clone(),
            membership: runtime.node().subscribe(),
        },
    )
}

fn item(seed: u8) -> ItemId {
    ItemId::from_bytes([seed; 32])
}

/// A blob nobody has.
fn blob(seed: u8) -> ContentHash {
    ContentHash::from_bytes([seed; 32])
}

/// What is added counts as own; an add that would take own past the limit is
/// refused, one up to it is not, and one that adds nothing new goes through
/// even over it.
#[tokio::test]
async fn an_add_that_would_grow_own_past_the_limit_is_refused() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (runtime, api) = founded_alone(dir.path(), 1_000).await;

    add_a_file(&api, dir.path(), 1, 600).await.unwrap();
    assert_eq!(
        storage(&api).await,
        json!({
            "limit_bytes": 1_000,
            "own_bytes": 600,
            "custody_bytes": 0,
            "emergency_bytes": 0,
            "cache_bytes": 0,
            "mandatory_over_limit": false,
            "last_collection_at": null,
            // Checked only by a server, and there is none here (6g-8f).
            "unpublished_own_items": null,
        })
    );

    let refused = add_a_file(&api, dir.path(), 2, 600).await.unwrap_err();
    assert!(refused.contains("storage limit of 1000 bytes"), "{refused}");
    assert_eq!(storage(&api).await["own_bytes"], 600, "nothing kept");
    // Exactly up to the limit is within it.
    add_a_file(&api, dir.path(), 3, 400).await.unwrap();
    assert_eq!(storage(&api).await["own_bytes"], 1_000);

    // The limit lowered under what is kept already: the same file again
    // grows nothing, so it goes through, and the status says it is over.
    let lowered = Api {
        storage: storage_of(&runtime, dir.path(), 500, 0),
        ..api
    };
    let again = add_a_file(&lowered, dir.path(), 1, 600).await.unwrap();
    assert_eq!(again["created"], false);
    assert_eq!(storage(&lowered).await["mandatory_over_limit"], true);

    runtime.shutdown().await;
}

/// Adds admitted at once count each other (#310's finding 3): four of 400
/// bytes under a limit of 1,000, and exactly two are kept.
#[tokio::test(flavor = "multi_thread")]
async fn adds_at_once_count_each_other_against_the_limit() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (runtime, api) = founded_alone(dir.path(), 1_000).await;

    let mut adds = tokio::task::JoinSet::new();
    for seed in 1..=4 {
        let (api, dir) = (api.clone(), dir.path().to_owned());
        adds.spawn(async move { add_a_file(&api, &dir, seed, 400).await });
    }
    let added = adds.join_all().await;

    assert_eq!(
        added.iter().filter(|added| added.is_ok()).count(),
        2,
        "{added:?}"
    );
    assert_eq!(storage(&api).await["own_bytes"], 800);
    runtime.shutdown().await;
}

/// An add counts a custody fetch on its way (#310's finding 3): with 600
/// bytes of custody admitted and none of it here yet, 600 more of own would
/// go past a limit of 1,000.
#[tokio::test]
async fn an_add_counts_custody_on_its_way() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (runtime, api) = founded_alone(dir.path(), 1_000).await;
    let storage = storage_of(&runtime, dir.path(), 1_000, 0);
    let api = Api {
        storage: storage.clone(),
        ..api
    };
    let blobs = runtime.blobs();
    // Tagged before room is made, as custody does.
    blobs
        .keep(KeepReason::Custody, item(1), blob(1))
        .await
        .unwrap();
    let (room, fetching) = storage
        .make_room_if_it_fits(item(1), [(blob(1), 600)])
        .await
        .unwrap();
    assert_eq!(room, Room::Made);

    let refused = add_a_file(&api, dir.path(), 2, 600).await.unwrap_err();
    assert!(refused.contains("storage limit of 1000 bytes"), "{refused}");

    // The fetch fails and custody lets go: there is room again.
    drop(fetching);
    blobs
        .release(KeepReason::Custody, item(1), blob(1))
        .await
        .unwrap();
    add_a_file(&api, dir.path(), 2, 600).await.unwrap();
    runtime.shutdown().await;
}

/// Fetches admitted together count each other before any of their bytes
/// arrive (C51), a blob two of them want once, and one that has ended counts
/// no more and wakes custody that came up short meanwhile.
#[tokio::test]
async fn admitted_fetches_count_each_other_until_they_end() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (runtime, _api) = founded_alone(dir.path(), 1_000).await;
    let storage = storage_of(&runtime, dir.path(), 1_000, 0);

    let (room, first) = storage
        .make_room_if_it_fits(item(1), [(blob(1), 600)])
        .await
        .unwrap();
    assert_eq!(room, Room::Made);
    let (room, _) = storage
        .make_room_if_it_fits(item(3), [(blob(1), 600)])
        .await
        .unwrap();
    assert_eq!(room, Room::Made, "the same blob counts once");
    let room_made = storage.room_made();
    let (room, _) = storage
        .make_room_if_it_fits(item(2), [(blob(2), 600)])
        .await
        .unwrap();
    assert_eq!(room, Room::Short(200));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), room_made.notified())
            .await
            .is_err(),
        "the refused admission's own end makes no room"
    );

    // Custody, short while the first is in flight, hears when it ends.
    drop(first);
    tokio::time::timeout(Duration::from_secs(5), room_made.notified())
        .await
        .expect("custody is woken when a fetch in flight ends");
    let (room, _) = storage
        .make_room_if_it_fits(item(2), [(blob(2), 600)])
        .await
        .unwrap();
    assert_eq!(room, Room::Made);

    runtime.shutdown().await;
}

/// A fetch or an import that would leave the volume short of its free space
/// is refused, counting the bytes the admitted ones have still to write; a
/// file already here writes nothing, so it is never refused.
#[tokio::test]
async fn what_would_leave_the_volume_short_is_refused() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (runtime, api) = founded_alone(dir.path(), 0).await;
    let added = add_a_file(&api, dir.path(), 1, 600).await.unwrap();
    let storage = storage_of(&runtime, dir.path(), 0, 0);
    // Three fifths, so a second does not fit beside the first, whatever else
    // writes to this volume meanwhile.
    let most = fs4::available_space(dir.path()).unwrap() / 5 * 3;

    let (_, first) = storage
        .make_room(item(1), KeepReason::Cache, [(blob(1), most)])
        .await
        .unwrap();
    let refused = storage
        .make_room(item(2), KeepReason::Cache, [(blob(2), most)])
        .await
        .unwrap_err();
    assert!(matches!(refused, StorageError::NoSpace { .. }), "{refused}");
    let refused = storage.reserve_for_file(most).await.unwrap_err();
    assert!(matches!(refused, StorageError::NoSpace { .. }), "{refused}");
    // Sizes that add up past what a u64 holds do not wrap around to fit.
    let half = u64::MAX / 2 + 1;
    let refused = storage
        .make_room(
            item(3),
            KeepReason::Cache,
            [(blob(3), half), (blob(4), half)],
        )
        .await
        .unwrap_err();
    assert!(matches!(refused, StorageError::NoSpace { .. }), "{refused}");
    let own: ItemId = serde_json::from_value(added["item_id"].clone()).unwrap();
    let here = runtime
        .blobs()
        .kept_for(KeepReason::Own, own)
        .await
        .unwrap();
    let admitted = storage
        .make_room(own, KeepReason::Cache, [(here[0], u64::MAX)])
        .await;
    assert!(
        admitted.is_ok(),
        "a file already here writes nothing: {admitted:?}"
    );

    drop(first);
    let importing = storage.reserve_for_file(most).await.unwrap();
    assert!(
        storage
            .make_room(item(2), KeepReason::Cache, [(blob(2), most)])
            .await
            .is_err()
    );
    drop(importing);
    let admitted = storage
        .make_room(item(2), KeepReason::Cache, [(blob(2), most)])
        .await;
    assert!(admitted.is_ok(), "{admitted:?}");

    runtime.shutdown().await;
}

/// **Room held at a download's destination counts against the next write**
/// (#280): two that fit one at a time do not both get through, whether the
/// second is another export or a write to the blob store, and the room comes
/// back once the first lets it go, done or failed.
#[tokio::test]
async fn room_held_at_a_destination_counts_until_it_is_let_go() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (runtime, _api) = founded_alone(dir.path(), 0).await;
    let storage = storage_of(&runtime, dir.path(), 0, 0);
    let two_thirds = fs4::available_space(dir.path()).unwrap() / 3 * 2;

    let first = storage.reserve_at(dir.path(), two_thirds).await.unwrap();
    let second = storage.reserve_at(dir.path(), two_thirds).await;
    assert!(
        matches!(second, Err(StorageError::NoSpace { .. })),
        "{second:?}"
    );
    let upload = storage.reserve_for_file(two_thirds).await;
    assert!(
        matches!(upload, Err(StorageError::NoSpace { .. })),
        "{upload:?}"
    );

    drop(first);
    let _second = storage.reserve_at(dir.path(), two_thirds).await.unwrap();

    runtime.shutdown().await;
}

/// With all of the volume kept free, an add is refused before its file is
/// copied in, and a download of a file already here is refused at its
/// destination, which is held to the same, without writing there.
#[tokio::test]
async fn adds_uploads_and_downloads_keep_the_volume_free() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (runtime, api) = founded_alone(dir.path(), 0).await;
    let added = add_a_file(&api, dir.path(), 1, 600).await.unwrap();
    let full = Api {
        storage: storage_of(&runtime, dir.path(), 0, 100),
        ..api
    };

    let refused = add_a_file(&full, dir.path(), 2, 600).await.unwrap_err();
    assert!(refused.contains("min_free_percent"), "{refused}");
    assert_eq!(storage(&full).await["own_bytes"], 600, "nothing kept");
    let refused = full
        .receive_upload("dune.epub", 600, Body::from(vec![7; 600]))
        .await
        .unwrap_err();
    assert!(
        matches!(refused, UploadError::Storage(StorageError::NoSpace { .. })),
        "{refused}"
    );

    // A download reads the read model, which the add reaches a moment later.
    let item: ItemId = serde_json::from_value(added["item_id"].clone()).unwrap();
    until(
        "the read model has the item",
        || async { runtime.store().item(item).await.unwrap() },
        |stored| stored.is_some(),
    )
    .await;
    let dest = dir.path().join("downloads");
    std::fs::create_dir(&dest).unwrap();
    let started = full
        .call(
            "library.download",
            Some(json!({ "item_id": item, "dest": dest })),
        )
        .await
        .unwrap();
    let task = json!({ "task_id": started["task_id"] });
    let ended = until(
        "the download ends",
        || async { full.call("library.task", Some(task.clone())).await.unwrap() },
        |state| state["state"] != "running",
    )
    .await;
    assert_eq!(ended["state"], "failed", "{ended}");
    assert!(
        ended["error"]
            .as_str()
            .unwrap()
            .contains("min_free_percent"),
        "{ended}"
    );
    assert_eq!(std::fs::read_dir(&dest).unwrap().count(), 0);

    runtime.shutdown().await;
}

/// A download's destination is checked for the bytes the store holds, not
/// the size the catalogue declares, which is any member's word.
#[tokio::test]
async fn a_destination_is_checked_for_the_size_the_store_holds() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (runtime, api) = founded_alone(dir.path(), 0).await;
    let path = dir.path().join("book.epub");
    std::fs::write(&path, vec![7; 600]).unwrap();
    let hash = runtime.catalogue().add_file(&path).await.unwrap().hash;
    let declared = FileRecord {
        blob: hash,
        format: "epub".into(),
        size: 0,
        seq: None,
        disc: None,
        title: None,
        duration: None,
    };
    let mut item = Item::of_files([("book.epub".to_owned(), declared)].into()).unwrap();
    item.title = Some("Declared empty".into());
    runtime
        .blobs()
        .keep(KeepReason::Own, item.id, hash)
        .await
        .unwrap();
    runtime.catalogue().write(&item).await.unwrap();
    until(
        "the read model has the item",
        || async { runtime.store().item(item.id).await.unwrap() },
        |stored| stored.is_some(),
    )
    .await;
    let full = Api {
        storage: storage_of(&runtime, dir.path(), 0, 100),
        ..api
    };

    let dest = dir.path().join("downloads");
    std::fs::create_dir(&dest).unwrap();
    let started = full
        .call(
            "library.download",
            Some(json!({ "item_id": item.id, "dest": dest })),
        )
        .await
        .unwrap();
    let task = json!({ "task_id": started["task_id"] });
    let ended = until(
        "the download ends",
        || async { full.call("library.task", Some(task.clone())).await.unwrap() },
        |state| state["state"] != "running",
    )
    .await;
    assert_eq!(ended["state"], "failed", "{ended}");
    assert_eq!(std::fs::read_dir(&dest).unwrap().count(), 0);

    runtime.shutdown().await;
}

/// What a failed import left in the blob store's `temp` is gone after a
/// restart (6e-0).
#[tokio::test]
async fn a_restart_empties_the_blob_stores_temp() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let key = SecretKey::generate();
    let solo_config = config(&[key.public().into()]);
    let (runtime, api) = founded_alone_with(dir.path(), &key, &solo_config).await;
    runtime.shutdown().await;
    drop((runtime, api));
    let data_dir = DataDir::new(dir.path().join("solo"));
    until_released(&data_dir).await;
    let leftover = data_dir
        .blobs_dir()
        .join("temp")
        .join("an-import-that-failed");
    std::fs::write(&leftover, vec![0; 1_000]).unwrap();

    let runtime = Runtime::start(&key, &solo_config, &data_dir).await.unwrap();

    assert!(!leftover.exists(), "{} was left", leftover.display());
    assert!(
        data_dir.blobs_dir().join("temp").is_dir(),
        "the store makes it again"
    );
    runtime.shutdown().await;
}

/// A store that stops answering stops the node (6e-0): its iroh-docs engine
/// shut down under it, as a failed write leaves it, is reported once three
/// checks ten seconds apart have failed, or once one caught as it stopped
/// has had no answer for two minutes.
#[cfg(feature = "slow-tests")]
#[tokio::test]
async fn a_store_that_stops_answering_is_reported() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let (runtime, _api) = founded_alone(dir.path(), 0).await;
    let docs = runtime
        .catalogue()
        .protocols()
        .into_iter()
        .find(|(alpn, _)| alpn == iroh_docs::ALPN)
        .unwrap()
        .1;

    docs.shutdown().await;

    let failure = tokio::time::timeout(Duration::from_secs(150), runtime.store_failed())
        .await
        .expect("reported within three checks, or one silent one");
    assert!(
        matches!(
            *failure,
            distlib::StoreFailed::Catalogue(_) | distlib::StoreFailed::Silent { .. }
        ),
        "{failure}"
    );
    runtime.shutdown().await;
}

/// A pledge has to leave room under the limit for own items and the cache.
#[tokio::test]
async fn a_pledge_not_below_the_storage_limit_is_refused() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let limit = 2 * PLEDGE;
    let (runtime, api) = founded_alone(dir.path(), limit).await;

    let refused = api
        .call("group.pledge_set", Some(json!({ "bytes": limit })))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains(&format!("storage limit of {limit} bytes")),
        "{refused}"
    );
    api.call("group.pledge_set", Some(json!({ "bytes": limit - 1 })))
        .await
        .unwrap();

    runtime.shutdown().await;
}

/// When the last collection pass began is in the status, once one has.
#[tokio::test]
async fn the_last_collection_pass_is_reported() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let key = SecretKey::generate();
    let (runtime, api) = founded_alone_with(
        dir.path(),
        &key,
        &collecting(config(&[key.public().into()])),
    )
    .await;

    until_within(
        Duration::from_secs(10),
        "a pass every second begins",
        || storage(&api),
        |storage| !storage["last_collection_at"].is_null(),
    )
    .await;

    runtime.shutdown().await;
}
