//! 5c-2a's acceptance (phase 5's D11 and D12): a custodian holding the item
//! passes and nothing is written; one whose bytes changed underneath it fails,
//! its key appears on every node, and its next pass clears the key; an
//! unreachable custodian is skipped; a group founded with `probes` off makes
//! no probes, and neither does a member below the minimum pledge. 5c-2b's:
//! a failed copy that was the item's last real one gets an emergency copy.
//! 5c-2c's: a failure another member recorded is re-checked at its chunk.
//! 5c-3a's: failures from two probers turn a member red on every node, and
//! one prober's alone does not; check now probes a member at once. 5c-3b's:
//! an expulsion with evidence names the failures, within `MAX_REASON`.
//! 5f-4's: a pass clears only the failure of the item that passed. 6b-1's:
//! and only at the chunk the failure was recorded at. 6b-2b's: a damaged copy
//! a download finds is put right from a holder, and withheld and kept while
//! no holder can serve it. 6b-3's: the checks of kept copies find one damaged
//! or deleted, with no download, and after a restart.
//!
//! The founder adds a book; the second member, the only other with a weight,
//! is its custodian and keeps it, and the founder probes it every second.

// Three whole runtimes, a founding election, and a fetch: seconds.
#![cfg(feature = "slow-tests")]
#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

use std::{
    num::{NonZeroU8, NonZeroU32},
    path::{Path, PathBuf},
    time::Duration,
};

use distlib::Runtime;
use distlib_core::{
    Config, ContentHash, CustodyGroup, CustodyItem, DataDir, GroupSettings, ItemId, KeepReason,
    MemberId, ProbeFailure,
};
use distlib_custody::ProbeCounts;
use distlib_sync::RecordedFailure;
use iroh::SecretKey;
use iroh_blobs::store::fs::FsStore;
use serde_json::{Value, json};
use tempfile::TempDir;

mod common;
use common::{
    api, config, download, found_and_settled, init_logging, until, until_projected, until_released,
    until_within,
};

const GB: u64 = 1_000_000_000;
/// The size of a book: well over what the blob store keeps inline, so its
/// bytes are a file of their own.
const BOOK: usize = 1_000_000;

/// The founder's, its book's custodian's and a member with no weight's.
const PLEDGES: [u64; 3] = [100 * GB, 100 * GB, 0];

/// Two copies of everything, the creator's one of them; a probe a second.
fn settings() -> GroupSettings {
    GroupSettings {
        replicas: NonZeroU8::new(2).unwrap(),
        min_pledge_bytes: 0,
        settle_secs: 1,
        probe_every_secs: NonZeroU32::MIN,
        ..GroupSettings::default()
    }
}

struct Node {
    runtime: Runtime,
    key: SecretKey,
    id: MemberId,
    dir: DataDir,
}

impl Node {
    async fn start(key: SecretKey, core: &[MemberId], dir: DataDir) -> Self {
        Self::start_checking(key, core, dir, 0).await
    }

    /// [`Self::start`], reading its kept copies back at `check_percent_per_week`.
    async fn start_checking(
        key: SecretKey,
        core: &[MemberId],
        dir: DataDir,
        check_percent_per_week: u32,
    ) -> Self {
        Self::start_configured(key, core, dir, |config| {
            config.storage.check_percent_per_week = check_percent_per_week;
        })
        .await
    }

    /// Starts it with the test config, beating every second, as `configure`
    /// changes it.
    async fn start_configured(
        key: SecretKey,
        core: &[MemberId],
        dir: DataDir,
        configure: impl FnOnce(&mut Config),
    ) -> Self {
        let mut config = config(core);
        config.availability.beat_interval_secs = NonZeroU32::MIN;
        configure(&mut config);
        let runtime = Runtime::start(&key, &config, &dir).await.unwrap();
        Self {
            runtime,
            id: key.public().into(),
            key,
            dir,
        }
    }

    /// Stops it, and waits until it could start again.
    async fn stop(self) -> (SecretKey, DataDir) {
        self.runtime.shutdown().await;
        drop(self.runtime);
        until_released(&self.dir).await;
        (self.key, self.dir)
    }

    async fn failures(&self) -> Vec<RecordedFailure> {
        self.runtime.catalogue().probe_failures().await.unwrap()
    }

    fn probed(&self) -> ProbeCounts {
        self.runtime.probes().counts()
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, distlib_api::rpc::Error> {
        api(&self.runtime, &self.key)
            .call(method, Some(params))
            .await
    }

    /// Downloads `item` into a directory of its own under `dir`, and answers
    /// with the task as it ended.
    async fn download(&self, item: ItemId, dir: &Path, name: &str) -> Value {
        let dest = dir.join(name);
        std::fs::create_dir_all(&dest).unwrap();
        let started = self
            .call("library.download", json!({ "item_id": item, "dest": dest }))
            .await
            .unwrap();
        let task = json!({ "task_id": started["task_id"] });
        until(
            "the download ends",
            || async { self.call("library.task", task.clone()).await.unwrap() },
            |state| state["state"] != "running",
        )
        .await
    }

    /// Whether its `group.members` says `member` is red.
    async fn says_red(&self, member: MemberId) -> bool {
        let members = self.call("group.members", json!({})).await.unwrap();
        members["members"]
            .as_array()
            .unwrap()
            .iter()
            .any(|listed| listed["member"] == json!(member) && listed["red"] == json!(true))
    }

    /// How many probers' failures of `member` its `group.suspects` lists.
    async fn failed_by(&self, member: MemberId) -> usize {
        let listed = self.call("group.suspects", json!({})).await.unwrap();
        listed["suspects"]
            .as_array()
            .unwrap()
            .iter()
            .find(|suspect| suspect["member"] == json!(member))
            .map_or(0, |suspect| suspect["failures"].as_array().unwrap().len())
    }

    async fn check(&self, member: MemberId) -> Value {
        self.call("group.check", json!({ "member": member }))
            .await
            .unwrap()["outcome"]
            .clone()
    }

    /// Where the blob store keeps `blob`'s bytes.
    fn bytes_of(&self, blob: ContentHash) -> PathBuf {
        self.dir
            .blobs_dir()
            .join("data")
            .join(format!("{blob}.data"))
    }
}

/// The founder, its book's custodian, and a member with no weight, founded
/// with `settings` and `pledges`.
async fn three_nodes(dir: &Path, settings: &GroupSettings, pledges: [u64; 3]) -> [Node; 3] {
    three_nodes_checking(dir, settings, pledges, 0).await
}

/// [`three_nodes`], each reading its kept copies back at
/// `check_percent_per_week`.
async fn three_nodes_checking(
    dir: &Path,
    settings: &GroupSettings,
    pledges: [u64; 3],
    check_percent_per_week: u32,
) -> [Node; 3] {
    let keys: Vec<SecretKey> = (0..3).map(|_| SecretKey::generate()).collect();
    let ids: Vec<MemberId> = keys.iter().map(|key| key.public().into()).collect();
    let mut nodes = Vec::new();
    for (index, key) in keys.into_iter().enumerate() {
        let dir = DataDir::new(dir.join(index.to_string()));
        nodes.push(Node::start_checking(key, &ids, dir, check_percent_per_week).await);
    }
    let runtimes: Vec<&Runtime> = nodes.iter().map(|node| &node.runtime).collect();
    let pledges: Vec<(&SecretKey, u64)> = nodes.iter().map(|node| &node.key).zip(pledges).collect();
    found_and_settled(&runtimes, &pledges, settings).await;
    nodes.try_into().ok().unwrap()
}

/// The founder adds a book, which it and the second member have projected:
/// the book and its one file.
async fn add_a_book(founder: &Node, second: &Node, dir: &Path) -> (ItemId, ContentHash) {
    add_a_book_called("Dune", founder, second, dir).await
}

/// `adder` adds a book called `title`, which it and `other` have projected.
async fn add_a_book_called(
    title: &str,
    adder: &Node,
    other: &Node,
    dir: &Path,
) -> (ItemId, ContentHash) {
    adder.runtime.catalogue().ready().await;
    let file = dir.join(format!("{title}.epub"));
    let line = format!("{title}\n");
    std::fs::write(&file, line.repeat(BOOK / line.len())).unwrap();
    let added = api(&adder.runtime, &adder.key)
        .call(
            "library.add",
            Some(json!({ "kind": "ebook", "files": [&file], "title": title })),
        )
        .await
        .unwrap();
    let book: ItemId = serde_json::from_value(added["item_id"].clone()).unwrap();
    until_projected(&adder.runtime, book, 1, "the adder").await;
    until_projected(&other.runtime, book, 1, "the other member").await;
    let stored = adder.runtime.store().item(book).await.unwrap().unwrap();
    (book, stored.item.files.values().next().unwrap().blob)
}

/// [`three_nodes`], and a book added and kept by its custodian.
async fn a_book_kept(
    dir: &Path,
    settings: &GroupSettings,
    pledges: [u64; 3],
) -> ([Node; 3], ItemId, ContentHash) {
    let [founder, second, third] = three_nodes(dir, settings, pledges).await;
    let (book, blob) = add_a_book(&founder, &second, dir).await;
    until(
        "the custodian holds the book",
        || async { second.runtime.catalogue().holdings().holds(book) },
        |held| *held,
    )
    .await;
    ([founder, second, third], book, blob)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_custodian_fails_once_its_bytes_are_not_the_book_until_its_next_pass() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let ([founder, second, third], book, blob) =
        a_book_kept(dir.path(), &settings(), PLEDGES).await;

    // Passes, and nothing is written.
    until(
        "the founder's probes pass",
        || async { founder.probed() },
        |probed| probed.passed >= 2,
    )
    .await;
    assert_eq!(founder.probed().failed, 0);
    assert!(founder.failures().await.is_empty());

    // Its bytes changed underneath a store that still calls them complete.
    let bytes = second.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    std::fs::write(&bytes, vec![0; book_bytes.len()]).unwrap();
    for node in [&founder, &second, &third] {
        until(
            "the failure reaches every node",
            || node.failures(),
            |failures| {
                failures.iter().any(|recorded| {
                    (recorded.custodian, recorded.prober, recorded.item)
                        == (second.id, founder.id, book)
                })
            },
        )
        .await;
    }
    // Every chunk is wrong, so the next probe fails too, and is counted.
    until(
        "the failures are counted in a row",
        || founder.failures(),
        |failures| {
            failures
                .iter()
                .any(|recorded| recorded.failure.in_a_row >= 2)
        },
    )
    .await;
    assert!(founder.probed().failed >= 2);

    // Back while the founder is away: once started again, it remembers its
    // failure, and its next pass clears it everywhere.
    let core = [founder.id, second.id, third.id];
    let (key, founders_dir) = founder.stop().await;
    std::fs::write(&bytes, &book_bytes).unwrap();
    let founder = Node::start(key, &core, founders_dir).await;
    founder.runtime.catalogue().ready().await;
    for node in [&founder, &second, &third] {
        until(
            "the clearing reaches every node",
            || node.failures(),
            Vec::is_empty,
        )
        .await;
    }

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// **A pass elsewhere in the item clears no failure** (C62, #242's gate 1).
/// The custodian's copy is put right but for the chunk the founder recorded
/// its failure at: the founder's random probes of other chunks pass, and its
/// failure stays, so the copy still counts as missing.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_elsewhere_in_the_item_leaves_a_failure_at_a_chunk_still_wrong() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let ([founder, second, third], book, blob) =
        a_book_kept(dir.path(), &settings(), PLEDGES).await;

    let bytes = second.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    std::fs::write(&bytes, vec![0; book_bytes.len()]).unwrap();
    let founders_failure = |failures: &[RecordedFailure]| {
        failures
            .iter()
            .find(|recorded| {
                (recorded.custodian, recorded.prober, recorded.item)
                    == (second.id, founder.id, book)
            })
            .map(|recorded| recorded.failure.chunk)
    };
    let failures = until(
        "the founder fails the custodian",
        || founder.failures(),
        |failures| founders_failure(failures).is_some(),
    )
    .await;
    let chunk = founders_failure(&failures).unwrap();

    let mut all_but_that_chunk = book_bytes.clone();
    let start = usize::try_from(chunk * 1024).unwrap();
    let end = (start + 1024).min(all_but_that_chunk.len());
    all_but_that_chunk[start..end].fill(0);
    std::fs::write(&bytes, &all_but_that_chunk).unwrap();

    // Each read in between, so a clearing undone by the next failure is seen.
    let passed_before = founder.probed().passed;
    tokio::time::timeout(Duration::from_secs(60), async {
        while founder.probed().passed < passed_before + 5 {
            assert!(
                founders_failure(&founder.failures().await).is_some(),
                "a pass at another chunk cleared the founder's failure at chunk {chunk}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the founder passes five probes within a minute");

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// **A damaged copy a download finds is put right from a holder** (6b-2b,
/// C41, #242's gate 1). The custodian's copy has one byte flipped: its
/// download fails, the copy is repaired from the founder's and announced
/// again, and the next download succeeds.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_copy_a_download_finds_is_repaired_from_a_holder() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let ([founder, second, third], book, blob) =
        a_book_kept(dir.path(), &probes_off, PLEDGES).await;
    let bytes = second.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    let mut damaged = book_bytes.clone();
    damaged[BOOK / 2] ^= 1;
    std::fs::write(&bytes, &damaged).unwrap();

    let failed = second.download(book, dir.path(), "first").await;
    assert_eq!(failed["state"], "failed", "{failed}");
    assert!(failed["error"].to_string().contains("damaged"), "{failed}");
    until(
        "the custodian's copy is put right",
        || async { second.runtime.repairs().counts() },
        |counts| (counts.damaged, counts.repaired) == (0, 1),
    )
    .await;
    assert_eq!(std::fs::read(&bytes).unwrap(), book_bytes);
    let done = second.download(book, dir.path(), "second").await;
    assert_eq!(done["state"], "finished", "{done}");
    until(
        "the third member counts the custodian a holder again",
        || async { third.runtime.availability().holders(&book) },
        |holders| holders.contains(&second.id),
    )
    .await;

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// **With no holder to repair from, a damaged copy is withheld and kept.**
/// The founder, the book's other holder, is stopped: the custodian's damaged
/// copy waits, counted, its bytes left as they are, and the third member no
/// longer counts the custodian a holder.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_copy_nobody_can_repair_is_withheld_and_kept() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let ([founder, second, third], book, blob) =
        a_book_kept(dir.path(), &probes_off, PLEDGES).await;
    let holds = |node: &Node| {
        node.runtime
            .availability()
            .holders(&book)
            .contains(&second.id)
    };
    until(
        "the third member counts the custodian a holder",
        || async { holds(&third) },
        |holds| *holds,
    )
    .await;
    founder.stop().await;
    let bytes = second.bytes_of(blob);
    let mut damaged = std::fs::read(&bytes).unwrap();
    damaged[BOOK / 2] ^= 1;
    std::fs::write(&bytes, &damaged).unwrap();

    let failed = second.download(book, dir.path(), "first").await;
    assert_eq!(failed["state"], "failed", "{failed}");
    until(
        "the damaged copy waits",
        || async { second.runtime.repairs().counts() },
        |counts| (counts.damaged, counts.repaired) == (1, 0),
    )
    .await;
    until(
        "the third member no longer counts the custodian a holder",
        || async { holds(&third) },
        |holds| !*holds,
    )
    .await;
    assert!(
        second.runtime.catalogue().holdings().holds(book),
        "held and kept here still"
    );
    assert_eq!(std::fs::read(&bytes).unwrap(), damaged, "the copy is kept");

    for node in [second, third] {
        node.runtime.shutdown().await;
    }
}

/// **A damaged copy stays withheld across a restart** (#280, finding 1): the
/// custodian finds its copy damaged on a download, with no provider online to
/// repair it from, and restarts with its checks off. The others do not count
/// it again; once the founder is back, it is repaired and counted again.
///
/// **Mutation check:** a node that does not withhold its recorded damage
/// before it beats announces the copy again at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_copy_stays_withheld_across_a_restart_until_it_is_repaired() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let ([founder, second, third], book, blob) =
        a_book_kept(dir.path(), &probes_off, PLEDGES).await;
    let core = [founder.id, second.id, third.id];
    let counted = |node: &Node, holder: MemberId| {
        node.runtime.availability().holders(&book).contains(&holder)
    };
    until(
        "the third member counts the custodian a holder",
        || async { counted(&third, second.id) },
        |counted| *counted,
    )
    .await;
    let (founder_key, founder_dir) = founder.stop().await;
    let bytes = second.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    let mut damaged = book_bytes.clone();
    damaged[BOOK / 2] ^= 1;
    std::fs::write(&bytes, &damaged).unwrap();
    let failed = second.download(book, dir.path(), "first").await;
    assert_eq!(failed["state"], "failed", "{failed}");
    until(
        "the third member no longer counts the custodian a holder",
        || async { counted(&third, second.id) },
        |counted| !*counted,
    )
    .await;

    let (key, seconds_dir) = second.stop().await;
    let second = Node::start_checking(key, &core, seconds_dir, 0).await;
    assert_eq!(second.runtime.repairs().counts().damaged, 1, "recorded");
    // Several beats of the restarted custodian, each of which would announce it.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!counted(&third, second.id), "withheld across the restart");
    }
    assert_eq!(std::fs::read(&bytes).unwrap(), damaged, "kept as it is");

    let founder = Node::start_checking(founder_key, &core, founder_dir, 0).await;
    // The repair tried at the restart failed, and the next waits a minute.
    until_within(
        Duration::from_secs(150),
        "the custodian's copy is put right from the founder",
        || async { second.runtime.repairs().counts() },
        |counts| (counts.damaged, counts.repaired) == (0, 1),
    )
    .await;
    assert_eq!(std::fs::read(&bytes).unwrap(), book_bytes);
    until(
        "the third member counts the custodian again",
        || async { counted(&third, second.id) },
        |counted| *counted,
    )
    .await;

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// How much the checks tests read back a week: so much that a book's check
/// waits only the least time between two checks, a second.
const CHECKING: u32 = 100_000_000;

/// [`a_book_kept`] with probes off, every node reading its kept copies back.
async fn a_book_kept_and_checked(dir: &Path) -> ([Node; 3], ItemId, ContentHash) {
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let [founder, second, third] = three_nodes_checking(dir, &probes_off, PLEDGES, CHECKING).await;
    let (book, blob) = add_a_book(&founder, &second, dir).await;
    until(
        "the custodian holds the book",
        || async { second.runtime.catalogue().holdings().holds(book) },
        |held| *held,
    )
    .await;
    ([founder, second, third], book, blob)
}

/// **A kept copy damaged by hand is found and put right, with no download**
/// (6b-3, #242's gate 1).
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_copy_damaged_by_hand_is_found_and_repaired_with_no_download() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let ([founder, second, third], _book, blob) = a_book_kept_and_checked(dir.path()).await;
    until(
        "the custodian's checks begin a pass",
        || async { second.runtime.checks().status() },
        |status| status.pass_started.is_some(),
    )
    .await;
    let bytes = second.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    let mut damaged = book_bytes.clone();
    damaged[BOOK / 2] ^= 1;
    std::fs::write(&bytes, &damaged).unwrap();

    until(
        "the custodian's copy is put right",
        || async { second.runtime.repairs().counts() },
        |counts| (counts.damaged, counts.repaired) == (0, 1),
    )
    .await;
    assert_eq!(std::fs::read(&bytes).unwrap(), book_bytes);

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// **A copy deleted while its node was stopped is put right once it starts**
/// (6b-3, P6-1): what a repair cut short by a stop leaves is found by the
/// next check.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_deleted_while_its_node_was_stopped_is_repaired_once_it_starts() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let ([founder, second, third], _book, blob) = a_book_kept_and_checked(dir.path()).await;
    let core = [founder.id, second.id, third.id];
    let bytes = second.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    let (key, seconds_dir) = second.stop().await;
    std::fs::remove_file(&bytes).unwrap();

    let second = Node::start_checking(key, &core, seconds_dir, CHECKING).await;
    // At least once: the start's look at its file and its first check can
    // each find it gone before it is put right.
    until(
        "the custodian's copy is put right",
        || async { second.runtime.repairs().counts() },
        |counts| counts.repaired >= 1,
    )
    .await;
    assert_eq!(std::fs::read(&bytes).unwrap(), book_bytes);

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// **A copy deleted while its node was stopped is found at the start, not
/// when the paced checks reach it** (#310's finding 6): at the default pace,
/// two books' checks are weeks apart, and the start looks at every kept
/// copy's file.
///
/// **Mutation check:** without the look at the start, the copy checked
/// second waits weeks.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_deleted_while_its_node_was_stopped_is_found_at_the_start_at_any_pace() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let default_pace = distlib_core::StorageConfig::default().check_percent_per_week;
    let [founder, second, third] =
        three_nodes_checking(dir.path(), &probes_off, PLEDGES, default_pace).await;
    let core = [founder.id, second.id, third.id];
    let (dune, dune_blob) = add_a_book_called("Dune", &founder, &second, dir.path()).await;
    let (ubik, ubik_blob) = add_a_book_called("Ubik", &founder, &second, dir.path()).await;
    until(
        "the custodian holds both books",
        || async {
            let holdings = second.runtime.catalogue().holdings();
            holdings.holds(dune) && holdings.holds(ubik)
        },
        |held| *held,
    )
    .await;
    // A pass goes in hash order: this one is checked second.
    let bytes = second.bytes_of(dune_blob.max(ubik_blob));
    let book_bytes = std::fs::read(&bytes).unwrap();
    let checks_file = second.dir.checks_file();
    let (key, seconds_dir) = second.stop().await;
    std::fs::remove_file(&bytes).unwrap();
    // A pass begun afresh, at the copy that is still there; none may have
    // been saved yet.
    let _ = std::fs::remove_file(checks_file);

    let second = Node::start_checking(key, &core, seconds_dir, default_pace).await;
    until(
        "the custodian's copy is put right",
        || async { second.runtime.repairs().counts() },
        |counts| counts.repaired == 1,
    )
    .await;
    assert_eq!(std::fs::read(&bytes).unwrap(), book_bytes);

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// **A node started without its blob store does not hold what it held at its
/// clean stop** (#310's finding 1): the start checks what the clean stop
/// says is held against what the store keeps, and replays when they differ.
/// Nobody else runs, so nothing is fetched back meanwhile.
///
/// **Mutation check:** taking the clean stop's holdings as they were, the
/// book is held with no file of it here.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_started_without_its_blob_store_does_not_hold_what_it_held() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let ([founder, second, third], book, _blob) = a_book_kept_and_checked(dir.path()).await;
    let core = [founder.id, second.id, third.id];
    founder.stop().await;
    third.stop().await;
    let (key, seconds_dir) = second.stop().await;
    let blobs = seconds_dir.blobs_dir();
    std::fs::rename(&blobs, blobs.with_extension("aside")).unwrap();

    let second = Node::start(key, &core, seconds_dir).await;
    // Changes once what the start does is done, replay or not.
    tokio::time::timeout(
        Duration::from_secs(10),
        second.runtime.projection().replays().changed(),
    )
    .await
    .expect("the start's projection finishes")
    .unwrap();
    assert!(!second.runtime.catalogue().holdings().holds(book));

    second.runtime.shutdown().await;
}

/// **A node whose blob store lost one of an item's files since its clean
/// stop does not hold the item** (#310's finding 1, followed up): a store put
/// back from an older copy that has the first track and not the second. The
/// node keeps the item as a download only, so nothing fetches it again.
///
/// **Mutation check:** asking only whether each held item has some file
/// kept, the first track passes for the whole item.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_whose_store_lost_one_file_of_a_held_item_does_not_hold_it() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let [founder, second, third] = three_nodes(dir.path(), &probes_off, PLEDGES).await;
    let core = [founder.id, second.id, third.id];
    founder.runtime.catalogue().ready().await;
    let tracks: Vec<PathBuf> = ["one", "two"]
        .into_iter()
        .map(|track| {
            let file = dir.path().join(format!("{track}.mp3"));
            std::fs::write(&file, format!("{track}\n").repeat(BOOK / 4)).unwrap();
            file
        })
        .collect();
    let added = api(&founder.runtime, &founder.key)
        .call(
            "library.add",
            Some(json!({ "kind": "audiobook", "files": tracks, "title": "Two Tracks" })),
        )
        .await
        .unwrap();
    let book: ItemId = serde_json::from_value(added["item_id"].clone()).unwrap();
    until_projected(
        &third.runtime,
        book,
        2,
        "the member keeping it as a download",
    )
    .await;
    let stored = third.runtime.store().item(book).await.unwrap().unwrap();
    let track_two = stored.item.files["two.mp3"].blob;
    let downloads = dir.path().join("downloads");
    std::fs::create_dir_all(&downloads).unwrap();
    download(&api(&third.runtime, &third.key), book, &downloads).await;
    until(
        "the member holds the book",
        || async { third.runtime.catalogue().holdings().holds(book) },
        |held| *held,
    )
    .await;
    let (key, thirds_dir) = third.stop().await;
    // The store as an older copy has it: the second track never kept.
    let store = FsStore::load(thirds_dir.blobs_dir()).await.unwrap();
    for reason in KeepReason::ALL {
        store
            .tags()
            .delete(reason.tag(book, track_two))
            .await
            .unwrap();
    }
    store.shutdown().await.unwrap();

    let third = Node::start(key, &core, thirds_dir).await;
    // Changes once what the start does is done, replay or not.
    tokio::time::timeout(
        Duration::from_secs(10),
        third.runtime.projection().replays().changed(),
    )
    .await
    .expect("the start's projection finishes")
    .unwrap();
    assert!(!third.runtime.catalogue().holdings().holds(book));

    // Downloaded again, the second track is fetched and the book held.
    let again = dir.path().join("again");
    std::fs::create_dir_all(&again).unwrap();
    download(&api(&third.runtime, &third.key), book, &again).await;
    until(
        "the member holds the book again",
        || async { third.runtime.catalogue().holdings().holds(book) },
        |held| *held,
    )
    .await;

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// **A repair waits for room on the volume** (#280): it writes the copy it
/// fetches beside the store's file, and here the file again, so a copy
/// deleted while its node was stopped, started again with all of its volume
/// kept free, is found and kept withheld but not put right; started with
/// room, it is.
///
/// **Mutation check:** a repair that reserves nothing puts it right at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_repair_with_no_room_on_the_volume_waits_for_room() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let ([founder, second, third], _book, blob) = a_book_kept_and_checked(dir.path()).await;
    let core = [founder.id, second.id, third.id];
    let bytes = second.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    let (key, seconds_dir) = second.stop().await;
    std::fs::remove_file(&bytes).unwrap();

    let second = Node::start_configured(key, &core, seconds_dir, |config| {
        config.storage.check_percent_per_week = CHECKING;
        config.storage.min_free_percent = 100.try_into().unwrap();
    })
    .await;
    until(
        "the custodian finds its copy gone",
        || async { second.runtime.repairs().counts() },
        |counts| counts.damaged == 1,
    )
    .await;
    // A repair is tried as soon as the copy is found; give it time to fail.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(second.runtime.repairs().counts().repaired, 0);
    assert!(!bytes.exists(), "nothing written with no room to spare");

    let (key, seconds_dir) = second.stop().await;
    let second = Node::start_checking(key, &core, seconds_dir, CHECKING).await;
    // At least once: the copy recorded as damaged is repaired at once, and
    // a check that finds it still gone meanwhile has it repaired again.
    until(
        "the custodian's copy is put right, with room",
        || async { second.runtime.repairs().counts() },
        |counts| counts.repaired >= 1,
    )
    .await;
    assert_eq!(std::fs::read(&bytes).unwrap(), book_bytes);

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// **A creator's copy is probed, and a failure of it stops it counting as
/// real** (5f-3, #200's finding 3). The founder added the book and the second
/// member is its one custodian, so the founder's copy is the other obliged
/// one: the second member probes it, and once its bytes are not the book,
/// fails it and no longer counts it among the book's real copies.
///
/// **Mutation check:** probing custodians only, as before, never probes the
/// founder.
#[tokio::test(flavor = "multi_thread")]
async fn a_creators_copy_is_probed_and_a_failure_stops_it_counting_as_real() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let ([founder, second, third], book, blob) =
        a_book_kept(dir.path(), &settings(), PLEDGES).await;

    until(
        "the custodian's probes of the creator pass",
        || async { second.probed() },
        |probed| probed.passed >= 1,
    )
    .await;
    assert_eq!(second.probed().failed, 0);

    let bytes = founder.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    std::fs::write(&bytes, vec![0; book_bytes.len()]).unwrap();
    until(
        "the custodian fails the creator",
        || second.failures(),
        |failures| {
            failures.iter().any(|recorded| {
                (recorded.custodian, recorded.prober, recorded.item)
                    == (founder.id, second.id, book)
            })
        },
    )
    .await;
    until(
        "the creator's copy no longer counts as real",
        || async { second.runtime.availability().real_holders(&book) },
        |real| !real.contains(&founder.id),
    )
    .await;

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// #200's finding 2, reversed (5f-4): the custodian keeps two books and loses
/// one. The founder's failure names the lost book; its passes of the other
/// book leave that failure in place. Then the other book is lost as well: its
/// failure is recorded beside the first, not over it (C61).
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_on_another_book_leaves_the_failure_of_a_book_still_lost() {
    init_logging();
    let dir = TempDir::new().unwrap();
    // The third member is below the minimum, so the founder's are the only
    // probes of the custodian.
    let founder_alone_probes = GroupSettings {
        min_pledge_bytes: 100 * GB,
        ..settings()
    };
    let [founder, second, third] = three_nodes(dir.path(), &founder_alone_probes, PLEDGES).await;
    let (lost, lost_blob) = add_a_book(&founder, &second, dir.path()).await;
    let (other, other_blob) = add_a_book_called("Emma", &founder, &second, dir.path()).await;
    until(
        "the custodian holds both books",
        || async {
            let holdings = second.runtime.catalogue().holdings();
            holdings.holds(lost) && holdings.holds(other)
        },
        |held| *held,
    )
    .await;
    let failed_items = || async {
        let mut items: Vec<ItemId> = founder
            .failures()
            .await
            .iter()
            .filter(|recorded| recorded.custodian == second.id)
            .map(|recorded| recorded.item)
            .collect();
        items.sort_unstable();
        items
    };

    let lose = |blob| {
        let bytes = second.bytes_of(blob);
        let wrong = vec![0; std::fs::read(&bytes).unwrap().len()];
        std::fs::write(&bytes, wrong).unwrap();
    };
    lose(lost_blob);
    until("the founder fails the lost book", failed_items, |items| {
        *items == [lost]
    })
    .await;
    let passed = founder.probed().passed;
    until(
        "the founder passes the other book three times",
        || async { founder.probed().passed },
        |now| *now >= passed + 3,
    )
    .await;
    assert_eq!(
        failed_items().await,
        [lost],
        "a pass of another book cleared it"
    );
    assert!(
        !founder
            .runtime
            .availability()
            .real_holders(&lost)
            .contains(&second.id),
        "the lost copy counts as real"
    );

    lose(other_blob);
    let mut both = [lost, other];
    both.sort_unstable();
    until("the founder fails both books", failed_items, |items| {
        *items == both
    })
    .await;

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// The delay before an emergency copy, in the test below: longer than the
/// custodian takes to fetch the book, so the founder's copy alone before
/// that is not what makes it.
const EMERGENCY_AFTER_SECS: u32 = 10;

/// All three pledge, so the member after the custodian can keep an emergency
/// copy. The custodian's copy fails, which leaves the founder's the book's
/// last real one: after the delay, the other member keeps an emergency copy.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_copy_that_was_the_last_real_one_gets_an_emergency_copy() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let settings = GroupSettings {
        emergency_after_secs: EMERGENCY_AFTER_SECS,
        ..settings()
    };
    let [founder, second, third] = three_nodes(dir.path(), &settings, [100 * GB; 3]).await;
    let (book, blob) = add_a_book(&founder, &second, dir.path()).await;
    let group = CustodyGroup::new(
        2,
        settings.weight_rule(),
        [founder.id, second.id, third.id].map(|id| (id, 100 * GB)),
    );
    let custodians = group.custodians(&CustodyItem {
        item: book,
        creator: founder.id,
        size_bytes: 0,
    });
    let (custodian, other) = if custodians == [second.id] {
        (&second, &third)
    } else {
        (&third, &second)
    };
    until(
        "the custodian holds the book",
        || async { custodian.runtime.catalogue().holdings().holds(book) },
        |held| *held,
    )
    .await;
    let emergency_copy = || async {
        let blobs = other.runtime.blobs();
        blobs
            .kept(KeepReason::Emergency)
            .await
            .unwrap()
            .contains(&(book, blob))
            && blobs.has(blob).await.unwrap()
    };
    assert!(
        !emergency_copy().await,
        "copied while the custodian was fetching: the delay is too short"
    );

    let bytes = custodian.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    std::fs::write(&bytes, vec![0; book_bytes.len()]).unwrap();
    until(
        "the other member keeps an emergency copy",
        emergency_copy,
        |kept| *kept,
    )
    .await;
    assert!(
        founder
            .failures()
            .await
            .iter()
            .any(|recorded| recorded.custodian == custodian.id),
        "the failure is recorded"
    );

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// The chunk the tests below make wrong, of the book's 977.
const CHUNK: u64 = 500;

/// The custodian's copy is wrong in one chunk of the book's 977, and the
/// third member, the book's creator, has recorded a failure there. The
/// founder pledges nothing, so it holds no copy and makes no random probe: its
/// only probe of the book is its suspect share's re-check, which fails at that
/// chunk and records its own failure there. The third's probes are stopped,
/// as a random one failing elsewhere in the chunk's group of 16 would record
/// that chunk instead (seen on CI).
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_another_member_recorded_is_rechecked_at_its_chunk() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let [founder, second, third] =
        three_nodes(dir.path(), &settings(), [0, 100 * GB, 100 * GB]).await;
    let (book, blob) = add_a_book_called("Dune", &third, &second, dir.path()).await;
    until(
        "the custodian holds the book",
        || async { second.runtime.catalogue().holdings().holds(book) },
        |held| *held,
    )
    .await;
    third.runtime.probes().shutdown();

    let failure = ProbeFailure {
        blob,
        chunk: CHUNK,
        in_a_row: 1,
    };
    third
        .runtime
        .catalogue()
        .record_probe_failure(second.id, book, &failure)
        .await
        .unwrap();
    let bytes = second.bytes_of(blob);
    let mut book_bytes = std::fs::read(&bytes).unwrap();
    let start = usize::try_from(CHUNK * 1024).unwrap();
    book_bytes[start..start + 1024].fill(0);
    std::fs::write(&bytes, &book_bytes).unwrap();

    until(
        "the founder fails the custodian at that chunk",
        || founder.failures(),
        |failures| {
            failures.iter().any(|recorded| {
                (recorded.custodian, recorded.prober, recorded.failure.chunk)
                    == (second.id, founder.id, CHUNK)
            })
        },
    )
    .await;
    assert!(
        !founder.runtime.catalogue().holdings().holds(book),
        "the founder probes only what others recorded"
    );

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// The founder's failure of the second member alone does not make it red on
/// any node; the third's as well does, on every node. Probes are off, so
/// nothing clears the two written here.
#[tokio::test(flavor = "multi_thread")]
async fn two_probers_turn_a_member_red_on_every_node_and_one_does_not() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let nodes = three_nodes(dir.path(), &probes_off, PLEDGES).await;
    let [founder, second, third] = &nodes;
    founder.runtime.catalogue().ready().await;
    let item = ItemId::from_bytes([1; 32]);
    let failure = ProbeFailure {
        blob: ContentHash::from_bytes([2; 32]),
        chunk: 0,
        in_a_row: 1,
    };

    founder
        .runtime
        .catalogue()
        .record_probe_failure(second.id, item, &failure)
        .await
        .unwrap();
    for node in &nodes {
        until(
            "the founder's failure reaches every node",
            || node.failed_by(second.id),
            |failed| *failed == 1,
        )
        .await;
        assert!(!node.says_red(second.id).await, "one prober is not enough");
    }

    third
        .runtime
        .catalogue()
        .record_probe_failure(second.id, item, &failure)
        .await
        .unwrap();
    for node in &nodes {
        until(
            "the second member is red on every node",
            || node.says_red(second.id),
            |red| *red,
        )
        .await;
        assert!(!node.says_red(founder.id).await);
    }

    for node in nodes {
        node.runtime.shutdown().await;
    }
}

/// C73: the third member has recorded a failure of the founder's copy, which
/// is whole. The copy counts again once the third is expelled, as it can no
/// longer clear the failure. Probes are off, so nothing else clears it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_no_longer_counts_once_its_prober_is_expelled() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let ([founder, second, third], book, blob) =
        a_book_kept(dir.path(), &probes_off, PLEDGES).await;
    let founders_copy_is_real = || async {
        second
            .runtime
            .availability()
            .real_holders(&book)
            .contains(&founder.id)
    };
    until("the founder's copy counts", founders_copy_is_real, |real| {
        *real
    })
    .await;

    let failure = ProbeFailure {
        blob,
        chunk: 0,
        in_a_row: 1,
    };
    third.runtime.catalogue().ready().await;
    third
        .runtime
        .catalogue()
        .record_probe_failure(founder.id, book, &failure)
        .await
        .unwrap();
    until(
        "the third's failure stops it counting",
        founders_copy_is_real,
        |real| !*real,
    )
    .await;

    let proposed = founder
        .call(
            "group.propose_expel",
            json!({ "member": third.id, "reason": "leaving" }),
        )
        .await
        .unwrap();
    second
        .call("group.approve", json!({ "proposal": proposed["proposal"] }))
        .await
        .unwrap();
    until(
        "it counts again once the third is expelled",
        founders_copy_is_real,
        |real| *real,
    )
    .await;

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// The founder and the third member have each recorded a failure of the
/// second. An expulsion with evidence proposes with a reason that names both,
/// after the reason given, within the log's `MAX_REASON`; one of a member
/// with no failures, or without a reason, is refused.
#[tokio::test(flavor = "multi_thread")]
async fn an_expulsion_with_evidence_names_the_failures_within_the_limit() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let [founder, second, third] = three_nodes(dir.path(), &probes_off, PLEDGES).await;
    let item = ItemId::from_bytes([1; 32]);
    let failure = ProbeFailure {
        blob: ContentHash::from_bytes([2; 32]),
        chunk: 7,
        in_a_row: 2,
    };
    for prober in [&founder, &third] {
        let catalogue = prober.runtime.catalogue();
        catalogue.ready().await;
        catalogue
            .record_probe_failure(second.id, item, &failure)
            .await
            .unwrap();
    }
    until(
        "both failures reach the founder",
        || founder.failed_by(second.id),
        |failed| *failed == 2,
    )
    .await;

    for refused in [
        json!({ "member": third.id, "with_evidence": true }),
        json!({ "member": second.id }),
    ] {
        assert!(
            founder.call("group.propose_expel", refused).await.is_err(),
            "no evidence to give, or no reason"
        );
    }
    let proposed = founder
        .call(
            "group.propose_expel",
            json!({ "member": second.id, "reason": "lost its disk", "with_evidence": true }),
        )
        .await
        .unwrap();
    let reason = proposed["reason"].as_str().unwrap();
    assert!(
        reason.starts_with("lost its disk — failed probes by 2 members within 7 days: "),
        "{reason}"
    );
    for prober in [&founder, &third] {
        assert!(
            reason.contains(&format!("by {}", prober.id.fmt_short())),
            "{reason}"
        );
    }
    assert!(reason.contains("chunk 7, 2 in a row"), "{reason}");
    assert!(reason.len() <= distlib_consensus::MAX_REASON);
    let pending = founder.call("group.pending", json!({})).await.unwrap();
    assert_eq!(
        pending["pending"].as_array().unwrap().len(),
        1,
        "a core member's expulsion waits for the others"
    );

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// A node knows its group a moment before its catalogue opens, and in no
/// group it has none: nothing is red then, and nobody a suspect.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_its_catalogue_lists_no_suspects() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let key = SecretKey::generate();
    let me: MemberId = key.public().into();
    let runtime = Runtime::start(&key, &config(&[me]), &DataDir::new(dir.path().join("0")))
        .await
        .unwrap();
    let api = api(&runtime, &key);

    let members = api.call("group.members", None).await.unwrap();
    assert_eq!(members["members"], json!([]));
    let listed = api.call("group.suspects", None).await.unwrap();
    assert_eq!(listed["suspects"], json!([]));

    runtime.shutdown().await;
}

/// Probes come an hour apart, so only check now makes one: it passes, fails
/// once the custodian's bytes are wrong and records the failure, and passes
/// again once they are back, which clears it.
#[tokio::test(flavor = "multi_thread")]
async fn check_now_probes_a_member_at_once_and_records_how_it_came_out() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let hourly = GroupSettings {
        probe_every_secs: NonZeroU32::new(3600).unwrap(),
        ..settings()
    };
    let ([founder, second, third], book, blob) = a_book_kept(dir.path(), &hourly, PLEDGES).await;
    until(
        "the founder sees the custodian hold the book",
        || founder.check(second.id),
        |outcome| *outcome == json!("passed"),
    )
    .await;

    let bytes = second.bytes_of(blob);
    let book_bytes = std::fs::read(&bytes).unwrap();
    std::fs::write(&bytes, vec![0; book_bytes.len()]).unwrap();
    assert_eq!(founder.check(second.id).await, json!("failed"));
    assert_eq!(founder.failed_by(second.id).await, 1);

    std::fs::write(&bytes, &book_bytes).unwrap();
    assert_eq!(founder.check(second.id).await, json!("passed"));
    assert!(founder.failures().await.is_empty());

    // Wrong in one chunk of 977, where the third member recorded a failure:
    // the check goes to that chunk, where a random one would pass.
    let mut one_chunk_wrong = book_bytes.clone();
    let start = usize::try_from(CHUNK * 1024).unwrap();
    one_chunk_wrong[start..start + 1024].fill(0);
    std::fs::write(&bytes, &one_chunk_wrong).unwrap();
    let failure = ProbeFailure {
        blob,
        chunk: CHUNK,
        in_a_row: 1,
    };
    third.runtime.catalogue().ready().await;
    third
        .runtime
        .catalogue()
        .record_probe_failure(second.id, book, &failure)
        .await
        .unwrap();
    until(
        "the third member's failure reaches the founder",
        || founder.failed_by(second.id),
        |failed| *failed == 1,
    )
    .await;
    assert_eq!(founder.check(second.id).await, json!("failed"));
    assert!(
        founder
            .failures()
            .await
            .iter()
            .any(|recorded| recorded.prober == founder.id && recorded.failure.chunk == CHUNK)
    );

    assert!(
        founder
            .call("group.check", json!({ "member": founder.id }))
            .await
            .is_err(),
        "a node does not probe itself"
    );

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_custodian_is_skipped_not_failed() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let ([founder, second, third], _book, _blob) =
        a_book_kept(dir.path(), &settings(), PLEDGES).await;
    until(
        "the founder's probes pass",
        || async { founder.probed() },
        |probed| probed.passed >= 1,
    )
    .await;

    second.runtime.shutdown().await;
    until(
        "the founder skips the stopped custodian",
        || async { founder.probed() },
        |probed| probed.skipped >= 1,
    )
    .await;
    assert_eq!(founder.probed().failed, 0);
    assert!(founder.failures().await.is_empty());

    for node in [founder, third] {
        node.runtime.shutdown().await;
    }
}

/// The custodian never fetches the book, so never announces it: nobody probes
/// it for a book it does not claim, which is coverage's business (D10).
#[tokio::test(flavor = "multi_thread")]
async fn a_custodian_that_does_not_announce_the_item_is_not_probed() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let [founder, second, third] = three_nodes(dir.path(), &settings(), PLEDGES).await;
    second.runtime.pins().shutdown();
    add_a_book(&founder, &second, dir.path()).await;

    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(founder.probed(), ProbeCounts::default());
    assert!(founder.failures().await.is_empty());

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_founded_without_probes_makes_none() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let probes_off = GroupSettings {
        probes: false,
        ..settings()
    };
    let ([founder, second, third], _book, _blob) =
        a_book_kept(dir.path(), &probes_off, PLEDGES).await;

    // Long enough for a few probes, a second apart, had there been any.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(founder.probed(), ProbeCounts::default());
    assert!(
        founder
            .call("group.check", json!({ "member": second.id }))
            .await
            .is_err(),
        "nor checks"
    );

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}

/// The third member has not pledged, below the group's 100 GB minimum — the
/// only way to be below it, as a pledge is never set lower (P5-40). It is not
/// sent content, so its probes would all fail.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_below_the_minimum_pledge_makes_no_probes() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let minimum = GroupSettings {
        min_pledge_bytes: 100 * GB,
        ..settings()
    };
    let ([founder, second, third], book, _blob) =
        a_book_kept(dir.path(), &minimum, [100 * GB, 100 * GB, 0]).await;
    until_projected(&third.runtime, book, 1, "the third member").await;

    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(third.probed(), ProbeCounts::default());

    for node in [founder, second, third] {
        node.runtime.shutdown().await;
    }
}
