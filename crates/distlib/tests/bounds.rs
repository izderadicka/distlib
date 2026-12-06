//! 6e-4: the bounds measured. Each scenario runs whole nodes in this process,
//! samples the process's RSS, the volume's used bytes, `node.status`'s
//! latency and a consensus write's, and prints one row of the table in
//! `docs/plan-phases/phase-6-hardening-release.md`.
//!
//! Ignored, so no lane runs them; by hand, in release, one at a time:
//!
//! ```text
//! cargo test --release -p distlib --test bounds -- --ignored --nocapture --test-threads 1
//! ```

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

use std::{
    io::Write as _,
    num::{NonZeroU8, NonZeroU32, NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use distlib::Runtime;
use distlib_core::{Config, DataDir, GroupSettings, ItemId, MemberId, Percent};
use iroh::SecretKey;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{sync::watch, task::JoinHandle};

mod common;
use common::{api, config, found_and_settled, init_logging, until_projected, until_within};

const MB: u64 = 1_000_000;
const GB: u64 = 1_000 * MB;
/// Long enough for any scenario here to finish.
const SCENARIO_WITHIN: Duration = Duration::from_secs(1_800);

struct Node {
    runtime: Runtime,
    key: SecretKey,
    id: MemberId,
}

impl Node {
    async fn call(&self, method: &str, params: Value) -> Value {
        api(&self.runtime, &self.key)
            .call(method, Some(params))
            .await
            .unwrap()
    }

    /// Adds a file of `bytes`, its contents its own, as an item called `title`.
    async fn add(&self, dir: &Path, title: &str, kind: &str, bytes: u64) -> ItemId {
        let extension = if kind == "video" { "mkv" } else { "epub" };
        let path = a_file(dir, &format!("{title}.{extension}"), bytes);
        let added = self
            .call(
                "library.add",
                json!({ "kind": kind, "files": [&path], "title": title }),
            )
            .await;
        std::fs::remove_file(path).unwrap();
        serde_json::from_value(added["item_id"].clone()).unwrap()
    }

    /// Starts a download of `item` into `dest`; its task.
    async fn start_download(&self, item: ItemId, dest: &Path) -> Value {
        let started = self
            .call("library.download", json!({ "item_id": item, "dest": dest }))
            .await;
        json!({ "task_id": started["task_id"] })
    }

    /// Waits for the download `task` to end; whether it finished.
    async fn download_ended(&self, task: &Value) -> bool {
        loop {
            let state = self.call("library.task", task.clone()).await;
            if state["state"] != "running" {
                return state["state"] == "finished";
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// A file of `bytes` at `dir/name`: a megabyte block of its own, repeated.
fn a_file(dir: &Path, name: &str, bytes: u64) -> PathBuf {
    let path = dir.join(name);
    let mut state = name.bytes().fold(0x9E37_79B9_7F4A_7C15_u64, |state, byte| {
        (state ^ u64::from(byte)).wrapping_mul(0x0100_0000_01B3)
    });
    // xorshift64: contents of the file's own, no two files alike.
    let block: Vec<u8> = (0..MB / 8)
        .flat_map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()
        })
        .collect();
    let mut file = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
    let mut left = bytes;
    while left > 0 {
        let now = left.min(MB);
        file.write_all(&block[..usize::try_from(now).unwrap()])
            .unwrap();
        left -= now;
    }
    file.flush().unwrap();
    path
}

/// Nodes founded together, one per pledge in `pledges`, each configured by
/// `configure` with its index.
async fn founded(
    dir: &Path,
    pledges: &[u64],
    settings: &GroupSettings,
    configure: impl Fn(usize, &mut Config),
) -> Vec<Node> {
    let keys: Vec<SecretKey> = pledges.iter().map(|_| SecretKey::generate()).collect();
    let ids: Vec<MemberId> = keys.iter().map(|key| key.public().into()).collect();
    let mut nodes = Vec::new();
    for (index, key) in keys.into_iter().enumerate() {
        let mut config = config(&ids);
        config.availability.beat_interval_secs = NonZeroU32::new(5).unwrap();
        configure(index, &mut config);
        let data = DataDir::new(dir.join(index.to_string()));
        let runtime = Runtime::start(&key, &config, &data).await.unwrap();
        nodes.push(Node {
            runtime,
            id: key.public().into(),
            key,
        });
    }
    let runtimes: Vec<&Runtime> = nodes.iter().map(|node| &node.runtime).collect();
    let pledges: Vec<(&SecretKey, u64)> = nodes
        .iter()
        .map(|node| &node.key)
        .zip(pledges.iter().copied())
        .collect();
    found_and_settled(&runtimes, &pledges, settings).await;
    for node in &nodes {
        node.runtime.catalogue().ready().await;
    }
    nodes
}

fn settings(replicas: u8) -> GroupSettings {
    GroupSettings {
        replicas: NonZeroU8::new(replicas).unwrap(),
        min_pledge_bytes: 0,
        settle_secs: 1,
        ..GroupSettings::default()
    }
}

/// The volume `dir` is on: its size and what is used of it.
fn volume(dir: &Path) -> (u64, u64) {
    let stats = fs4::statvfs(dir).unwrap();
    (
        stats.total_space(),
        stats.total_space() - stats.available_space(),
    )
}

/// This process's resident set, in bytes.
fn rss() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let kilobytes: u64 = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|number| number.parse().ok())
        .unwrap();
    kilobytes * 1024
}

/// What one scenario measured.
#[derive(Debug, Default)]
struct Samples {
    rss_start: u64,
    rss_peak: u64,
    used_start: u64,
    used_peak: u64,
    status_ms: Vec<f64>,
    consensus_ms: Vec<f64>,
    leader_lost: usize,
}

/// Samples while a scenario runs, each on its own so a slow one holds up no
/// other: RSS and the volume every 100 ms, a `node.status` on `observer`
/// every 200 ms, and a consensus write by `writer` every second.
struct Sampler {
    stop: watch::Sender<bool>,
    task: JoinHandle<Samples>,
}

impl Sampler {
    fn start(observer: &Node, writer: &Node, dir: &Path) -> Self {
        let (stop, stopped) = watch::channel(false);
        let observer = api(&observer.runtime, &observer.key);
        let writer = api(&writer.runtime, &writer.key);
        let dir = dir.to_owned();
        let task = tokio::spawn(async move {
            let (rss_start, (_, used_start)) = (rss(), volume(&dir));
            let resources = async {
                let mut stopped = stopped.clone();
                let (mut rss_peak, mut used_peak) = (rss_start, used_start);
                loop {
                    rss_peak = rss_peak.max(rss());
                    used_peak = used_peak.max(volume(&dir).1);
                    if !wait_or_stop(Duration::from_millis(100), &mut stopped).await {
                        return (rss_peak, used_peak);
                    }
                }
            };
            let statuses = async {
                let mut stopped = stopped.clone();
                let (mut status_ms, mut leader_lost) = (Vec::new(), 0);
                loop {
                    let asked = Instant::now();
                    let status = observer.call("node.status", None).await.unwrap();
                    status_ms.push(asked.elapsed().as_secs_f64() * 1e3);
                    leader_lost += usize::from(status["leader"].is_null());
                    if !wait_or_stop(Duration::from_millis(200), &mut stopped).await {
                        return (status_ms, leader_lost);
                    }
                }
            };
            let writes = async {
                let mut stopped = stopped.clone();
                let mut consensus_ms = Vec::new();
                loop {
                    let asked = Instant::now();
                    writer
                        .call("group.pledge_set", Some(json!({ "bytes": 100 * GB })))
                        .await
                        .unwrap();
                    consensus_ms.push(asked.elapsed().as_secs_f64() * 1e3);
                    if !wait_or_stop(Duration::from_secs(1), &mut stopped).await {
                        return consensus_ms;
                    }
                }
            };
            let ((rss_peak, used_peak), (status_ms, leader_lost), consensus_ms) =
                tokio::join!(resources, statuses, writes);
            Samples {
                rss_start,
                rss_peak,
                used_start,
                used_peak,
                status_ms,
                consensus_ms,
                leader_lost,
            }
        });
        Self { stop, task }
    }

    /// Stops sampling, and prints `scenario`'s row with `outcome`.
    async fn report(self, scenario: &str, outcome: &str) -> Samples {
        self.stop.send_replace(true);
        let mut samples = self.task.await.unwrap();
        let mb = |bytes: u64| bytes / MB;
        println!(
            "\n| {scenario} | {} → {} | {} | {} | {} | {} | {outcome} |",
            mb(samples.rss_start),
            mb(samples.rss_peak),
            mb(samples.used_peak.saturating_sub(samples.used_start)),
            percentiles(&mut samples.status_ms),
            percentiles(&mut samples.consensus_ms),
            samples.leader_lost,
        );
        samples
    }
}

/// Waits `period`; `false` once `stopped` says so.
async fn wait_or_stop(period: Duration, stopped: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        () = tokio::time::sleep(period) => !*stopped.borrow(),
        _ = stopped.changed() => false,
    }
}

/// `p50 / p95 / max` of `values`, in whole milliseconds.
fn percentiles(values: &mut [f64]) -> String {
    if values.is_empty() {
        return "–".to_owned();
    }
    values.sort_by(f64::total_cmp);
    let at = |fraction: f64| values[((values.len() - 1) as f64 * fraction).round() as usize];
    format!("{:.0} / {:.0} / {:.0}", at(0.5), at(0.95), at(1.0))
}

/// Four large videos added on one node, then downloaded on another at once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement, run by hand in release"]
async fn simultaneous_large_videos() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let nodes = founded(dir.path(), &[100 * GB; 2], &settings(1), |_, _| {}).await;
    let [founder, viewer] = <[Node; 2]>::try_from(nodes).ok().unwrap();

    let sampler = Sampler::start(&viewer, &founder, dir.path());
    let mut videos = Vec::new();
    for index in 0..4 {
        videos.push(
            founder
                .add(dir.path(), &format!("video {index}"), "video", 256 * MB)
                .await,
        );
    }
    sampler.report("4 × 256 MB videos added", "all added").await;

    for video in &videos {
        until_projected(&viewer.runtime, *video, 1, "the viewer").await;
    }
    let dest = dir.path().join("downloads");
    std::fs::create_dir(&dest).unwrap();
    let sampler = Sampler::start(&viewer, &founder, dir.path());
    let mut tasks = Vec::new();
    for video in &videos {
        tasks.push(viewer.start_download(*video, &dest).await);
    }
    let finished = until_within(
        SCENARIO_WITHIN,
        "the downloads end",
        || async {
            let mut finished = 0;
            for task in &tasks {
                finished += usize::from(viewer.download_ended(task).await);
            }
            finished
        },
        |_| true,
    )
    .await;
    sampler
        .report(
            "4 × 256 MB downloaded at once",
            &format!("{finished} of 4 finished"),
        )
        .await;

    for node in [founder, viewer] {
        node.runtime.shutdown().await;
    }
}

/// The viewer's free-space floor just under what the volume has free once
/// the founder's videos are in: four downloads at once, refused once they
/// would cross it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement, run by hand in release"]
async fn an_almost_full_volume() {
    init_logging();
    let dir = TempDir::new().unwrap();
    // A whole percent below what is free; once the founder's videos are in,
    // ballast leaves a gigabyte above the floor, less than the four
    // downloads' two.
    let (total, used) = volume(dir.path());
    let floor = u8::try_from((total - used) * 100 / total - 1).unwrap();
    let floor_bytes = total / 100 * u64::from(floor);
    let nodes = founded(dir.path(), &[100 * GB; 2], &settings(1), |index, config| {
        if index == 1 {
            config.storage.min_free_percent = Percent::try_from(floor).unwrap();
        }
    })
    .await;
    let [founder, viewer] = <[Node; 2]>::try_from(nodes).ok().unwrap();
    let mut videos = Vec::new();
    for index in 0..4 {
        videos.push(
            founder
                .add(dir.path(), &format!("video {index}"), "video", 256 * MB)
                .await,
        );
    }
    for video in &videos {
        until_projected(&viewer.runtime, *video, 1, "the viewer").await;
    }

    let (_, used) = volume(dir.path());
    let ballast = (total - used - floor_bytes).saturating_sub(GB);
    let status = std::process::Command::new("fallocate")
        .args(["-l", &ballast.to_string()])
        .arg(dir.path().join("ballast"))
        .status()
        .unwrap();
    assert!(status.success());
    let dest = dir.path().join("downloads");
    std::fs::create_dir(&dest).unwrap();
    let sampler = Sampler::start(&viewer, &founder, dir.path());
    let mut tasks = Vec::new();
    let mut refused = 0;
    for video in &videos {
        let started = api(&viewer.runtime, &viewer.key)
            .call(
                "library.download",
                Some(json!({ "item_id": video, "dest": &dest })),
            )
            .await;
        match started {
            Ok(started) => tasks.push(json!({ "task_id": started["task_id"] })),
            Err(_) => refused += 1,
        }
    }
    let mut finished = 0;
    for task in &tasks {
        finished += usize::from(viewer.download_ended(task).await);
    }
    let samples = sampler
        .report(
            &format!("4 × 256 MB at a {floor}% floor"),
            &format!(
                "{finished} finished, {} failed, {refused} refused",
                tasks.len() - finished
            ),
        )
        .await;
    println!(
        "  peak used {} MB, the floor allows {} MB",
        samples.used_peak / MB,
        (total - floor_bytes) / MB
    );
    assert!(
        samples.used_peak <= total - floor_bytes + 64 * MB,
        "crossed the floor"
    );

    for node in [founder, viewer] {
        node.runtime.shutdown().await;
    }
}

/// Garbage collection that never runs on the viewer, whose 300 MB limit
/// evicts its cache: eight 100 MB downloads one after another, then two
/// thousand catalogue writes.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement, run by hand in release"]
async fn stuck_garbage_collection() {
    init_logging();
    let dir = TempDir::new().unwrap();
    // The viewer pledges nothing, so its whole limit is for its cache.
    let nodes = founded(dir.path(), &[100 * GB, 0], &settings(1), |index, config| {
        if index == 1 {
            config.storage.gc_interval_secs = NonZeroU32::new(86_400).unwrap();
            config.storage.limit_bytes = NonZeroU64::new(300 * MB);
        }
    })
    .await;
    let [founder, viewer] = <[Node; 2]>::try_from(nodes).ok().unwrap();
    let mut videos = Vec::new();
    for index in 0..8 {
        videos.push(
            founder
                .add(dir.path(), &format!("clip {index}"), "video", 100 * MB)
                .await,
        );
    }
    for video in &videos {
        until_projected(&viewer.runtime, *video, 1, "the viewer").await;
    }

    let dest = dir.path().join("downloads");
    std::fs::create_dir(&dest).unwrap();
    let sampler = Sampler::start(&viewer, &founder, dir.path());
    let mut finished = 0;
    for video in &videos {
        let task = viewer.start_download(*video, &dest).await;
        finished += usize::from(viewer.download_ended(&task).await);
    }
    for file in std::fs::read_dir(&dest).unwrap() {
        std::fs::remove_file(file.unwrap().path()).unwrap();
    }
    for note in 0..2_000 {
        viewer
            .call(
                "community.bookmark",
                json!({
                    "item_id": videos[note % videos.len()],
                    "position": format!("{note}:00"),
                    "note": format!("note {note}"),
                }),
            )
            .await;
    }
    sampler
        .report(
            "8 × 100 MB, 300 MB limit, GC stuck; 2000 writes",
            &format!("{finished} of 8 finished"),
        )
        .await;

    for node in [founder, viewer] {
        node.runtime.shutdown().await;
    }
}

/// Four members each holding `DISTLIB_BOUNDS_ITEMS` items (default 2000),
/// more than a beat carries, so each publishes a base list; a fifth, back
/// from a restart, fetches all four at once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement, run by hand in release"]
async fn many_base_lists_at_once() {
    init_logging();
    let items: usize = std::env::var("DISTLIB_BOUNDS_ITEMS")
        .ok()
        .and_then(|items| items.parse().ok())
        .unwrap_or(2_000);
    let dir = TempDir::new().unwrap();
    let nodes = founded(dir.path(), &[100 * GB; 5], &settings(1), |_, _| {}).await;
    let mut nodes = nodes.into_iter();
    let listener = nodes.next().unwrap();
    let holders: Vec<Node> = nodes.collect();
    let mut held = Vec::new();
    for (index, holder) in holders.iter().enumerate() {
        for n in 0..items {
            held.push(
                holder
                    .add(dir.path(), &format!("{index}-{n}"), "ebook", 1_000)
                    .await,
            );
        }
    }

    let Node {
        runtime,
        key,
        id: listener_id,
    } = listener;
    let mut listener_config = config(
        &std::iter::once(listener_id)
            .chain(holders.iter().map(|node| node.id))
            .collect::<Vec<_>>(),
    );
    listener_config.availability.beat_interval_secs = NonZeroU32::new(5).unwrap();
    let data = DataDir::new(dir.path().join("0"));
    runtime.shutdown().await;
    drop(runtime);
    common::until_released(&data).await;
    let started = Instant::now();
    let listener = Node {
        runtime: Runtime::start(&key, &listener_config, &data).await.unwrap(),
        id: key.public().into(),
        key,
    };
    let sampler = Sampler::start(&listener, &holders[0], dir.path());
    let last = *held.last().unwrap();
    until_within(
        SCENARIO_WITHIN,
        "the listener knows who holds every item",
        || async {
            held.iter()
                .filter(|item| listener.runtime.availability().holders(item).is_empty())
                .count()
        },
        |unknown| *unknown == 0,
    )
    .await;
    let known_after = started.elapsed();
    assert!(!listener.runtime.availability().holders(&last).is_empty());
    sampler
        .report(
            &format!("4 base lists of {items} items at once"),
            &format!(
                "all known {:.1} s after the restart",
                known_after.as_secs_f64()
            ),
        )
        .await;

    listener.runtime.shutdown().await;
    for node in holders {
        node.runtime.shutdown().await;
    }
}

/// Two hundred books whose custodian has no room for them: the third member
/// keeps them, as custody or emergency copies, one fetch at a time.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement, run by hand in release"]
async fn a_backlog_of_last_copies() {
    init_logging();
    let dir = TempDir::new().unwrap();
    let settings = GroupSettings {
        emergency_after_secs: 3,
        ..settings(2)
    };
    let nodes = founded(
        dir.path(),
        &[100 * GB; 3],
        &settings,
        |index, config| match index {
            // Room for half a book: custodian of books it cannot keep.
            1 => config.storage.limit_bytes = NonZeroU64::new(MB / 2),
            2 => config.transfer.max_fetches = NonZeroUsize::MIN,
            _ => {}
        },
    )
    .await;
    let [founder, full, copier] = <[Node; 3]>::try_from(nodes).ok().unwrap();
    let mut books = Vec::new();
    for n in 0..200 {
        books.push(
            founder
                .add(dir.path(), &format!("book {n}"), "ebook", MB)
                .await,
        );
    }

    let sampler = Sampler::start(&copier, &founder, dir.path());
    let started = Instant::now();
    until_within(
        SCENARIO_WITHIN,
        "the copier keeps every book",
        || async {
            let kept = copier.call("node.status", json!({})).await;
            kept["storage"]["custody_bytes"].as_u64().unwrap_or(0)
                + kept["storage"]["emergency_bytes"].as_u64().unwrap_or(0)
        },
        |bytes| *bytes >= 200 * MB,
    )
    .await;
    sampler
        .report(
            "200 books, custodian full, max_fetches 1",
            &format!("all kept in {:.1} s", started.elapsed().as_secs_f64()),
        )
        .await;

    for node in [founder, full, copier] {
        node.runtime.shutdown().await;
    }
}
