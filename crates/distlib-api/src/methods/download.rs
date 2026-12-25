//! `library.download` and `library.task`.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::SystemTime,
};

use distlib_core::{ContentHash, FileRecord, ItemId, KeepReason, MemberId, TaskId};
use distlib_custody::{Reservation, Room};
use distlib_net::NetError;
use serde::{Deserialize, Serialize};
use tracing::Instrument as _;

use super::Api;
use crate::{
    answers::{DownloadStarted, DownloadTarget},
    rpc::Error,
    tasks::{self, Downloaded, Source, TaskState},
};

impl Api {
    /// `library.download` — fetch an item's files from whoever has them, and
    /// write them out to a directory (2b-3).
    ///
    /// What can be the caller's mistake is refused before the answer; the
    /// fetching then runs as a task that `library.task` reports on, so a page
    /// reload does not end it (phase 3's D4). There is no deadline: a provider
    /// that cannot be reached fails.
    ///
    /// Nothing is overwritten, and a failed download leaves the files it
    /// finished, so asking again fetches only what is missing.
    pub(super) async fn download(&self, params: Download) -> Result<DownloadStarted, Error> {
        // The members serving it would refuse its content anyway (5b-5b).
        let membership = self.node.membership();
        if !membership.pledges_the_minimum(&self.node.id()) {
            return Err(Error::failed(format!(
                "downloading needs a pledge of at least {} bytes, the group's minimum; pledge first",
                membership.settings().min_pledge_bytes
            )));
        }
        let dest = self.download_destination(params.dest)?;
        // An item the read model does not have yet is one this node has not
        // synced, so "no such item" is the truth about this node.
        let item = self
            .store
            .item(params.item_id)
            .await?
            .ok_or_else(|| Error::failed(format!("no such item: {}", params.item_id)))?
            .item;
        let wanted = files_to_download(params.item_id, item.files, params.file.as_deref())?;
        let targets = targets_in(&dest, wanted).await?;
        self.store
            .mark_used(params.item_id, SystemTime::now())
            .await?;
        let reserved = self
            .make_room_for_download(params.item_id, &targets)
            .await?;

        let bytes = targets.iter().map(|target| target.record.size).sum();
        let task = self.tasks.start_download(
            params.item_id,
            item.title.clone(),
            targets.len() as u64,
            bytes,
        );
        let answer = DownloadStarted {
            task_id: task.id(),
            item_id: params.item_id,
            title: item.title,
            files: targets
                .iter()
                .map(|target| DownloadTarget {
                    file: target.record.blob,
                    filename: target.filename.clone(),
                    path: target.path.clone(),
                })
                .collect(),
        };
        let providers = self.providers_of(&params.item_id);
        self.finish_download_in_background(params.item_id, targets, providers, task, reserved);
        Ok(answer)
    }

    /// Makes room for the files of `targets` not at their destination yet,
    /// held until the download ends, and refuses the download when even the
    /// whole cache is not room enough. The cache is evicted all the same, so
    /// asking again after freeing some space finds it free.
    async fn make_room_for_download(
        &self,
        item_id: ItemId,
        targets: &[Target],
    ) -> Result<Reservation, Error> {
        // Each blob once: two files may share it (C63).
        let files: BTreeMap<ContentHash, u64> = targets
            .iter()
            .filter(|target| !target.in_place)
            .map(|target| (target.record.blob, target.record.size))
            .collect();
        let (room, reserved) = self
            .storage
            .make_room(item_id, KeepReason::Cache, files)
            .await?;
        if let Room::Short(short_by) = room {
            return Err(Error::failed(format!(
                "no room for this download: it would take this node {short_by} bytes over its \
                 storage limit even with the whole cache evicted"
            )));
        }
        Ok(reserved)
    }

    /// Where a download writes: the directory named, which has to exist
    /// already, since creating it would turn a mistyped path into a new
    /// directory; or the node's own, created if need be.
    fn download_destination(&self, dest: Option<PathBuf>) -> Result<PathBuf, Error> {
        let dest = match dest {
            Some(dest) => dest,
            None => {
                std::fs::create_dir_all(&self.downloads).map_err(|error| {
                    Error::failed(format!("{}: {error}", self.downloads.display()))
                })?;
                self.downloads.clone()
            }
        };
        if !dest.is_dir() {
            return Err(Error::invalid_params(format!(
                "{}: not a directory to write files into",
                dest.display()
            )));
        }
        Ok(dest)
    }

    /// Every other member, in the order to ask them for `item_id`.
    fn providers_of(&self, item_id: &ItemId) -> Vec<MemberId> {
        let me = self.node.id();
        self.seen().ask_order(
            item_id,
            self.node
                .membership()
                .members()
                .map(|record| record.member_id)
                .filter(|member| *member != me),
        )
    }

    /// Fetches and writes `targets` for `task` in the background, then
    /// rechecks whether this node holds the item before the task says it has
    /// finished, so whoever waits on it finds the item held.
    fn finish_download_in_background(
        &self,
        item_id: ItemId,
        targets: Vec<Target>,
        providers: Vec<MemberId>,
        mut task: tasks::Download,
        reserved: Reservation,
    ) {
        // A clone, because the task outlives this call; every field is a
        // handle onto something shared.
        let api = self.clone();
        tokio::spawn(
            async move {
                let fetched = api.fetch_all(item_id, targets, &providers, &mut task).await;
                drop(reserved);
                match fetched {
                    Ok(files) => {
                        api.recheck_holdings(item_id).await;
                        task.finish(files);
                    }
                    Err(error) => task.fail(error.message),
                }
            }
            .in_current_span(),
        );
    }

    /// Rechecks whether this node holds `item_id`. A download is the one way
    /// content arrives that the document never hears of.
    pub(super) async fn recheck_holdings(&self, item_id: ItemId) {
        let rechecked = async {
            let Some(item) = self.catalogue.item(item_id).await? else {
                return Ok(false);
            };
            self.catalogue.holdings().recheck(&item).await
        };
        if let Err(error) = rechecked.await {
            tracing::warn!(item = %item_id, %error, "could not work out whether this node now holds an item");
        }
    }

    /// `library.download`'s background half: fetches what is not here yet and
    /// writes every file out, reporting progress to `task` across all of them.
    /// A file already here counts as done at once; one counts towards
    /// `files_done` once it is written out, or was at its destination already.
    ///
    /// Every file taken from the store is kept as cache, tagged before it is
    /// fetched.
    async fn fetch_all(
        &self,
        item_id: ItemId,
        targets: Vec<Target>,
        providers: &[MemberId],
        task: &mut tasks::Download,
    ) -> Result<Vec<Downloaded>, Error> {
        let mut files = Vec::with_capacity(targets.len());
        let mut refresh = OneRefresh::of(self, providers);
        let mut done = 0;
        for Target {
            filename,
            record,
            path,
            in_place,
        } in targets
        {
            let hash = record.blob;
            if in_place {
                done += record.size;
                task.file_written(done);
                files.push(Downloaded {
                    file: hash,
                    filename,
                    path,
                    from: Source::Destination,
                });
                continue;
            }
            self.blobs.keep(KeepReason::Cache, item_id, hash).await?;
            // Asked before the network is: this node may be the one that
            // added the item, or may have downloaded it before, and in a
            // group of one there is nobody to ask at all.
            let already_here = self.blobs.has(hash).await?;
            if !already_here
                && let Err(failure) = self.fetch(hash, record.size, providers, done, task).await
            {
                // A fetch that failed is the first evidence that this node's
                // idea of where everybody is might be out of date, so it is
                // worth one question and one more attempt. The second error
                // is the one that surfaces: it is the more recent account of
                // the same thing, and the refresh happened in between.
                if !refresh.spend().await {
                    return Err(failure.into());
                }
                self.fetch(hash, record.size, providers, done, task).await?;
            }
            done += record.size;
            // Held until the file is written, so exports at once cannot each
            // take the same room.
            let _writing = match path.parent() {
                Some(dir) => {
                    // All of it is here by now; an absent one fails in `export`.
                    let size = self.blobs.size(hash).await?;
                    let room = self.storage.reserve_at(dir, size.unwrap_or(record.size));
                    Some(room.await?)
                }
                None => None,
            };
            if let Err(error) = self.blobs.export(hash, &path).await {
                if matches!(error, NetError::DamagedCopy { .. }) {
                    self.repairs.damaged(hash).await;
                }
                return Err(error.into());
            }
            task.file_written(done);
            files.push(Downloaded {
                file: hash,
                filename,
                path,
                from: if already_here {
                    Source::Store
                } else {
                    Source::Network
                },
            });
        }
        Ok(files)
    }

    /// Fetches one file of `declared` bytes, reporting to `task` how far the
    /// whole download has got: `before` bytes from the files already done,
    /// plus this one's.
    async fn fetch(
        &self,
        hash: ContentHash,
        declared: u64,
        providers: &[MemberId],
        before: u64,
        task: &mut tasks::Download,
    ) -> Result<(), NetError> {
        self.blobs
            .fetch_with_progress(hash, declared, providers.to_vec(), |got| {
                task.progress(before + got)
            })
            .await
    }

    /// `library.task` — how a download started by `library.download` is
    /// getting on, or how it ended.
    ///
    /// A task this node never started, or finished long enough ago to have
    /// been pruned, is refused alike: either way there is nothing to report.
    pub(super) fn task(&self, params: TaskParams) -> Result<TaskState, Error> {
        self.tasks
            .get(params.task_id)
            .ok_or_else(|| Error::failed(format!("no such task: {}", params.task_id)))
    }

    /// Asks a core node where the providers are. Called by [`OneRefresh`], once
    /// per download and only after a fetch has failed.
    ///
    /// A follower asks for the directory once, at startup, and an announcement
    /// is not repeated for a newcomer, so a member holding the only copy could
    /// stay unreachable for as long as both nodes run (P2-25).
    ///
    /// **The trigger is a fetch that failed, not a member without an address**:
    /// a peer restarted on a new port has one, at which nobody listens. A
    /// download whose providers are all reached asks nobody.
    ///
    /// Best effort: if no core node answers, the fetch's error is the better
    /// one to report. Without any core node a stale address stays stale.
    async fn find_the_providers(&self, providers: &[MemberId]) -> bool {
        // Counted for the log rather than to decide anything, and it earns
        // that: it separates the two failures that look alike from here.
        // `unplaced=0` says every provider resolved and the fetch still
        // failed, so an address is stale or a holder is down; a non-zero
        // count says this node simply never learned where somebody is. They
        // want different things done about them, and the distinction cost a
        // day to establish the first time.
        let unplaced = providers
            .iter()
            .filter(|member| self.node.known_addresses().address_of(**member).is_none())
            .count();
        tracing::debug!(
            unplaced,
            of = providers.len(),
            "a fetch failed; asking a core node where the providers are"
        );

        let answered = self.node.refresh_addresses().await;
        if !answered {
            tracing::debug!("no core node said where the providers are");
        }
        answered
    }
}

/// The files of `item_id` a download asks for, by name: the one `file`
/// names, or all.
fn files_to_download(
    item_id: ItemId,
    mut files: BTreeMap<String, FileRecord>,
    file: Option<&str>,
) -> Result<Vec<(String, FileRecord)>, Error> {
    let wanted: Vec<(String, FileRecord)> = match file {
        Some(filename) => {
            let record = files.remove(filename).ok_or_else(|| {
                Error::invalid_params(format!("{item_id} has no file {filename:?}"))
            })?;
            vec![(filename.to_owned(), record)]
        }
        None => files.into_iter().collect(),
    };
    if wanted.is_empty() {
        return Err(Error::failed(format!(
            "{item_id}: this item has no files yet"
        )));
    }
    Ok(wanted)
}

/// Where in `dest` each file goes, checked before anything is fetched.
///
/// Nothing is overwritten: a file already at its target is refused unless it is
/// this file byte for byte, as a failed earlier download leaves it. So are two
/// files on one path, which another build may have written; `file` picks one.
/// Only a filename's last component is used, as it comes from the shared
/// document.
async fn targets_in(dest: &Path, wanted: Vec<(String, FileRecord)>) -> Result<Vec<Target>, Error> {
    let mut taken: BTreeMap<PathBuf, String> = BTreeMap::new();
    let mut targets: Vec<Target> = Vec::with_capacity(wanted.len());
    for (filename, record) in wanted {
        let name = Path::new(&filename).file_name().ok_or_else(|| {
            Error::failed(format!("{filename:?} is not a filename this can write"))
        })?;
        let target = dest.join(name);
        if let Some(other) = taken.get(&target) {
            return Err(Error::failed(format!(
                "{filename:?} and {other:?} are both written as {}; download them one at a time \
                 with `file`",
                target.display()
            )));
        }
        let in_place = target.exists();
        if in_place && !already_there(&target, record.blob, record.size).await? {
            return Err(Error::failed(format!(
                "{} already exists and is not this file; move or delete it to download \
                 this file again",
                target.display()
            )));
        }
        taken.insert(target.clone(), filename.clone());
        targets.push(Target {
            filename,
            record,
            path: target,
            in_place,
        });
    }
    Ok(targets)
}

/// One file `library.download` is to write, worked out and checked before the
/// task starts.
struct Target {
    filename: String,
    record: FileRecord,
    path: PathBuf,
    /// Already at `path`, byte for byte: nothing to fetch or write.
    in_place: bool,
}

/// Whether `path` holds exactly the `size` bytes `hash` names, which is the
/// plain BLAKE3 hash of them (`downloading_again_takes_only_what_is_missing`
/// checks that this stays so). On a blocking thread, as it reads the whole
/// file.
async fn already_there(path: &Path, hash: ContentHash, size: u64) -> Result<bool, Error> {
    let owned = path.to_owned();
    let same = tokio::task::spawn_blocking(move || -> std::io::Result<bool> {
        let metadata = std::fs::metadata(&owned)?;
        if !metadata.is_file() || metadata.len() != size {
            return Ok(false);
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update_reader(std::fs::File::open(&owned)?)?;
        Ok(hasher.finalize().as_bytes() == hash.as_bytes())
    })
    .await
    .map_err(|error| Error::failed_because(&error))?;
    same.map_err(|error| Error::failed(format!("{}: {error}", path.display())))
}

/// The single directory refresh a `library.download` is allowed, and whether it
/// has been used: for whichever file fails first, so it outlives any one fetch.
struct OneRefresh<'a> {
    api: &'a Api,
    providers: &'a [MemberId],
    spent: bool,
}

impl<'a> OneRefresh<'a> {
    fn of(api: &'a Api, providers: &'a [MemberId]) -> Self {
        Self {
            api,
            providers,
            spent: false,
        }
    }

    /// Spends the refresh, and answers whether the fetch that just failed is
    /// worth trying again. `false` once it has been spent: the directory is
    /// then as fresh as this node can make it.
    async fn spend(&mut self) -> bool {
        !std::mem::replace(&mut self.spent, true)
            && self.api.find_the_providers(self.providers).await
    }
}

/// `library.download`'s params.
///
/// `dest` is a directory on the node's machine, as `library.add`'s `files` are.
/// It must exist: creating it could turn a mistyped path into a new directory.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Download {
    item_id: ItemId,
    /// The node's own `downloads` when left out.
    #[serde(default)]
    dest: Option<PathBuf>,
    /// One file, by name; every file when left out.
    #[serde(default)]
    file: Option<String>,
}

/// `library.task`'s params.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TaskParams {
    task_id: TaskId,
}
