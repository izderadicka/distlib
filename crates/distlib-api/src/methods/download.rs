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
    /// Everything that can be the caller's mistake is refused before the
    /// answer. The fetching then runs as a task that `library.task` reports
    /// on, so a page reload does not end it (phase 3's D4). `file` names a
    /// content hash, the key of an item's files. No deadline: a provider that
    /// cannot be reached fails rather than hangs.
    ///
    /// Nothing is overwritten, and a failed download leaves the files it
    /// finished: asking again fetches only what is missing.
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
    /// writes every file out, reporting progress to `task` as it goes.
    ///
    /// Progress is counted across all of the files, so a bar fills once per
    /// download rather than once per file: a file already here counts as done
    /// the moment it is found, and one being fetched counts what it has so far.
    /// A file counts towards `files_done` once it is written out — or at once,
    /// if it was at its destination already.
    ///
    /// Every file taken from the store is kept as cache, tagged before it is
    /// fetched so its bytes are kept from the moment they land.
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

    /// Asks a core node where the providers are.
    ///
    /// Called by [`OneRefresh`], which is what holds it to once per
    /// `library.download` and to only after a fetch has already failed.
    ///
    /// **The gap this closes, found by running §9's own acceptance.** A
    /// follower asks the core group for the directory exactly once, at
    /// startup, and latches on whatever came back. Two followers that start
    /// close together lose that race in one direction: the one already in the
    /// gossip swarm hears the other announce and learns it, while the one
    /// that arrives later hears nothing, because an announcement is an event
    /// and nothing repeats it for a newcomer. Nothing then asks again, so a
    /// member who holds the only copy of a file can stay unreachable for as
    /// long as both nodes run.
    ///
    /// **How often that really happens is not settled**, and the honest
    /// account is worth more here than a confident one. With a core node up,
    /// the startup ask usually covers it — a follower that arrives late gets
    /// the earlier one's address from the directory, and a peer that moves
    /// re-announces to everyone already in the swarm. Both were re-run by hand
    /// while this was moved onto the failure path, and both reached the holder
    /// on the first try. What is certain is the shape of the hole: one ask,
    /// at startup, with nothing that asks again, and a restarted core node
    /// answering it out of a directory that came back empty. This closes that
    /// without needing to know how wide it is, because on the path it now sits
    /// on it costs nothing until something has already gone wrong.
    ///
    /// **Why here rather than deeper down.** The phase plan carried this out
    /// of phase 2 saying what was missing was *a single point where "we had
    /// no address for this member" is observable* — a dial failure surfaces
    /// inside iroh, inside iroh-docs' downloader and at each protocol client,
    /// and none of them agree on what the phrase means. This method is such a
    /// point: it chose the provider list itself, it can ask the directory
    /// which of them it cannot place, and it is about to fail in front of
    /// somebody if it goes ahead regardless.
    ///
    /// **The trigger is a fetch that failed, not "we hold no address for this
    /// member".** The second was written first and never fired once: the
    /// common case is a peer that restarted on a new port, where the address
    /// lookup answers perfectly well — with somewhere nobody is listening any
    /// more. A node that cannot be placed at all and a node placed wrongly
    /// fail identically from here, and only the fetch knows the difference.
    /// It also means the happy path costs nothing: a download whose providers
    /// are all reachable never asks anybody anything.
    ///
    /// **Best effort, and deliberately quiet about its own failure.** A core
    /// node that is down or has nothing to say leaves the download exactly
    /// where it would have been, and the *fetch's* error is the better one to
    /// report — "could not fetch X from any of the offered providers" tells
    /// somebody who asked for a file more than "could not ask about an
    /// address" does.
    ///
    /// **What it cannot do**, said here because the acceptance run found it:
    /// the directory lives on core nodes, so a group whose core is entirely
    /// unreachable cannot learn anything new about where anybody is. A
    /// follower holding a stale address for a peer, with no core node to ask,
    /// stays stuck until one comes back. That is a bigger question than this
    /// method — see delta P2-25.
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
/// Nothing is overwritten. A file already at its target is refused unless it
/// is this file byte for byte, which is what a failed earlier download leaves.
/// Two files on one path are refused too: `library.add` refuses them, but
/// another member's build may have written them, and `file` picks one. A
/// filename comes from the shared document, so only its last component is
/// used.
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

/// Whether `path` holds exactly the `size` bytes `hash` names.
///
/// A content hash is iroh-blobs' hash, and that is the plain BLAKE3 hash of
/// the bytes — its tree only shapes the verified-streaming outboard, not the
/// root — so the file is hashed as it stands.
/// `downloading_again_takes_only_what_is_missing` is what would notice if
/// that stopped being true. On a blocking thread: it reads the whole
/// file, and a multi-gigabyte one takes seconds.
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

/// The single directory refresh a `library.download` is allowed, and whether
/// it has been used.
///
/// Exists so that "once per call" is a property of a thing with a name rather
/// than a flag passed around and checked. A download offers every member as a
/// provider, so a fetch that fails is the first evidence that this node's idea
/// of where anybody is may be out of date — worth one question to a core node,
/// and worth it for whichever file fails first rather than only for the first
/// file, which is why the state outlives any one fetch.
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
    /// worth trying again.
    ///
    /// `false` once it has been spent, whatever the answer was that time: the
    /// directory is then as fresh as this node can make it, so a fetch failing
    /// afterwards is failing for a reason no amount of asking will move. That
    /// is also what keeps this from becoming the thing the phase plan warned
    /// against — a node answering every transient failure with an RPC.
    async fn spend(&mut self) -> bool {
        !std::mem::replace(&mut self.spent, true)
            && self.api.find_the_providers(self.providers).await
    }
}

/// `library.download`'s params.
///
/// `dest` is a directory on the machine this node's API runs on, for the same
/// reason `library.add`'s `files` are local to it: the listener is loopback
/// and token-gated (§7.1, P1-25), so the caller's machine and the node's are
/// the same one. It must already exist — a download is not a reason to
/// create a directory tree somebody may have typed wrong.
///
/// `file` picks one of the item's files by content hash; left out, every file
/// the item has is downloaded. See [`Api::download`] for why a hash rather
/// than §7.1's `file_index`.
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
