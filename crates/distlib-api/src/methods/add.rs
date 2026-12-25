//! `library.add`, and the uploads it takes.

use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use axum::body::Body;
use distlib_core::{FileRecord, Item, ItemId, ItemKind, KeepReason, PledgeStanding, Series};
use distlib_custody::Room;
use distlib_sync::ImportedFile;
use serde::{Deserialize, Serialize};

use super::Api;
use crate::{
    answers::Added,
    rpc::Error,
    uploads::{Staged, UploadError, UploadId, Uploaded},
};

impl Api {
    /// `library.add` — hash a file set, store it as blobs, and write a
    /// catalogue entry for it (2b-2; §6.1's "v1 — exact" dedup).
    ///
    /// The files are the item for good: `item_id` is their fingerprint (§5.2,
    /// D4). An item already at that id is left as it is, so a worse guess at
    /// a title cannot replace a better one. Two nodes adding the same files
    /// compute the same id, so they converge on one item without
    /// coordinating.
    ///
    /// Every file imported is kept as this node's own, whether or not the
    /// item was new: whoever adds files means to share them.
    pub(super) async fn add(&self, params: Add) -> Result<Added, Error> {
        // Taken first, so a refused call still deletes its uploads, when
        // `_staged` is dropped.
        let (uploaded, _staged) = self.take_uploads(&params.uploads)?;
        let (item, imported) = self
            .item_from_files(files_or_uploads(&params.files, &uploaded)?)
            .await?;
        let id = item.id;
        // One add at a time through its checks: each counts the ones before
        // it, against the pledge and the storage limit (#310).
        let existing = self.catalogue.item(id).await?;
        let (growth, requirement, _admitted) = {
            let mut unprojected = self.unprojected_adds.0.lock().await;
            // An add of the same files at once is written but not read yet.
            let growth: u64 = if existing.is_some() || unprojected.contains_key(&id) {
                0
            } else {
                item.blob_sizes().into_values().fold(0, u64::saturating_add)
            };
            let requirement = self.requirement(growth, &mut unprojected).await?;
            if growth > 0 && requirement.standing() == PledgeStanding::FarUnder {
                return Err(Error::failed(requirement.far_under("adding these files")));
            }
            // Held until the files are kept, which counts them from then on.
            let (room, admitted) = self.storage.admit_own(id, item.blob_sizes()).await?;
            if let Room::Short(short_by) = room {
                tracing::warn!(item = %id, short_by, "over the storage limit with the whole cache evicted");
            }
            if growth > 0 {
                unprojected.insert(id, growth);
            }
            (growth, requirement, admitted)
        };
        let created = existing.is_none();
        let written = self.keep_and_write(item, &imported, existing, params).await;
        if written.is_err() && growth > 0 {
            self.unprojected_adds.0.lock().await.remove(&id);
        }
        let title = written?;
        self.recheck_holdings(id).await;
        Ok(Added {
            item_id: id,
            created,
            title,
            under_pledged: requirement.under_pledged(),
        })
    }

    /// Keeps `imported` as this node's own, then writes `item` unless it is
    /// `existing` already; answers with its title.
    async fn keep_and_write(
        &self,
        item: Item,
        imported: &[ImportedFile],
        existing: Option<Item>,
        params: Add,
    ) -> Result<Option<String>, Error> {
        let id = item.id;
        // Kept before the item is written, so the catalogue never names files
        // nothing keeps (#185). An add that fails or stops in between leaves
        // tags of an item nobody can see, let go of at the next start, when no
        // other add can need them.
        for file in imported {
            self.blobs.keep(KeepReason::Own, id, file.hash).await?;
        }
        match existing {
            Some(existing) => {
                // Nothing written, so the tags above go on disk here.
                self.catalogue.flush().await?;
                Ok(existing.title)
            }
            None => self.write_new_item(item, params).await,
        }
    }

    /// Receives one upload for `library.add`, of the `declared` bytes its
    /// sender said: refused when larger than an upload may be, or when it
    /// would leave the volume short of its free space (#280).
    pub async fn receive_upload(
        &self,
        filename: &str,
        declared: u64,
        body: Body,
    ) -> Result<Uploaded, UploadError> {
        let max = self.uploads.max_bytes();
        if declared > max {
            return Err(UploadError::TooLarge { max });
        }
        // Held while it is written; once it is, the volume's free space shows
        // it.
        let _writing = self.storage.reserve_for_file(declared).await?;
        self.uploads.receive(filename, declared, body).await
    }

    /// Takes the uploads named: their paths, and the guards that delete them
    /// when dropped.
    fn take_uploads(&self, uploads: &[UploadId]) -> Result<(Vec<PathBuf>, Vec<Staged>), Error> {
        let taken: Vec<_> = uploads
            .iter()
            .map(|upload| self.uploads.take(*upload))
            .collect::<Result<_, _>>()
            .map_err(|error| Error::invalid_params_because(&error))?;
        Ok(taken.into_iter().unzip())
    }

    /// An item of the files at `paths`, its id the fingerprint of what it
    /// holds, and the imported blobs, each once, kept until they are tagged.
    /// Two files with the same bytes are two files (C63); two different files
    /// under one name are refused here, while whoever named them can still
    /// rename one, and the same file given twice is one.
    async fn item_from_files(&self, paths: &[PathBuf]) -> Result<(Item, Vec<ImportedFile>), Error> {
        let mut named: BTreeMap<String, (&PathBuf, FileRecord)> = BTreeMap::new();
        let mut imported = BTreeMap::new();
        for path in paths {
            let (file, filename, record) = self.hash_file(path).await?;
            if let Some((first, earlier)) = named.get(&filename) {
                if earlier.blob == record.blob {
                    continue;
                }
                return Err(Error::invalid_params(format!(
                    "{} and {} are two different files both called {filename} — rename one, \
                     since an item's files have to be tellable apart by the names they are \
                     stored under",
                    first.display(),
                    path.display(),
                )));
            }
            imported.entry(file.hash).or_insert(file);
            named.insert(filename, (path, record));
        }
        let files = named
            .into_iter()
            .map(|(filename, (_, record))| (filename, record))
            .collect();
        let item = Item::of_files(files)
            .expect("`files` is non-empty: the params ask for at least one file");
        Ok((item, imported.into_values().collect()))
    }

    /// Writes `item` as a new item, with every field `params` gives; answers
    /// with its title.
    async fn write_new_item(&self, mut item: Item, params: Add) -> Result<Option<String>, Error> {
        item.kind = Some(params.kind);
        item.title = params.title;
        item.authors = (!params.authors.is_empty()).then_some(params.authors);
        item.genres = (!params.genres.is_empty()).then_some(params.genres);
        item.series = params.series;
        item.year = params.year;
        item.lang = params.lang;
        item.description = params.description;
        self.catalogue.write(&item).await?;
        Ok(item.title)
    }

    /// Hashes and stores one local file for `library.add`, and describes it
    /// for the item's file list.
    ///
    /// **`format` is the file's extension, lower-cased.** Sniffing the actual
    /// container would be more honest, but nothing here reads file contents
    /// beyond hashing them, and an operator naming a `.epub` file is not a
    /// case worth a parsing dependency over. `seq`, `disc` and `duration` are
    /// left `None` for the same reason `library.add` takes no per-file
    /// arguments for them yet — chaptered audiobooks are real, but nothing
    /// calls this with that shape today.
    async fn hash_file(
        &self,
        path: &std::path::Path,
    ) -> Result<(ImportedFile, String, FileRecord), Error> {
        let filename = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::invalid_params(format!("{}: not a file path", path.display())))?
            .to_owned();
        let format = path
            .extension()
            .and_then(|ext| ext.to_str())
            .map(str::to_lowercase)
            .ok_or_else(|| {
                Error::invalid_params(format!(
                    "{}: no file extension to record as its format",
                    path.display()
                ))
            })?;

        // Held while the file is copied into the store. A path that cannot be
        // read is left to `add_file`, which says why.
        let size = tokio::fs::metadata(path)
            .await
            .map_or(0, |metadata| metadata.len());
        let _importing = self.storage.reserve_for_file(size).await?;
        let file = self.catalogue.add_file(path).await?;

        let record = FileRecord {
            blob: file.hash,
            format,
            size: file.size,
            seq: None,
            disc: None,
            title: None,
            duration: None,
        };
        Ok((file, filename, record))
    }
}

/// This node's adds written to the catalogue and not in the read model yet,
/// with the bytes each adds to what this node added: counted against its
/// pledge beside what the read model has (#310). Held by one add at a time,
/// from its pledge check until it is written, so adds at once count each
/// other.
#[derive(Debug, Clone, Default)]
pub struct UnprojectedAdds(pub(super) Arc<tokio::sync::Mutex<BTreeMap<ItemId, u64>>>);

/// The files `library.add` was given: paths on this node, or uploads, not
/// both.
fn files_or_uploads<'a>(
    files: &'a [PathBuf],
    uploaded: &'a [PathBuf],
) -> Result<&'a [PathBuf], Error> {
    match (files.is_empty(), uploaded.is_empty()) {
        (false, true) => Ok(files),
        (true, false) => Ok(uploaded),
        (true, true) => Err(Error::invalid_params("library.add needs at least one file")),
        (false, false) => Err(Error::invalid_params(
            "library.add takes files or uploads, not both",
        )),
    }
}

/// `library.add`'s params.
///
/// `files` are local paths on the machine this node's API runs on — the
/// listener is loopback and token-gated (§7.1, P1-25), so "local to the
/// caller" and "local to this node" are the same machine.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Add {
    kind: ItemKind,
    /// Paths on the node's machine — the CLI's door.
    #[serde(default)]
    files: Vec<PathBuf>,
    /// What `POST /upload` answered with — the browser's. Exactly one of the
    /// two is given.
    #[serde(default)]
    uploads: Vec<UploadId>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    authors: Vec<String>,
    #[serde(default)]
    genres: Vec<String>,
    #[serde(default)]
    series: Option<Series>,
    #[serde(default)]
    year: Option<i32>,
    #[serde(default)]
    lang: Option<String>,
    #[serde(default)]
    description: Option<String>,
}
