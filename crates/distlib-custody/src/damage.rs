//! The damaged copies not put right yet, kept on disk (#280): a restart
//! withholds them again before this node announces anything, and repairs them
//! without waiting for a check to find them again.

use std::{
    collections::BTreeSet,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
};

use distlib_core::ContentHash;

/// The hashes of this node's copies found damaged and not put right yet, and
/// the file they are kept in: a JSON array of hex hashes.
#[derive(Debug, Clone)]
pub struct DamageRecord {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    file: PathBuf,
    hashes: Mutex<BTreeSet<ContentHash>>,
}

impl DamageRecord {
    /// What `file` holds; none if there is no file. One that cannot be read
    /// is logged and taken as none: the checks find those copies again.
    pub fn load(file: PathBuf) -> Self {
        let hashes = match std::fs::read(&file) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                tracing::warn!(file = %file.display(), %error, "could not read the damaged copies kept; the checks find them again");
                BTreeSet::new()
            }),
            Err(error) if error.kind() == io::ErrorKind::NotFound => BTreeSet::new(),
            Err(error) => {
                tracing::warn!(file = %file.display(), %error, "could not read the damaged copies kept; the checks find them again");
                BTreeSet::new()
            }
        };
        Self {
            inner: Arc::new(Inner {
                file,
                hashes: Mutex::new(hashes),
            }),
        }
    }

    /// Every hash recorded.
    pub fn hashes(&self) -> BTreeSet<ContentHash> {
        self.lock().clone()
    }

    /// Records `hash`, and saves the record before answering.
    pub(crate) fn add(&self, hash: ContentHash) {
        let mut hashes = self.lock();
        if hashes.insert(hash) {
            self.save(&hashes);
        }
    }

    /// Lets go of `hash`, put right or gone, and saves the record.
    pub(crate) fn remove(&self, hash: ContentHash) {
        let mut hashes = self.lock();
        if hashes.remove(&hash) {
            self.save(&hashes);
        }
    }

    /// Writes `hashes` to the file. A failure leaves the record behind what
    /// is known here until the next change saves it, so a restart meanwhile
    /// would announce a damaged copy again.
    fn save(&self, hashes: &BTreeSet<ContentHash>) {
        let file = &self.inner.file;
        let written = serde_json::to_vec(hashes)
            .map_err(io::Error::from)
            .and_then(|bytes| write_whole(file, &bytes));
        if let Err(error) = written {
            tracing::error!(file = %file.display(), %error, "could not save the damaged copies; a restart before the next change would announce them again");
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<ContentHash>> {
        self.inner
            .hashes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Writes `bytes` to `file`, whole or not at all.
pub(crate) fn write_whole(file: &Path, bytes: &[u8]) -> io::Result<()> {
    let staged = file.with_extension("partial");
    std::fs::write(&staged, bytes)?;
    std::fs::rename(&staged, file)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code: a panic on a broken invariant is the point

    use super::*;

    fn hash(seed: u8) -> ContentHash {
        ContentHash::from_bytes([seed; 32])
    }

    #[test]
    fn the_record_survives_a_restart_and_a_bad_file_is_none() {
        let dir = tempfile::TempDir::new().unwrap();
        let file = dir.path().join("damaged.json");
        assert!(
            DamageRecord::load(file.clone()).hashes().is_empty(),
            "no file yet"
        );

        let record = DamageRecord::load(file.clone());
        record.add(hash(3));
        record.add(hash(5));
        record.remove(hash(3));
        assert_eq!(
            DamageRecord::load(file.clone()).hashes(),
            BTreeSet::from([hash(5)])
        );

        std::fs::write(&file, b"not json").unwrap();
        assert!(DamageRecord::load(file).hashes().is_empty());
    }

    #[test]
    fn the_record_is_saved_in_its_golden_encoding() {
        const GOLDEN: &str = r#"["0505050505050505050505050505050505050505050505050505050505050505","0707070707070707070707070707070707070707070707070707070707070707"]"#;
        let dir = tempfile::TempDir::new().unwrap();
        let file = dir.path().join("damaged.json");
        let record = DamageRecord::load(file.clone());
        record.add(hash(7));
        record.add(hash(5));
        assert_eq!(std::fs::read_to_string(&file).unwrap(), GOLDEN);
    }
}
