//! What a catalogue entry is: the item schema of §5.2, and the keys it lives
//! under. Keys and bytes only; `distlib-sync` puts them in a document.
//!
//! **A key per field**, not a record per item: iroh-docs keeps the last write
//! per key, so two members editing two fields of one item both keep their edit.
//!
//! **One key for all of an item's files**, written once. An item is its files
//! (P5-66): its id is their fingerprint, and a reader leaves out a list that
//! does not match it, as anybody may write the key.
//!
//! **Files are keyed by name**, each naming its blob, so two files with the
//! same bytes stay two (C63).
//!
//! **Every value is JSON**, those §5.2 writes as bare strings included, so
//! there is one way to read them.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    str::FromStr as _,
};

use serde::{Deserialize, Serialize};

use crate::id::{ContentHash, ItemId};

/// The prefix every catalogue item key starts with.
const ITEMS: &str = "item";

/// The last segment of the key holding an item's files.
const FILES: &str = "files";

/// What kind of thing an item is (§5.2's `type`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ItemKind {
    Ebook,
    Audiobook,
    Video,
    Other,
}

impl fmt::Display for ItemKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ebook => "ebook",
            Self::Audiobook => "audiobook",
            Self::Video => "video",
            Self::Other => "other",
        })
    }
}

/// Where an item sits in a series.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Series {
    pub name: String,
    /// Fractional on purpose: novellas are numbered 2.5 and the world is not
    /// going to stop doing that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<f32>,
}

/// One file of an item, under its name in [`Item::files`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FileRecord {
    /// Its bytes, which another file of the item may share (C63).
    pub blob: ContentHash,
    /// Container or codec as an operator would say it: `epub`, `mp3`, `mkv`.
    pub format: String,
    pub size: u64,
    /// Playback order for chapterised media, and the disc it came from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disc: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<u64>,
}

/// The item's fields, stated once: the variant, the name in the key, the member
/// of [`Item`] that holds it, and that member's type.
///
/// One table, since a variant missing from `parse` or from the entries written
/// would compile, and the field silently never be read or written.
/// [`ItemFields`] comes from it too. [`Item`] is written out by hand for its
/// doc comments; the table assigns to its members, so the two cannot disagree.
macro_rules! fields {
    ($($variant:ident => $name:literal, $member:ident: $ty:ty;)+) => {
        /// One field of an item — one key in the document.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum Field {
            $($variant,)+
        }

        impl Field {
            /// Every field there is, in the order an item writes them.
            pub const ALL: &[Self] = &[$(Self::$variant,)+];

            /// The name this field has in a key.
            ///
            /// [`Field::Kind`] is `type`, because the key is the wire format
            /// and §5.2 named it; `kind` is only what Rust can spell.
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $name,)+
                }
            }

            fn parse(name: &str) -> Option<Self> {
                match name {
                    $($name => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }

        impl Item {
            /// One entry per field this item has something to say about.
            fn field_entries(&self) -> impl Iterator<Item = (String, Vec<u8>)> {
                [$(self.field_entry(Field::$variant, self.$member.as_ref()),)+]
                    .into_iter()
                    .flatten()
            }

            fn absorb_field(&mut self, field: Field, value: &[u8]) -> Absorbed {
                match field {
                    $(Field::$variant => take(&mut self.$member, value),)+
                }
            }

            /// Sets the fields `fields` has a value for, and leaves the rest.
            pub fn set(&mut self, fields: ItemFields) {
                $(
                    if let Some(value) = fields.$member {
                        self.$member = Some(value);
                    }
                )+
            }
        }

        /// Some of an item's fields, each optional — what an edit says.
        ///
        /// A field left out is not a field set to nothing: it is left as it
        /// is. Named as [`Item`]'s members are, so `kind` rather than the
        /// key's `type`, and an unknown name is refused rather than ignored.
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields)]
        pub struct ItemFields {
            $(
                #[serde(default, skip_serializing_if = "Option::is_none")]
                pub $member: Option<$ty>,
            )+
        }
    };
}

fields! {
    Kind        => "type",        kind:        ItemKind;
    Title       => "title",       title:       String;
    Authors     => "authors",     authors:     Vec<String>;
    Genres      => "genres",      genres:      Vec<String>;
    Series      => "series",      series:      Series;
    Year        => "year",        year:        i32;
    Lang        => "lang",        lang:        String;
    Description => "description", description: String;
}

/// A key in the catalogue document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    /// `item/{item_id}/{field}`
    Field { item: ItemId, field: Field },
    /// `item/{item_id}/files`
    Files { item: ItemId },
}

impl Key {
    /// The key as it is written in the document.
    pub fn encode(&self) -> String {
        match self {
            Self::Field { item, field } => format!("{ITEMS}/{item}/{}", field.as_str()),
            Self::Files { item } => format!("{ITEMS}/{item}/{FILES}"),
        }
    }

    /// Reads a key back, or `None` if this build does not recognise it.
    ///
    /// **Not an error.** The catalogue is one document for the whole group and
    /// grows keys over time — phase 4's ratings live beside these, and a field
    /// added next year will arrive at a node running this build. Anything not
    /// recognised is somebody else's key, and the answer is to leave it alone.
    pub fn parse(key: &[u8]) -> Option<Self> {
        let key = std::str::from_utf8(key).ok()?;
        let mut parts = key.split('/');
        if parts.next()? != ITEMS {
            return None;
        }
        let item = ItemId::from_str(parts.next()?).ok()?;
        let third = parts.next()?;
        let key = if third == FILES {
            Self::Files { item }
        } else {
            Self::Field {
                item,
                field: Field::parse(third)?,
            }
        };
        parts.next().is_none().then_some(key)
    }

    /// The item this key is about.
    pub const fn item(&self) -> ItemId {
        match self {
            Self::Field { item, .. } | Self::Files { item } => *item,
        }
    }

    /// Every key belonging to `item`, as a prefix to read or watch.
    pub fn prefix_of(item: ItemId) -> String {
        format!("{ITEMS}/{item}/")
    }

    /// Every item key there is, as a prefix to read or watch.
    ///
    /// The whole-catalogue counterpart of [`Self::prefix_of`], and what a read
    /// model replays. Narrower than reading the document, deliberately: the
    /// catalogue is one document with key prefixes, and phase 4's ratings live
    /// beside these.
    pub fn all_items() -> String {
        format!("{ITEMS}/")
    }
}

/// What happened when an entry was folded into an [`Item`].
///
/// Every arm is a fact about the entry rather than a failure, because on a
/// node that is reading what a *different build* wrote, the last two are
/// ordinary. The caller decides which of them are worth a log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Absorbed {
    /// Folded in.
    Took,
    /// A well-formed key about some other item.
    NotThisItem,
    /// A key this build does not recognise — another item's kind of key, a
    /// field added by a newer build, or phase 4's ratings.
    Unknown,
    /// A key we know, holding a value we cannot read. The field keeps
    /// whatever it had.
    Unreadable,
    /// A file list whose files do not fingerprint to the item's id, so not
    /// the item's: left out, and the item keeps whatever it had.
    WrongFingerprint,
}

/// One catalogue item, assembled from the entries that make it up.
///
/// Every field is optional because an item *is* its entries: a node that has
/// synced three of them holds an item with three fields, and that is a
/// truthful answer rather than a partial one.
#[derive(Debug, Clone, PartialEq)]
pub struct Item {
    pub id: ItemId,
    pub kind: Option<ItemKind>,
    pub title: Option<String>,
    pub authors: Option<Vec<String>>,
    pub genres: Option<Vec<String>>,
    pub series: Option<Series>,
    pub year: Option<i32>,
    pub lang: Option<String>,
    pub description: Option<String>,
    /// By filename.
    pub files: BTreeMap<String, FileRecord>,
}

impl Item {
    /// An item with nothing said about it yet.
    pub fn new(id: ItemId) -> Self {
        Self {
            id,
            kind: None,
            title: None,
            authors: None,
            genres: None,
            series: None,
            year: None,
            lang: None,
            description: None,
            files: BTreeMap::new(),
        }
    }

    /// The entries to write for what this item *says*.
    ///
    /// **Absent fields produce no entry**: `title: null` is a write too, and
    /// under last-writer-wins would erase a title somebody else had just filled
    /// in. The files are one entry, and none when there are no files.
    pub fn entries(&self) -> Vec<(String, Vec<u8>)> {
        let files = (!self.files.is_empty())
            .then(|| {
                Some((
                    Key::Files { item: self.id }.encode(),
                    encode(Some(&self.files))?,
                ))
            })
            .flatten();
        self.field_entries().chain(files).collect()
    }

    /// One field's entry, or nothing at all when the field is not set.
    fn field_entry<T: Serialize>(
        &self,
        field: Field,
        value: Option<&T>,
    ) -> Option<(String, Vec<u8>)> {
        Some((
            Key::Field {
                item: self.id,
                field,
            }
            .encode(),
            encode(value)?,
        ))
    }

    /// Folds one entry in, reporting what it turned out to be.
    pub fn absorb(&mut self, key: &[u8], value: &[u8]) -> Absorbed {
        let Some(key) = Key::parse(key) else {
            return Absorbed::Unknown;
        };
        if key.item() != self.id {
            return Absorbed::NotThisItem;
        }
        match key {
            Key::Files { .. } => self.absorb_files(value),
            Key::Field { field, .. } => self.absorb_field(field, value),
        }
    }

    /// Takes a file list, if it is the one this item was added with.
    fn absorb_files(&mut self, value: &[u8]) -> Absorbed {
        let Ok(files) = serde_json::from_slice::<BTreeMap<String, FileRecord>>(value) else {
            return Absorbed::Unreadable;
        };
        if fingerprint_of(&files) != Some(self.id) {
            return Absorbed::WrongFingerprint;
        }
        self.files = files;
        Absorbed::Took
    }

    /// An item of `files` and nothing else said, under the id they
    /// fingerprint to; `None` for no files, as [`Self::fingerprint`].
    pub fn of_files(files: BTreeMap<String, FileRecord>) -> Option<Self> {
        let id = fingerprint_of(&files)?;
        Some(Self {
            files,
            ..Self::new(id)
        })
    }

    /// The fingerprint of this item's files (§5.2, as amended by P0-7).
    ///
    /// Answers `None` when the item has no files: an id derived from an empty
    /// set is the same id for every such item, and two items that are not the
    /// same thing must not share one.
    pub fn fingerprint(&self) -> Option<ItemId> {
        fingerprint_of(&self.files)
    }

    /// The blobs of its files, each once.
    pub fn blobs(&self) -> BTreeSet<ContentHash> {
        self.files.values().map(|file| file.blob).collect()
    }

    /// Its blobs, each once, with their sizes: the largest, should two
    /// files of one blob disagree.
    pub fn blob_sizes(&self) -> BTreeMap<ContentHash, u64> {
        self.files
            .values()
            .fold(BTreeMap::new(), |mut sizes, file| {
                let size = sizes.entry(file.blob).or_insert(file.size);
                *size = (*size).max(file.size);
                sizes
            })
    }
}

/// The fingerprint of `files`, or `None` when there are none: every file's
/// blob, so a blob two files share counts twice (C63).
fn fingerprint_of(files: &BTreeMap<String, FileRecord>) -> Option<ItemId> {
    let hashes: Vec<[u8; 32]> = files.values().map(|file| *file.blob.as_bytes()).collect();
    (!hashes.is_empty()).then(|| ItemId::from_content_hashes(&hashes))
}

/// Reads one field's value, or reports that this build cannot. The field is
/// then left as it was.
fn take<T: serde::de::DeserializeOwned>(into: &mut Option<T>, value: &[u8]) -> Absorbed {
    match serde_json::from_slice(value) {
        Ok(parsed) => {
            *into = Some(parsed);
            Absorbed::Took
        }
        Err(_) => Absorbed::Unreadable,
    }
}

/// JSON for a field that is set; nothing for one that is not.
///
/// Serialising cannot fail for any of these types — they are strings, numbers
/// and plain structs — so a failure here means the type grew something
/// unserialisable, and the field is dropped rather than the write refused.
fn encode<T: Serialize>(value: Option<&T>) -> Option<Vec<u8>> {
    let value = value?;
    match serde_json::to_vec(value) {
        Ok(bytes) => Some(bytes),
        Err(error) => {
            tracing::error!(%error, "a catalogue field could not be encoded; leaving it out");
            None
        }
    }
}
