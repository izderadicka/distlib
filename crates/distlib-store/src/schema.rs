//! The tables of §5.4, and the pragmas they are opened under.
//!
//! **`STRICT` on every table**, or an `INTEGER` column would accept the string
//! `"no"`. It needs SQLite 3.37, so the dependency is `bundled`.
//!
//! §5.2's `added_by`, `created` and `modified_by` have no columns, since the
//! catalogue has no such fields to fill them from.

/// Which shape of read model this build writes: its tables here, and the search
/// index's fields in `index.rs`.
///
/// **Bump it with any change to either**, in the PR that makes the change. A
/// read model of another version is thrown away, its clean stop with it, and a
/// replay refills it (C7, 6g-8b2). Only `last_used`, `blob_last_used` and
/// `alone_since` are not derived from the document, and are lost: the cache is
/// then equally old, and each item's time alone starts over.
///
/// Kept in SQLite's `PRAGMA user_version` and in the index directory's
/// `VERSION` file, since each half is opened on its own.
pub const READ_MODEL_VERSION: u32 = 13;

/// Run on every connection, before anything else.
///
/// `foreign_keys` is off by default, and the cascade that removes an item's
/// files needs it. `synchronous = NORMAL` under WAL may lose the last
/// transactions, which the next start's replay makes good.
pub(crate) const PRAGMAS: &str = "\
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA synchronous = NORMAL;
";

/// The tables themselves, created if they are not already there.
pub(crate) const TABLES: &str = "\
CREATE TABLE IF NOT EXISTS items (
    id            TEXT    PRIMARY KEY,
    kind          TEXT,
    title         TEXT,
    authors       TEXT,
    genres        TEXT,
    series        TEXT,
    series_index  REAL,
    year          INTEGER,
    lang          TEXT,
    description   TEXT,
    last_modified INTEGER NOT NULL,
    -- Who wrote its file list first (P5-66), member now or not. Their copy is
    -- their own (phase 5's D1), and its files count towards their pledge (D8).
    creator       TEXT    NOT NULL
) STRICT;

-- By name: two files of an item may share a blob (C63).
CREATE TABLE IF NOT EXISTS item_files (
    item     TEXT    NOT NULL REFERENCES items(id) ON DELETE CASCADE,
    filename TEXT    NOT NULL,
    blob     TEXT    NOT NULL,
    format   TEXT    NOT NULL,
    size     INTEGER NOT NULL,
    seq      INTEGER,
    disc     INTEGER,
    title    TEXT,
    duration INTEGER,
    PRIMARY KEY (item, filename)
) STRICT;

-- Which items a blob is part of, which the primary key cannot answer: it
-- leads with the item. Asked when a blob arrives or goes, to decide whether
-- its items are now held here (phase 4).
CREATE INDEX IF NOT EXISTS item_files_by_blob ON item_files (blob);

-- What members said about an item: one rating and one review each, the
-- latest. Only current members' — an expelled member's are left out when the
-- item is projected (D9) — so a read needs no join to be true.
CREATE TABLE IF NOT EXISTS ratings (
    item   TEXT    NOT NULL REFERENCES items(id) ON DELETE CASCADE,
    member TEXT    NOT NULL,
    rating INTEGER NOT NULL,
    PRIMARY KEY (item, member)
) STRICT;

CREATE TABLE IF NOT EXISTS reviews (
    item   TEXT NOT NULL REFERENCES items(id) ON DELETE CASCADE,
    member TEXT NOT NULL,
    review TEXT NOT NULL,
    PRIMARY KEY (item, member)
) STRICT;

-- Every current member's bookmarks. No reference to `items`: a bookmark can
-- point at an item whose own entries have not reached this node yet.
CREATE TABLE IF NOT EXISTS bookmarks (
    item          TEXT    NOT NULL,
    member        TEXT    NOT NULL,
    id            TEXT    NOT NULL,
    position      TEXT    NOT NULL,
    note          TEXT    NOT NULL,
    created_at    INTEGER NOT NULL,
    last_modified INTEGER NOT NULL,
    PRIMARY KEY (item, member, id)
) STRICT;

-- Every current member's entry for each wish, as the JSON the document holds:
-- what one member says about a wish, which the reader resolves (D10).
CREATE TABLE IF NOT EXISTS wish_entries (
    wish   TEXT NOT NULL,
    member TEXT NOT NULL,
    entry  TEXT NOT NULL,
    PRIMARY KEY (wish, member)
) STRICT;

CREATE TABLE IF NOT EXISTS wish_comments (
    wish    TEXT NOT NULL,
    member  TEXT NOT NULL,
    comment TEXT NOT NULL,
    PRIMARY KEY (wish, member)
) STRICT;

CREATE TABLE IF NOT EXISTS members (
    id           TEXT    PRIMARY KEY,
    display_name TEXT    NOT NULL,
    pledge_bytes INTEGER NOT NULL,
    is_core      INTEGER NOT NULL
) STRICT;

-- When this node last used each item: downloaded it or moved it into its
-- cache, in milliseconds since the Unix epoch. This node's own, not derived
-- from the document, so no replay writes it. No reference to `items`, whose
-- replay would cascade into it.
CREATE TABLE IF NOT EXISTS last_used (
    item    TEXT    PRIMARY KEY,
    used_at INTEGER NOT NULL
) STRICT;

-- When this node last served each blob, the same way. Kept by blob and joined
-- to `item_files` when read, so a copy served before this node's read model
-- has the item still counts once it does (seen on Windows CI: C47).
CREATE TABLE IF NOT EXISTS blob_last_used (
    blob    TEXT    PRIMARY KEY,
    used_at INTEGER NOT NULL
) STRICT;

-- Since when each item this node does not hold has been down to one live
-- copy, the same way, so a restart keeps the emergency delay (C60).
CREATE TABLE IF NOT EXISTS alone_since (
    item  TEXT    PRIMARY KEY,
    since INTEGER NOT NULL
) STRICT;

-- What each member added (phase 5's D8), kept up by every write of an item,
-- so that reading it costs the same at any catalogue size (6g-8e). `REAL`, as
-- the `TOTAL` it sums: one absurd size must not fail a write.
CREATE TABLE IF NOT EXISTS added_bytes (
    member TEXT PRIMARY KEY,
    bytes  REAL NOT NULL
) STRICT;

-- What the projection kept at a clean stop, as JSON, so that the next start
-- does not replay the document (6g-8b2). One row at most, taken at a start.
CREATE TABLE IF NOT EXISTS clean_stop (
    id     INTEGER PRIMARY KEY CHECK (id = 0),
    record TEXT    NOT NULL
) STRICT;
";
