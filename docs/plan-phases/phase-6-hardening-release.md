# Phase 6 — Hardening & release

Sequencing plan for §9's Phase 6. Written before any code, and revised in place if a PR proves part
of it wrong — an entry that turned out to be mistaken is more useful corrected than deleted.

---

## Context

**Status: preliminary.** Agreed in outline with Ivan; Astra's release readiness review is still to
come, and its findings join this plan as a sub-phase of their own (6d).

Phase 5 is built, and much of it was hardening already: reviews, flakes and a mutation pass took
most of its ninety-four PRs. Phase 6 is therefore short: the few carried items v1 needs, the
documents a group founder needs, the first release, and §9's acceptance as the last step:

*10-node compose cluster survives scripted churn (random restarts + one partition) for 1 h with
catalogue convergence verified by hash.*

### §9's checklist against what exists

| §9 item | Where it stands |
|---|---|
| Multi-node test harness, in-process | **Exists** (`distlib/tests/common`), used since phase 1. |
| Compose-based chaos | **Not started** — 6e, last. |
| Cold-start replay and `admin.reindex` | **Exist**: the read model is replayed at every start (C7), and `admin.reindex` runs it on demand. |
| Backup and restore of the data dir, documented | **Not started** — 6c, with C65. |
| Rate limits: blob serving | **Exist**: node-wide download and upload limits (5b-2b, 5b-2c). |
| Rate limits: challenges | **Exist** as a group setting: `probe_every_secs`. |
| Rate limits: gossip | **Not started** — 6b-4 (Ivan). |
| Disk-full handling | **In part**: the storage limit refuses and evicts (5b-3); a disk that fills below the limit is untested — 6c-0, by hand first (Ivan). |
| Graceful shutdown | **Exists**, its order load-bearing (P4-2). |
| Docs: README, founding guide, relay and DNS guide | **README current** (#240); the guides are 6c. |

### Decided in discussion

- **Taken from phase 5's carried items (Ivan):** C41, C60, C51, C62, C63 and C46. The other
  eight it sent here — C45, C48, C49, C50, C52, C57, C64, C65 — stay open past v1, except C65's
  backup advice, which 6c writes.
- **C46 starts with a test that reproduces it.** If the fix turns out larger than dropping the
  stale promotion state at the node's own signed demotion, stop and discuss before going on.
- **Gossip is rate limited in v1 (Ivan):** 6b-4.
- **A full disk is tried by hand first (Ivan):** 6c-0 records what a node does on `ENOSPC`, and
  what needs code becomes PRs of its own.
- **#225 and #185 are closed (Ivan):** 5i fixed what they asked for; what they left is in C-items.
- **The compose chaos test goes last (Ivan),** after Astra's findings are fixed, so it tests the
  build that is released.

---

## Sub-phases

Each PR ends compiling, tested, and demonstrable by hand. One PR at a time, review before the next.

### 6a — custody's carried items

- **6a-1 — kept copies are checked (C41).** A node checks its own custody and own blobs now and
  then, a few at a time, against their hashes; a damaged one is dropped and fetched again, and the
  check is counted in `node.status`. **Acceptance:** a kept file damaged by hand is found and
  fetched back within one check interval, with no restart.
- **6a-2 — a restart keeps how long an item has been alone (C60).** The time each item went alone
  is stored locally and read back at start. **Acceptance:** a node restarted part way through the
  emergency delay makes its emergency copy at the original time, not a full delay later.
- **6a-3 — pending fetches reserve their space (C51).** Admission reserves each admitted fetch's
  bytes until it completes, fails or is cancelled. **Acceptance:** fetches admitted together never
  pass the storage limit.

### 6b — evidence, files and promotion

- **6b-1 — a pass clears only the failure it re-checked (C62).** A failure is cleared only by a
  probe of its recorded blob and chunk. **Acceptance:** #225's three-node case — a probe of another
  chunk leaves the failure in place.
- **6b-2 — two files may share their bytes (C63).** An item's file list may name one blob more than
  once, each under its own name. A catalogue encoding change: a golden test changes in the same PR.
  **Acceptance:** an item with two identical tracks downloads as two files.
- **6b-3 — a promotion cancelled before Raft adds the node (C46).** The reproducing test first;
  then, if it is small, the fix (see [Decided](#decided-in-discussion)). **Acceptance:** a node
  promoted and demoted before it became a learner is a plain member after the demotion and after a
  restart.

- **6b-4 — gossip is rate limited.** Messages from one member on the availability topic beyond a
  rate are dropped and counted, so a member that floods the topic costs others little.
  **Acceptance:** a member sending heartbeats far faster than the interval has the excess dropped,
  and its ordinary beats still arrive.

### 6c — a full disk, documents and the first release

- **6c-0 — a full disk, by hand.** A node's disk filled below its storage limit, during a fetch, an
  add and a log write; what it does is recorded here, and what needs code is planned from it.

- **6c-1 — founding guide:** found a group, admit members, choose the settings, read status.
- **6c-2 — relay and DNS guide:** run a self-hosted relay and point a group at it.
- **6c-3 — backup and restore:** what to back up and how, `docs/` and the blobs together (C65).
- **6c-4 — the first release (C23):** the first `v*` tag runs release publishing — binaries and the
  GHCR image — for the first time.

### 6d — Astra's release readiness review

Placeholder: planned once the review arrives, each finding taken or deferred explicitly.

### 6e — §9's acceptance, the compose chaos test

A 10-node compose cluster under scripted churn — random restarts and one partition — for an hour,
then every node's catalogue compared by hash. Not in CI's lanes: run by hand, or as a separate job,
and its result recorded here.

---

## Verification

Per PR, as in phase 5: `cargo fmt --all`, `cargo clippy --workspace --all-targets --all-features --
-D warnings`, `cargo test-all`, hand-written mutations of the PR's key behaviours, and for UI PRs
`npm run check`, `npx vitest run` and `npm run e2e`.

At the end of the phase: 6e's run, and `manual-check.md` re-run on the release build.
