# Phase 6 — Hardening & release

Sequencing plan for §9's Phase 6. Written before any code, and revised in place if a PR proves part
of it wrong — an entry that turned out to be mistaken is more useful corrected than deleted.

---

## Context

**Status: preliminary; in progress — 6a-1 (#243), 6b-1 (#244), 6b-2a (#245), 6b-2b (#246), 6b-3 (#247), 6c-1 (#249), 6c-2 (#250), 6d-1 (#251), 6e-0, 6e-1a (#254), 6e-1b (#255), 6e-1c (#256), 6e-2 (#257), 6e-3 (#258), 6e-4 (#259), 6f-1a (#260), C67 (#261), the documents' check bounded (#262), gossip connections closed (#263), 6f-1b (#264), 6f-2 (#265), 6f-3 (#267), 6g-1 (#268), 6g-2 (#269), 6g-3 (#270), 6g-4 (#271), 6g-5 (#272), 6g-6a (#275), 6g-6b (#276), 6h-1 and 6g-7a (#281), 6g-7b (#285), 6g-7c (#286, #287), 6g-7d (#288), 6g-8a (#289), 6g-8b1 (#290), 6g-8b2 (#291), 6g-8c (#292), 6g-8d (#293), 6g-8e (#294), 6g-8f (#295), 6g-8g1 (#296), 6g-8g2 (#297), 6g-8g3 (#298), 6g-8h (#299), the memory target relaxed (#300), 6g-8i1 (#301), 6g-8i2 (#302), 6g-8i3 (#303), 6g-8j (#304), 6g-8k (#305), rc.2, 6h-2's drills (#307), 6h-2b (#308), 6h-2c (#309), 6g-9a (#311), 6g-9b (#312), 6g-9c (#313), 6g-9d (#314), rc.3, 6g-9e (#316), 6g-9f (#317), rc.4, review fixes (#321), a refactoring (#322–#330), rc.5.** Agreed in outline with Ivan, and rebuilt around Astra's production
readiness review, **#242, which is authoritative for the release (Ivan)**: its six gates and its
release stop are this phase's sub-phases, and a departure from one is a decision recorded below, with
its argument. The review's verdict on `e17882f`: no-go for a community that relies on distlib as its
archive; a small pilot with independent, verified backups is reasonable.

Phase 6 ends with §9's acceptance, extended by #242's soak and drills:

*10-node compose cluster survives scripted churn (random restarts + one partition) for 1 h with
catalogue convergence verified by hash.*

### §9's checklist against what exists

| §9 item | Where it stands |
|---|---|
| Multi-node test harness, in-process | **Exists** (`distlib/tests/common`), used since phase 1. |
| Compose-based chaos | **Not started** — 6h, last. |
| Cold-start replay and `admin.reindex` | **Exist**; reindex reports done even when items failed to project — 6g. |
| Backup and restore of the data dir, documented | **Documented** (6g-6b), with C65; drilled in 6h-2. |
| Rate limits: blob serving, challenges | **Exist**: node-wide download and upload limits (5b-2b, 5b-2c); `probe_every_secs`. |
| Rate limits: gossip | **Not started** — 6e (Ivan). |
| Disk-full handling | **In part**: the storage limit refuses and evicts (5b-3); in-flight bytes and a disk that fills below the limit are not covered — 6e. |
| Graceful shutdown | **Exists**, its order load-bearing (P4-2). |
| Docs: README, founding guide, relay and DNS guide | **README current** (#240); founding and relay guides (6g-6a). |

### Decided in discussion

- **#242 is authoritative (Ivan).** Each gate's acceptance is taken as written unless a decision
  below says otherwise.
- **Taken from phase 5's carried items:** C41, C60, C51, C62, C63 and C46 (Ivan); #242 takes C1 and
  C3 into gate 5's measurements. C45, C48, C49, C50, C52, C57 and C64 stay open past v1. C65 is
  covered by 6g's runbook.
- **C46 starts with a test that reproduces it.** If the fix turns out larger than dropping the
  stale promotion state at the node's own signed demotion, stop and discuss before going on.
- **Gossip is rate limited in v1 (Ivan).**
- **A full disk is tried by hand first (Ivan),** at the start of 6e, so that what needs code is
  known before it is written.
- **#225 and #185 are closed (Ivan):** 5i fixed what they asked for; what they left is in C-items
  and #242.
- **The compose chaos test goes last (Ivan),** so it tests the build that is released.

### Where this plan departs from #242 — agreed with Ivan

- **D1 — independent copies are an operator policy, not placement code.** #242 notes that
  placement counts member identities, so members sharing a disk or a site give fewer independent
  copies than `replicas`. The log knows identities, not hosts or sites; placement by failure domain
  is a design change (a member would declare its site, and the score would spread over sites), in
  the same class as C34. v1 documents *one member per independent host and disk* in 6g's
  deployment policy, and the drill checks independent copies under that policy.
- **D2 — the supported size is what v1 measured.** v1 states the member, item and file counts 6f
  measured, on stated hardware; the design target (thousands of members, millions of items)
  is measured before it is advertised, not before v1. This is #242's own wording ("before
  advertising it"), made explicit.
- **D3 — "a failed migration with rollback" is drilled as what exists.** There is one data-dir format
  version (5d-6) and no migration yet: the drill is an old or newer format refused at start with a
  clear message, and a rollback by restoring the backup. A real migration brings its own drill.
- **D4 — quorum lost for good is out of v1.** #242 lists it as unverified, not as a gate. The
  runbook says what an operator can and cannot do; a recovery tool is later.

---

## Sub-phases

Each PR ends compiling, tested, and demonstrable by hand. One PR at a time, review before the next.
The PR counts are estimates.

### 6a — the release stop (1 PR)

- **6a-1 — `a_failure_another_member_recorded_is_rechecked_at_its_chunk`.** It timed out on Linux CI
  on master (run 46161478067): the founder never recorded the failure at the chunk. Diagnose timing,
  selection or propagation from the log, capture a deterministic regression, and get green CI on
  the exact candidate. If the cause is gate 1's evidence clearing, the fix moves into 6b-1.
  *Done:* not gate 1's clearing, and not a production fault. A probe verifies a whole group of
  16 chunks, so the founder's random probe failed at chunk 509, next to the test's 500; the third's
  random probes did too, and its record at 509 replaced the one the test wrote. Every re-check then
  went to 509. The test now has the book added by the third, and the founder pledges nothing:
  it holds no copy, so its only probe of the book is the re-check, and the third's probes are
  stopped before the failure is written.

### 6b — gate 1: verified repair and accurate hand-off evidence (3 PRs)

- **6b-1 — a failure is cleared only by its recorded location (C62).** A probe clears a failure only
  by passing the recorded blob and chunk. **Acceptance:** #242's two cases — a good chunk elsewhere
  in the same item, and a repair that restores all bytes but one at the recorded chunk — leave the
  failure in place and the custodian out of `real_holders`.
  *Done:* `record` clears this node's own failure only on a pass at its blob and chunk; the
  suspect share's re-check of its own failures is what clears one. The second case is
  `a_pass_elsewhere_in_the_item_leaves_a_failure_at_a_chunk_still_wrong`; the first is the same
  rule, so one test covers both. A failure kept means the copy stays out of `real_holders`
  (`failed_copies`).
- **6b-2 — a damaged local copy is repaired (C41, repair half).** When a local check fails, the
  holding is withdrawn, replacement bytes are fetched from a healthy peer and verified, and the
  holding is restored; the damaged copy is kept until the replacement is durable, as it may be the
  only one left. **Acceptance:** single-chunk damage with one healthy peer is repaired; with no
  healthy peer the copy is kept and reported; an interrupted repair resumes after a restart.
  *Split in two, and the restart case moved to 6b-3 (P6-1):*
  - **6b-2a — `Blobs::repair`.** *Done.* iroh-blobs cannot replace a blob it holds in full, only
    collect one nothing keeps, so (Ivan's choice, of that or releasing the copy and waiting for a
    collection): the blob is fetched from the first provider whose copy verifies, chunk by chunk as
    it arrives, into a file beside the store's, then copied over the store's file in place — in
    place, since the store may hold it open. The damaged copy stays until then.
    `a_damaged_copy_is_repaired_from_a_provider_whose_copy_verifies` (a damaged provider passed
    over), `a_repair_nobody_can_serve_fails_and_keeps_the_damaged_copy`.
  - **6b-2b — the repair service.** A download whose export finds the copy damaged hands it over:
    the item is withdrawn from this node's holdings, repaired from its other holders, retried on
    5i-4's backoff while none serves it, counted in `node.status`, and announced again once put
    right.
    *Done:* `Repairs` in distlib-custody. A download whose export says `DamagedCopy` hands the blob
    over, and the items it is a file of are withheld from the heartbeat at once (P6-2) — by blob,
    so an item with two damaged files waits for both, and one evicted and kept again stays
    withheld. Repairs run one at a time, from those items' holders first, in ask order. A provider that does not connect within 10 s, or
    stalls for 30 s, is passed over. While none serves a copy that verifies, the copy is kept and
    tried again on 5i-4's backoff; once the blob is no longer kept here it is dropped. Once put
    right its items are announced again. `node.status` has `repairs` (`damaged`, `repaired`), and
    `distlib status` a line and a warning while any waits.
    `a_damaged_copy_a_download_finds_is_repaired_from_a_holder`,
    `a_damaged_copy_nobody_can_repair_is_withheld_and_kept`.
- **6b-3 — kept copies are checked in the background (C41, check half).** Bounded and resumable: a
  few blobs at a time, oldest-checked first, its position surviving a restart. `node.status` shows
  the last success, the oldest unchecked copy and the failures outstanding. **Acceptance:** a kept
  file damaged by hand is found and repaired within one cycle, with no download asked for.
  *Done (P6-3):* `Checks` in distlib-custody. Each kept blob in hash order, listed once a pass,
  is read back and hashed (`Blobs::verify`; a file gone counts as damage unless the blob is small
  enough to be kept inline) and a damaged one handed to 6b-2b's repairs. A light check, bit rot
  being the file system's business: paced by `[storage] check_percent_per_week` to read about
  that share of the kept bytes a week (10%, so a pass in some ten weeks; at most a blob a second;
  0 checks nothing). The last
  blob checked and the pass's times are saved in `checks.json` after each check, so a restart
  goes on from there. `node.status` has `checks` (`pass_started_at`, `last_pass_finished_at`);
  `distlib status` says how long ago each was. Outstanding damage is 6b-2b's `repairs.damaged`.
  `a_kept_copy_damaged_by_hand_is_found_and_repaired_with_no_download`,
  `a_copy_deleted_while_its_node_was_stopped_is_repaired_once_it_starts` (P6-1's restart case).

### 6c — gate 2: dependency advisories (2 PRs)

- **6c-1 — update what ships.** rustls (≥ 0.23.46) and hickory-proto (≥ 0.26.2) and every other
  advisory reachable in the node's normal graph; check transport and storage still interoperate.
  Each exception documented with its feature or platform reachability and an expiry.
  *Done:* `cargo update` within the pins, tokio pinned at 1.53.3, rusqlite 0.43 (libsqlite3-sys
  0.40, SQLite's CVE) and tantivy 0.27 (lru 0.18; its index is rebuilt at every start, P2-19):
  39 vulnerabilities to none, rustls 0.23.46, hickory 0.26.4. The 13 warnings left are
  `.cargo/audit.toml`'s exceptions, each with its reachability and a 2027-03-01 expiry: heapless
  0.7 unsound (postcard's default feature; none of the affected types used), and atomic-polyfill,
  chrono, paste and proc-macro-error unmaintained (a platform not built, no known vulnerability,
  build-time proc macros). `cargo audit --deny warnings` passes; the lanes run transport and
  storage end to end.
- **6c-2 — the advisory gate.** `cargo audit` (or `cargo deny`) on every PR and on a schedule, with
  the exceptions file; `npm audit --omit=dev` for what ships in the browser bundle, and the rest of
  the UI toolchain triaged for CI exposure. The release attaches its dependency inventory and audit
  result.
  *Done (P6-4):* `.github/workflows/audit.yml` on every PR, on master and weekly: `cargo audit
  --deny warnings` with `.cargo/audit.toml`, and `npm audit --omit=dev`, svelte moved to the UI's
  `dependencies` as the one package the bundle is built from. The rest of the UI tree is audited
  weekly. Its advisories were triaged and all fixed: vite 8.3.8, vitest 5.1.0, undici 7.30.2,
  source-map-js 1.2.4, none published after 2026-11-19. The release's `audit` job writes the
  inventory (the binary's crates for every target, the bundle's packages) and both audits, and
  `publish` waits for it and attaches them.

### 6d — gate 3: safe file creation at export (1 PR)

- **6d-1 — exclusive staging, no-overwrite install.** Each export stages to its own uniquely named
  file in the destination directory and installs it with an atomic no-overwrite rename (`tempfile`'s
  `persist_noclobber`), hashing what it installs. **Acceptance:** concurrent downloads to one
  destination, an existing unrelated file, an interrupted export and a file created after preflight
  all leave unrelated data intact, on Linux, macOS and Windows.

  *Done (P6-5):* `Blobs::export` stages in a hidden directory of its own beside the target,
  `.distlib-export-<random>.partial`, so iroh-blobs can still reflink the copy, hashes it, and installs it
  with `TempPath::persist_noclobber`, from the canonical directory so that on Windows its move
  reaches past MAX_PATH as std's calls do. A file at the target fails the export with
  `NetError::TargetTaken` and keeps its bytes; staging is removed however the export ends, except
  by a crash, whose residue is left alone. Pinned in `distlib-net/tests/blobs.rs`, run on all three
  platforms in CI: eight exports racing to one target install one whole copy, a file appearing at
  the target is not replaced, a crash's staging is left as it was, and failed exports leave
  nothing.

### 6e — gate 4: bounded disk, memory and work (7 PRs)

- **6e-0 — a full disk, by hand.** A disk filled below the storage limit during a fetch, an add and a
  log write; what the node does is recorded here, and what needs code joins 6e-1.

  *Done:* three core nodes on `455f996`, bob's data directory on a 256 MB ext4 loop device, his
  `limit_bytes` 10 GB. The volume was grown with `resize2fs` while bob ran, to free space without
  touching his files.

  | Case | What the node did |
  |---|---|
  | **Fetch** | Custody made bob custodian of a 300 MB item over his 50 MB pledge (load factor 2.1) in the seconds before pledge changes settled, and released it at the recompute; **the fetch went on after the release** and filled the volume. `ENOSPC` on iroh-blobs' metadata commit **stopped its actor for good**: tags, the catalogue, probes and GC all failed from then on (GC said so at `error`, asking for a restart). |
  | **Add** | `distlib add` of 300 MB with 211 MB free failed at once ("the content store failed while it was importing"); the store survived, but **the import's temp copy stayed in `blobs/temp`**, 211 MB, across restarts: iroh-blobs removes it neither on failure nor at start. |
  | **Log writes** | With 0 bytes free, Raft kept working — alice's entries, bob's own pledge proposals, bob as leader — redb writing into pages its file already had. A failure past that slack was not reached. Four 3 KB reviews went in; the fifth failed, and **iroh-docs' database refused everything after** ("Previous I/O error occurred. Please close and re-open the database"), its sync actor stopped, and iroh-blobs' actor stopped again. The read model and the search index failed to write (`warn`, `error`). |
  | **Space freed** | Nothing came back while running. The group probed bob's announced holdings, every probe failed, and he was **marked red by two members**. `node.status` failed on the dead store, so **`distlib status` said "node not running"** of a running node. |
  | **Restart** | Everything came back; nothing was corrupted. The half-fetched blob was resumed by the next download, byte-identical; reviews 1–4 were kept and 5–6 had been refused whole; the red mark cleared. Shutdown logged `error shutting down store: Oneshot recv error`. |

  Joining 6e-1: a **free-space headroom** check before every fetch, add and export, custody and
  emergency copies included, since `limit_bytes` alone let the volume fill; a custody fetch
  **stops when its item is released**; `blobs/temp` **emptied at start**, before the store loads;
  and a store that fails for good **stops the node** with an `error` naming the cause (Ivan) — a
  node that is down is seen as down, where one that runs on announces holdings it cannot serve.
  `distlib status` then needs no change.
- **6e-1 — disk reserved for what is in flight (C51).** Admission accounts for in-flight bytes,
  staging and filesystem headroom; reservations are released on completion, failure, cancellation
  and retry. Abandoned upload staging expires while the node runs. A stopped GC stops local-write
  protection from piling up temporary tags. From 6e-0: a released custody item stops its fetch,
  `blobs/temp` is emptied at start, and a store that fails for good stops the node. In three
  PRs (P6-7): 6e-1a reservations and free space, 6e-1b the custody fetch, `blobs/temp` and the
  failed store, 6e-1c upload staging and the temporary tags.

  *6e-1a done:* each admission holds a `Reservation` until its fetch, download or import ends;
  later admissions count its blobs against the limit and its unwritten bytes against the volume.
  `[storage] min_free_percent` (default 5) refuses what would leave less free, evicting nothing,
  and an export checks its destination the same way, for the size the store holds. A fetch stops
  once past the size the catalogue gives its file. Custody short
  of the limit while others were in flight is woken when the first ends. Pinned in
  `distlib/tests/storage.rs`: two fetches admitted together count each other until one ends,
  which wakes custody, the same blob once; the volume's free space counts fetches and imports
  under way, a file already here never refused; an add and a download's export refused at 100
  percent, the export also when the catalogue declares the file empty.

  *6e-1b done:* a custody item let go of while it is fetched has its fetch aborted; the partial
  copy follows the release into the cache like any other. `blobs/temp` is emptied before the
  blob store loads, after the membership database's lock keeps out another node. A watch asks
  both stores to answer every ten seconds, a tag read and a listing of the documents; three
  failures in a row log an `error` naming the store and its cause, and `distlib run` shuts down
  and exits with it. Raft's database is not watched: 6e-0 did not get it past its slack. Pinned
  in `distlib/tests/pins.rs` (a fetch at the group's minimum stops when the item is let go of,
  and the book is not here whole), `distlib/tests/storage.rs` (a restart empties `temp`; the
  runtime reports its iroh-docs engine shut down under it), the stores' own tests (each fails
  its check once shut down) and the watch's unit test (three in a row, an answer starting the
  count again).

  *The documents' check bounded (2026-12-06):* it answers within 10 s or fails. A request that
  reaches iroh-docs' store as it stops was never answered nor dropped: the store replies to its
  shutdown before it lets go of its queue, and an `async_channel` keeps what is queued while any
  sender is alive. The watch would have waited on it for ever; `converge`'s shut-down check hung
  in CI on two PRs, and in 82 of 480 runs on a loaded machine, none after.

  *6e-1c done:* an upload `library.add` has not taken within six hours is removed, checked every
  ten minutes; one taken can no longer expire. An upload holds a reservation for its declared
  length while it is written, refused with `507` when the volume would be short. Once no
  collection pass has begun, nor had the documents' answer, for two intervals, the catalogue's writes hold
  no temporary tags and let go of those held; a pass that begins after all holds again. Pinned in
  `uploads.rs`' unit tests (expired against kept, a taken upload not removed under its taker),
  `protection.rs`' (nothing held after two intervals, held again after a pass, held through a slow
  documents' answer) and
  `distlib/tests/storage.rs` (an upload refused at 100 percent).
- **6e-2 — budgets before spawning.** Emergency copies take their fetch permit before a task is
  spawned; interactive downloads bound their export hashes; holdings bases fetched at once share an
  aggregate byte budget.

  *6e-2 done (P6-8):* an emergency copy is spawned holding a fetch slot, and a look short of one
  looks again once one is free; two exports at once on a node; base lists share one largest
  list's bytes in memory. Pinned in `distlib/tests/pins.rs` (three copies at `max_fetches` 1, one
  after another, each started as a slot frees), `distlib-net/tests/blobs.rs` (eight exports
  together, never more than two staging) and the heartbeat's unit test (a list waits for its
  bytes of the budget).
- **6e-3 — gossip is rate limited.** Messages from one member on the availability topic beyond a
  rate are dropped and counted. **Acceptance:** a member beating far faster than the interval has
  the excess dropped, and its ordinary beats still arrive.

  *6e-3 done (P6-9):* each member's verified beats are heard ten at once and then one a second;
  the rest are dropped, counted in `node.status`'s `beats_dropped`, with one `warn` as a member
  starts losing them. Pinned in the heartbeat's unit test (a hundred beats at once: what those past
  the limit say is not heard, and the next beat a second on is; replayed old beats spend nothing)
  and `beat_rate.rs`' (the count,
  one a second heard under a flood, each member its own limit).
- **6e-4 — the bounds measured.** Simultaneous large videos, an almost-full volume, stuck GC, many
  inventories arriving at once and a backlog of last copies; peak RSS, the disk's high-water mark,
  foreground latency, and whether consensus and status stayed responsive, recorded here.

  *6e-4 measured (2026-12-06):* `distlib/tests/bounds.rs`, ignored scenarios run by hand in
  release, each in its own process: whole nodes in one process on one WSL2 disk, RSS for all of
  them together. `node.status` is asked on the receiving node every 200 ms, and a consensus write
  (`group.pledge_set`) made every second; "leader missing" counts the statuses naming none.

  | Scenario | RSS MB, start → peak | Disk high-water MB | `node.status` ms p50 / p95 / max | Consensus write ms p50 / p95 / max | Leader missing | Outcome |
  |---|---|---|---|---|---|---|
  | 4 × 256 MB videos added | 51 → 100 | 1284 | 0 / 1 / 1 | 18 / 18 / 18 | 0 | all added |
  | 4 × 256 MB downloaded at once | 102 → 153 | 2052 | 1 / 1 / 4656 | 6088 / 6088 / 6088 | 1 | 4 of 4 finished |
  | 4 × 256 MB, a gigabyte above a 25% floor | 100 → 136 | 754 | 1 / 1 / 1 | 181 / 181 / 181 | 0 | 0 finished, 3 failed, 1 refused |
  | 8 × 100 MB, 300 MB limit, GC stuck; 2000 writes | 111 → 135 | 1603 | 0 / 4 / 1158 | 46 / 648 / 1197 | 0 | 8 of 8 finished |
  | 4 base lists of 2000 items at once | 1529 → 1535 | 5 | 0 / 1 / 1 | 27 / 33 / 33 | 0 | all known 2.9 s after a restart |
  | 200 books, custodian full, `max_fetches` 1 | 196 → 198 | 117 | 7 / 17 / 26 | 12 / 18 / 18 | 0 | all kept in 7.2 s |

  What the numbers say:
  - **Memory stays flat** in every scenario but the adds and downloads, which grow by about 50 MB
    for a gigabyte moved.
  - **Status and consensus stall under a burst of large writes on one disk.** While four 256 MB
    downloads ran, one status took 4.7 s, a consensus write 6.1 s, and one status named no leader.
    Every node shared this one disk and one process, so 6f-1's separate processes measure it again.
  - **Near the floor, the volume keeps its free space, but nothing finishes.** The three downloads
    admitted fetched their blobs into the gigabyte left, and then each export was refused for the
    bytes it needed on the same volume, which P6-7 checks and does not reserve. Peak use stayed
    246 MB under the floor (C66).
  - **With GC stuck, the store grows past its limit.** Eight 100 MB downloads stayed on disk
    against a 300 MB limit, since evicted blobs are deleted only by GC (C42, as expected). Two
    thousand catalogue writes changed RSS by nothing measurable.
  - **Base lists are small in practice.** Four lists of 2000 items are 64 KB each and arrived in
    under 3 s, far from the ~320 MB budget. Five nodes holding 8000 items took about 1.5 GB of RSS
    in one process. iroh-blobs panicked while that scenario's nodes shut down ("poisoned storage
    should not be used"), after the measurement.
  - **A backlog of last copies drains at the fetch rate**: 200 books at one fetch at a time in
    7 s, with RSS flat.

### 6f — gate 5: the supported scale, measured (3 PRs)

- **6f-1 — a measurement harness.** Release builds, a scripted group at a chosen size (D2): idle,
  join, restart, expulsion, partition heal, bulk import and concurrent downloads; CPU, disk IOPS,
  RSS, bytes transferred, p95 API latency, catch-up time and time back to `replicas` copies.

  *6f-1a measured (2026-12-06):* `bench/harness.py` (P6-11), release image, every node its own
  container on one 12-core WSL2 machine, 500 small books seeded before the phases. Members is the
  group during the phase: the last node waits outside for the join. CPU, IOPS and network are per
  second of each node's interval between its two readings, summed over the nodes and for the
  busiest one; memory is the busiest node's peak.

  | Members | Phase | Seconds | Catch-up s | CPU % all / busiest | IOPS busiest | Network kB/s all / busiest | Memory MiB busiest | `node.status` ms p50 / p95 |
  |---|---|---|---|---|---|---|---|---|
  | 9 | idle | 61 | – | 92 / 12 | 48 | 4434 / 603 | 188 | 1 / 42 |
  | 9 → 10 | join | 4 | 3.5 | 312 / 56 | 110 | 10584 / 1875 | 204 | 1 / 35 |
  | 10 | restart | 4 | 1.6 | 142 / 22 | 78 | 5672 / 796 | 214 | 2 / 36 |
  | 10 → 9 | expel | 2 | 0.1 | 290 / 35 | 104 | 5795 / 795 | 211 | 4 / 80 |
  | 24 | idle | 62 | – | 348 / 18 | 61 | 15726 / 764 | 311 | 1 / 4 |
  | 24 → 25 | join | 9 | 8.5 | 644 / 47 | 95 | 29333 / 1807 | 352 | 2 / 48 |
  | 25 | restart | 4 | 1.8 | 452 / 21 | 74 | 19047 / 945 | 373 | 1 / 23 |
  | 25 → 24 | expel | 2 | 0.9 | 654 / 32 | 96 | 25162 / 1253 | 376 | 20 / 125 |

  What the numbers say:
  - **Idle is not idle (C67).** Nine members spend 0.9 cores and 4 MB/s on nothing, 24 spend 3.5
    cores and 16 MB/s, and it does not settle: over a 5-minute idle at 9 members it held, and the
    busiest node's memory grew from 146 to 389 MiB. Each node runs about ten catalogue sync rounds
    a second. Four members, whose peers all fit in one gossip active view, idle at 56 kB/s.
  - **Joining and catching up are quick**: a newcomer has every member and 500 items in 3.5 s at
    10 and 8.5 s at 25, a restarted member has the book written while it was down 2 s after it is
    started, and every node counts an expulsion within a second.
  - **Status stays responsive**, with no API error in any phase; its p95 rises to 125 ms while 24
    nodes take an expulsion on one machine.

  *C67 fixed (2026-12-06):* a sync again only after a write of this node's (Ivan; P6-12). The
  same harness, after:

  | Members | Phase | Catch-up s | CPU % all / busiest | Network kB/s all / busiest | Memory MiB busiest |
  |---|---|---|---|---|---|
  | 9 | idle | – | 25 / 5 | 152 / 40 | 141 |
  | 9 → 10 | join | 3.4 | 231 / 51 | 6238 / 1567 | 146 |
  | 10 | restart | 1.5 | 65 / 20 | 1556 / 509 | 132 |
  | 10 → 9 | expel | 30.5 | 50 / 11 | 378 / 49 | 133 |
  | 24 | idle | – | 83 / 7 | 858 / 63 | 223 |
  | 24 → 25 | join | 7.1 | 354 / 45 | 15751 / 1750 | 231 |
  | 25 | restart | 5.6 | 125 / 11 | 2705 / 307 | 238 |
  | 25 → 24 | expel | 1.5 | 399 / 20 | 12612 / 594 | 238 |

  Idle network fell 29 times at 9 members and 18 times at 24, idle CPU 3.7 and 4.2 times, and over a 5-minute idle at 9 the busiest node peaked at 101 MiB, where it had grown to 389. The
  30.5 s expulsion is one follower that missed the gossip hint and read the log at its 30 s poll,
  as designed; two runs more expelled in 0.1 s. What idle still costs, about 3% of a core per
  node, is the audit that follows (Ivan).

  *Idle audited (2026-12-06):* 25 members on the same harness, each node's CPU, network and
  memory over a minute, debug logs of a voter and a follower, and its packets. Voters and
  followers cost the same, about 3.5% of a core, 35 kB/s and 135 MiB, and a node restarted
  minutes before cost half of that: what grew was connections. A node up 25 minutes held some
  500, each kept by iroh's keep-alive, 165 packets a second of 80 bytes. iroh-gossip 0.101
  never closed a connection to a peer it dropped, and HyParView drops and redials peers every
  few seconds (Ivan: patched, P6-13). Raft's heartbeats, the beats and every timer were small
  beside it. After the patch, 24 members idle at 50% of a core and 307 kB/s in all, about 2%
  and 10 kB/s a node, with 32 connections on the node measured, and memory flat at about
  90 MiB.

  *6f-1b measured (2026-12-06):* the rest of the phases (P6-14). The group is founded with a
  10-second settle, so every item has its three copies before idle; time back to `replicas` is
  counted from the expulsion. The bulk import is 200 books on one member, the downloads five
  members fetching one 64 MB item none of them held, the split a third of the members, no
  founder among them, cut off for a minute with a book added on each side.

  | Members | Phase | Seconds | Catch-up s | CPU % all / busiest | IOPS busiest | Network kB/s all / busiest | Memory MiB busiest | `node.status` ms p50 / p95 |
  |---|---|---|---|---|---|---|---|---|
  | 9 | idle | 61 | – | 23 / 4 | 0 | 69 / 9 | 99 | 8 / 30 |
  | 9 → 10 | join | 4 | 3.5 | 226 / 50 | 72 | 6990 / 1611 | 104 | 10 / 38 |
  | 10 | restart | 4 | 1.5 | 52 / 17 | 16 | 1261 / 241 | 103 | 8 / 32 |
  | 10 → 9 | expel | 2 | 0.2 | 230 / 28 | 54 | 1944 / 232 | 106 | 9 / 68 |
  | 9 | replicas | 16 | 20.6 | 27 / 5 | 4 | 534 / 121 | 107 | 8 / 25 |
  | 9 | bulk 200 | 8 | 6.6 | 210 / 30 | 494 | 2951 / 777 | 111 | 21 / 49 |
  | 9 | downloads × 5 | 2 | 0.5 | 99 / 16 | 4 | 212386 / 43270 | 187 | 17 / 61 |
  | 6 + 3 | split | 61 | – | 33 / 5 | 2 | 113 / 19 | 188 | 14 / 42 |
  | 6 + 3 → 9 | heal | 491 | 490.3 | 35 / 6 | 0 | 241 / 77 | 188 | 14 / 42 |
  | 24 | idle | 61 | – | 60 / 4 | 0 | 305 / 17 | 120 | 3 / 14 |
  | 24 → 25 | join | 9 | 7.3 | 313 / 48 | 47 | 16328 / 1842 | 124 | 4 / 48 |
  | 25 | restart | 4 | 1.7 | 113 / 11 | 12 | 3533 / 377 | 128 | 4 / 22 |
  | 25 → 24 | expel | 2 | 1.2 | 328 / 17 | 45 | 11087 / 532 | 128 | 16 / 124 |
  | 24 | replicas | 12 | 21.0 | 64 / 5 | 1 | 600 / 89 | 130 | 4 / 12 |
  | 24 | bulk 200 | 13 | 11.5 | 354 / 22 | 270 | 6002 / 565 | 136 | 5 / 27 |
  | 24 | downloads × 5 | 2 | 0.5 | 104 / 9 | 5 | 121738 / 25626 | 210 | 6 / 29 |
  | 16 + 8 | split | 62 | – | 74 / 5 | 2 | 351 / 18 | 211 | 5 / 20 |
  | 16 + 8 → 24 | heal | 45 | 43.2 | 83 / 5 | 2 | 543 / 34 | 211 | 5 / 22 |

  What the numbers say:
  - **A healed partition can wait for the ten-minute backstop.** At 9 members the two sides
    had each other's book only after 490 s; at 24, after 43 s. Nothing signals a heal: each
    side's gossip neighbours are its own members, so no new neighbour starts a round, and the
    catalogue's full offer of its peers runs every ten minutes (4b-6, Ivan's call, written for
    exactly this split). Ivan: it stands for v1 (C68).
  - **Copies come back about 10 s after the settle**: 21 s from the expulsion at both sizes.
  - **A bulk import reaches every node at about 30 books a second** at 9 and 17 at 24, and five
    concurrent downloads of 64 MB finish in half a second on one machine.
  - **Idle with copies placed** costs 23% of a core and 69 kB/s at 9, 60% and 305 kB/s at 24:
    2.5% and 13 kB/s a node, as after #263. No API error in any phase.
- **6f-2 — status without a full count.** Incremental storage counters, so `node.status` no longer
  walks every kept blob (23 ms at 512 items in #242, linear in items).

  *Done (2026-12-09):* a cached count rather than counters (Ivan; P6-15). `Blobs::usage` keeps
  the last count and the number of changes it was started at; a keep, a release or the end of
  a fetch is a change, and nothing is reused while a fetch runs. Status walks the store once
  per change rather than once per asking. Room-making and the checks still walk, as they need
  the count at that moment. On the harness, 5 members and 2,000 books, idle with status asked of
  every node each second: `node.status` p50 / p95 93 / 188 ms before, 2 / 8 ms after, and the
  group's idle CPU 57% before, 40% after.
- **6f-3 — idle work bounded.** A missing-entry repair queue beside a slower bounded sweep (C3), and
  the peer offers (C1) measured; changed only where 6f-1's numbers say. The supported size is
  written into the README and the founding guide.

  *Done (2026-12-10):* the content sweep read the whole document every five seconds, and at
  2,000 books on 5 members that was nine tenths of the idle CPU: 52% of a core for the group,
  4% with the read every 300 s. The read is every 300 s now, and at once when the membership
  changes; between reads the pump queues each entry that arrives without its content, and the
  round every five seconds looks at the queue and the hashes waiting to be asked again (P6-16).
  The queue holds 10,000 hashes and drops what does not fit, which the next read finds (Ivan).
  It is not idle polish: past gossip's five neighbours an entry arrives relayed, without a
  provider, and only the sweep fetches its content. 24 members, harness defaults:

  | 24 members | 5-second read (6f-1b) | 300 s, no queue | 300 s and the queue |
  |---|---|---|---|
  | idle CPU % all | 60 | 10 | 12 |
  | idle network kB/s all | 305 | 336 | 335 |
  | bulk 200 on every node, s | 11.5 | 574 | 15.1, 13.4 |
  | 20 books from each of five members, s | – | – | 2–6 |

  Every node's log shows the queue at work: 56 to 108 contents fetched by the round.

  *The peer offers (C1), measured:* the same group idle for 662 s, past one ten-minute full
  offer, averaged 509 kB/s against 335 over a minute: one full offer moves about 115 MB across
  24 members, some 200 kB a round, and 14% CPU against 12. Left as it is.

  *Not explained (C69):* two runs of four on the 300 s build, one with the queue, took 574 s
  for the bulk import to reach every node, and the heal after it 504 s; the other two took
  15 s and 13 s. Both slow numbers match the ten-minute backstop, as in C68, which points at
  entries not reaching some node rather than content; not yet confirmed. Twenty-book imports from five members on a kept group
  never reproduced it.

  *Explained (C69), with debug logs:* caught again in one of two 24-member runs on the release
  build, 574 s. At the expulsion before the import, every node offered all its peers at once;
  in that churn node19 took the newcomer as a gossip neighbour and dropped it in the same
  millisecond, while the newcomer kept node19 as its only neighbour. One-sided, so the newcomer
  heard no broadcast and logged nothing for 9 min 50 s, until two peers' backstop offers joined
  it again and it caught up at once. Ivan: ten minutes stands for v1, as for C68 (P6-24).

### 6g — gate 6: recovery, upgrades and release controls (6 PRs)

- **6g-1 — the alone time survives a restart (C60).** Stored locally and read back at start.
  **Acceptance:** a node restarted part way through the emergency delay copies at the original time.
  *Done (P6-17):* the emergency task records each item's time alone in the read model's
  `alone_since` table at every look that changes it, and reads it back at start;
  `a_node_restarted_part_way_through_the_delay_copies_at_the_original_time` restarts the copier
  halfway through a 30 s delay.
- **6g-2 — two files may share their bytes (C63).** An item's file list may name one blob more than
  once, each under its own name; a catalogue encoding change, so a golden test changes with it.
  **Acceptance:** two identical audiobook tracks download as two files.
  *Done (P6-18):* an item's files are keyed by filename, each naming its `blob`; every file's blob
  counts in the fingerprint, so a shared blob counts twice (Ivan). Sizes, room and quota count a
  shared blob once. `library.download`'s `file` and `distlib download --file` take the name.
  `two_tracks_with_the_same_bytes_download_as_two_files`.
- **6g-3 — reindex reports what failed.** `admin.reindex` answers with the items that did not
  project; status shows a stale projection.
  *Done (P6-19):* the projection keeps the items whose read, index, write or index commit failed;
  a replay replaces them with its own and answers `admin.reindex` with them. `node.status` has
  `read_model: {stopped, items_not_projected}`, and `distlib status` warns on either;
  `distlib admin reindex` names the items and exits non-zero.
  `a_reindex_names_an_item_that_did_not_project_and_status_counts_it`.
- **6g-4 — a promotion cancelled before Raft adds the node (C46).** The reproducing test first, then
  the fix if small (see [Decided](#decided-in-discussion)).
  *Done (P6-20):* the reproducing test passes on the current code. A node demoted after taking its
  seat and before any replication reached it stands down once back, because the leader keeps it as a
  learner until it says it has retired. Only a leader that never added it stays stuck, which needs its
  reconcile pass to fail or lag between the promotion and the demotion; that fix is larger than the
  bound above, so C46 stays open past v1 (Ivan).
  `a_node_demoted_before_raft_reached_its_new_seat_stands_down_once_back`.
- **6g-5 — release controls.** The tag workflow publishes only for a SHA with green full CI and an
  advisory disposition; the image is pushed before the GitHub Release is created, or a failed push
  is reconciled by a documented re-run. First `v*` tag (C23).
  *Done (P6-21):* the release run calls `ci.yml` on the tagged commit, and `publish` needs it
  with the binaries, the image and the audit; the audit also fails on an exception in
  `.cargo/audit.toml` past its expiry, as the weekly audit does. The image is pushed before the
  GitHub Release is made, and [`docs/releasing.md`](../releasing.md) says how to cut a release
  and how to finish one whose publishing failed. A suffixed version is a prerelease and leaves
  `latest` alone. The first tag is `v0.1.0-rc.1` (Ivan): 6h's drills run on it, `v0.1.0` after. Its first run published nothing:
  the tag's CI failed on Windows, a test deleting a stopped node's read model while SQLite still
  held it open; the tests now retry the delete until the files are closed (#274). The tag, moved to
  the fix, published on its second run: the image push was refused once, `denied`, and went
  through on the re-run with nothing changed. **C23 is done**: the release, a prerelease, is at
  GitHub with its three archives, and `ghcr.io/izderadicka/distlib:0.1.0-rc.1` pulls without
  logging in, the package taking the repository's visibility.
- **6g-6 — the documents.** Founding guide; relay and DNS guide; deployment policy (D1's one member
  per host, Windows key and token ACLs, TLS in front of remote admin, the service account's file
  access, protocol-lagging nodes); and the restore and upgrade runbook — stopped-directory backup,
  `docs/` and blobs together (C65), locating orphaned media and rebuilding names, old-format start,
  rollback from backup (D3).
  *Two PRs (P6-22).* **6g-6a**, *done:* [`docs/founding.md`](../founding.md), what to decide
  before founding (the core, the group's settings, fixed for good, the relay mode, one member per
  machine and disk) and founding across machines; [`docs/relays.md`](../relays.md), the three
  relay modes, what each lets n0 see, and running `iroh-relay` for the group. **6g-6b**, *done:*
  [`docs/deployment.md`](../deployment.md), one member per host and disk (D1), the key and token
  (Windows not enforced: `icacls`), the API behind TLS, the service account (it can import any file
  it reads), a systemd unit, and a node behind the group's protocol;
  [`docs/runbook.md`](../runbook.md), backup with `docs/` and `blobs/` together (C65), restore of a
  follower, catalogue loss with and without peers, finding media by hash, replacing a core node
  rather than restoring it (C70), upgrade and rollback from backup (D3), quorum lost for good (D4).

### 6g-7 — #280's findings on the release candidate (4 PRs)

Ivan's review of `v0.1.0-rc.1` (#280), before 6h-2's drills (P6-26):
- **6g-7a** — the runbook rolls back only a member that does not vote; a core node is replaced.
  With 6h-1's PR.
- **6g-7b** — an upload declares its length, so the free-space floor reserves all of it.

  *Done:* `POST /upload` without `Content-Length` is refused with `411`, and the declared length
  is reserved before the body is read; a body longer than it declared is refused with `400`.
  The UI's uploads, a `File` sent by `XMLHttpRequest`, always declare it.
- **6g-7c** — exports reserve their destination's space across concurrent ones, and a repair
  its peak.

  *Done:* an export holds its file's size at the destination until the file is written, checked
  against every write in flight (a destination on another volume is held to more than it need
  be, never less). A repair holds its peak on the blob store's volume, the fetched copy and
  what the store's file is short of its size (all of it when the file is gone); with no room it
  fails and is retried later.
- **6g-7d** — a copy found damaged stays withheld across a restart: the damage is kept in
  `checks.json`, written with the scan's progress, and loaded before the first heartbeat.

  *Done:* kept in `damaged.json` beside it instead (P6-28): added when a copy is found damaged,
  by a check or a download, and dropped when it is put right, each written whole at
  once. On start it is withheld from the catalogue before the first heartbeat, and the repairs
  begin with it.

### 6g-9 — findings on the release candidates (6 PRs)

Astra's review of `v0.1.0-rc.2` (#310, P6-48); its finding 4 is C72:
- **6g-9a** — a write is on disk before it is answered (findings 2 and 7).

  *Done:* every catalogue write, `library.add`'s tags among them, waits for the blob store's and
  the document store's commits, which each otherwise make up to 500 ms later. Through the
  binary, each killed right after its answer: an add is there on restart, its book's bytes
  exported whole; a wish is there; a member's add of a book already in the catalogue still keeps
  it as its own. Seeding 3,000 books through the API ran at 126 a second, as before.
- **6g-9b** — a copy whose file is gone is not counted (findings 1 and 6).

  *Done:* when the checks start, every kept copy's file is looked at, its size and not its
  bytes, and one gone or cut short is withheld and repaired as a damaged one is; with checks
  off (`check_percent_per_week = 0`) nothing is looked at. An export that fails with its store
  file gone or cut short is a damaged copy too, and the download hands it to repairs; any
  other export failure leaves the copy counted. A start goes on from a clean stop only if
  every item it held still has a file kept for it, one listing of the tags; otherwise it
  replays. Tests: a copy deleted while its node was stopped, at the default pace with the
  other book checked first, repaired at the start; a node started without its `blobs/`
  directory and nobody to fetch from holds nothing; a store file cut short is not whole; an
  export whose store file is gone fails as a damaged copy.
- **6g-9c** — adds admitted one at a time against the storage limit and the pledge, with a
  running count instead of a scan of every tag (findings 3 and 5).

  *Done:* an add's checks take one lock: the pledge counts this node's adds written and not in
  the read model yet, and the storage limit is checked by the storage's own admission, under the
  lock every fetch is admitted by, counting what is on its way for a mandatory reason (custody,
  emergency, an add); the add holds its reservation until its files are kept. What is kept is
  read from the running count once it is done, and the cache is ordered for eviction only when
  something has to go. Tests: four adds of 400 bytes at once under a limit of 1,000 keep two;
  an add of 600 with 600 of custody on its way is refused; two adds of 60 at once against a
  pledge of 100 refuse one. Seeding 3,000 books through the API (`bench/scale.py`), master
  against this: 9.9 against 102.4 a second with a storage limit, 97.1 against 90.1 without.
- **6g-9d** — finding 1 followed up on #310: a store put back from an older copy that keeps one
  of an item's two files let the start go on from a clean stop holding the whole item, since
  6g-9b asked only whether each held item had some file kept.

  *Done:* the start reads the held items' files from the read model, each blob of an item
  once, and goes on only if each is kept for its item by a tag that points at it; a held item
  with no file listed, or a file missing, replays. Tests: an audiobook of two tracks, kept as a
  download, its second track's tags gone while the node was stopped, is not held after the
  start, and is once downloaded again; a file kept for another item, or by a tag pointing
  elsewhere, does not count.
- **6g-9e** — a catalogue sync round that worked is not reported failed. Found by Ivan running
  rc nodes on a home LAN: the Node page's "Last sync" said "failed" on one side of most rounds.

  *Done:* a fourth iroh-docs patch (P6-49). Since noq 1.5 (6c-1) the side that sent a round's
  last message reported it failed: the dialer when there was nothing to exchange. Nothing was
  lost, but that side did not tell its neighbours what the round had brought it. Test: both
  sides of a round between two nodes report success, with nothing to exchange and with an entry
  only the accepting side holds.
- **6g-9f** — custody does not wait to settle while a group is short of custodians. Found by Ivan
  on three home nodes: a book added to a new group kept one copy for about an hour.

  *Done:* while the adopted group has fewer weighted members than `replicas`, a membership change
  is followed at once, up to and including the one that brings enough (P6-50). Each node had
  adopted the first group it saw, usually from before its own pledge, and waited an hour for the
  rest. Measured together with 6g-9e on 10 containers (`bench/harness.py`), one run each: idle
  and bulk import cost the same as rc.3; a healed partition merged in 32 s against 146 s, which
  is 6g-9e's reports to neighbours. Test: at the default hour's settling, the first three
  pledges count at once and the fourth waits.

### 6g-8 — a 100k-item catalogue (10 PRs)

v1 supports hundreds of members and 100k+ items (Ivan, P6-29). Measured on master after 6g-7, 5
members and 100k items: a newcomer was stopped by the store watchdog, 3 of 3 times; one member's
read model stopped at 939 items until it was restarted; adds slowed from 120/s to 11/s; each node
used 1.3–3.2 GB, which did not fall when idle; and idle work took 16–27 % of a core. The rest of
#282 goes in here too:
- **6g-8a** — glibc's heaps limited to two (#282 item 8).

  *Done:* `MALLOC_ARENA_MAX=2` in the Docker image and in `docs/deployment.md`'s systemd unit.
  On a 3-member group restarted on 100k items, 15–34 % less memory at the same time after start
  (at 10 minutes 1.0–1.6 GB, against 1.4–2.0 GB). `bench/scale.py` is the measurement's harness.
- **6g-8b** — no pass over the whole catalogue where a request or a start waits on it, in two
  PRs (Ivan):
  - **6g-8b1** — `node.status` keeps the storage use as a running total rather than listing every
    blob tag whenever one changed (3.5 s at 100k).

    *Done:* `Blobs` counts what is kept once, in the background at start, and then keeps the
    count up to date on each keep, release and fetch's end, in memory; a blob being fetched is
    read again at each count, as before. Until the first count is done, `node.status` gives the
    four byte figures as `null` and the Node page says "counting…". On the 3-member group
    restarted on 100k items, `node.status` answered in 3 ms (10 ms at most, against 3.5 s and
    more), so the API was ready at 147 s, against 1,279 s. The first count took 10–45 s, in the
    background. Memory was no higher at the same times after start: 1.0–1.6 GB at 12 minutes,
    as before.
  - **6g-8b2** — a start does not replay every item into the read model (3 minutes at 100k).
    After a clean stop it loads what the replay would have rebuilt (the items held, those waiting
    for content, those not projected) and skips it; after a crash, or with the members changed,
    it replays as now (Ivan).

    *Done:* a stop asks the projection to stop rather than aborting it. It carries what it has
    not projected, then takes every change until the catalogue's feed ends, which is once the
    router has closed the documents: the feed's pump now runs in its own task, which the
    catalogue's shutdown leaves running. It then keeps that, the items held and those waiting
    for content in the read model's `clean_stop` table (read-model version 12). A start takes the
    record, durably, and goes on from it if the build, the members and the search index are
    unchanged; otherwise, and after a crash or a stop that took over 10 s, it replays (P6-31).
    On the 3-member group with 100k items, restarted after a clean stop: the read model went on
    0.2–0.3 s after the process started, holdings restored (99,998, 45,052 and 42,924 items),
    where the first start replayed for about 3–4 minutes; every member listed every item by
    109 s, against 263 s, which is now the founder's API (6g-8f). Shutdown took as long as before,
    1–3.5 s.
- **6g-8c** — redb's page caches capped (item 8). After 6g-8b: capped at 64 MiB first, they made
  `node.status` take over 5 s.

  *Done:* 64 MiB each, in iroh-docs' database and in iroh-blobs', which is vendored for it
  (P6-32). On the 3-member group restarted on 100k items, 305–335 MiB per node at 5 minutes,
  against 812–1,436 MiB on master; `node.status` in 4 ms (15 ms at most) and a deep page of
  `library.list` in 473 ms, against 654.
- **6g-8d** — the store watchdog stops a node on store errors only, and a shutdown has a
  deadline (item 3).

  *Done:* a slow store is waited for, with a `warn` after 10 s; three errors in a row stop the
  node as before, and so does a store with no answer for two minutes, at once. The documents'
  check no longer fails after 10 s. `distlib run` gives the node 30 s to shut down, then logs an
  `error` and exits with 75 for its supervisor to restart it (P6-33).
- **6g-8e** — the read model keeps up: diagnosed and fixed. During an import the adding member's
  read model also fell behind its adds, 12 items/s against 140.

  *Done:* two causes. A read of iroh-docs commits its open write transaction first, an fsync,
  and the projection read one item at a time, four reads each; it now reads 16 items at once,
  so reads that reach the store together commit once. And every add summed every item's files
  for its pledge check, on the connection the projection writes through, so the projection
  slowed as the catalogue grew; what each member added is now a running total, kept by each
  item's write (read-model version 13; P6-34). On 3 members adding 10k items, two runs each,
  alternated: master added at 190–195 items/s while the adder's read model read 18–37, and
  every item was read 66–69 s in; now 144–149 and 116–175, all read 69–72 s in. The reading is
  the same work, done during the import rather than after it.
- **6g-8f** — a member's own items: the API answers without first reading each own item back
  (part of item 4; about 3 minutes for a member that added 100k items). An add's cost at any
  catalogue size moved to 6g-8e (P6-34).

  *Done:* the API lists the own items before it starts, a scan of their tags, so that no add
  in flight is among them; reading each back from the catalogue runs after it has started, and
  `node.status`' `unpublished_own_items` is `null` until that is done (P6-35). On the 3-member
  group restarted on 100k items, the API answered 11 s after the first start (which replays the
  read model) and 1 s after the second, against 128 and 83 s on master.
- **6g-8g** — a newcomer catches up on a 100k catalogue (item 9). Timeboxed; three causes
  found, a PR each (Ivan):
  - **6g-8g1** — every download of a node hung for good. On master, in a 5-member group importing
    100k items, one member stopped at 26,575 items until it was restarted: its catalogue was whole,
    but 73,425 items' values were never fetched.

    *Done:* iroh-util 0.6.0's connection pool, which iroh-blobs' downloader fetches through,
    waits on itself once more than 100 requests for one peer queue at once. The vendored
    iroh-blobs takes iroh-util 0.7.0, whose rewritten pool builds unchanged (P6-36). In the same
    run with it, every member listed every item 31 s after the import ended, and a restarted
    member answered in 0.5 s and listed them in 1 s.
  - **6g-8g2** — the read model re-reads only the items whose content landed. It re-read every
    item waiting for content at each arrival: on a newcomer that is the whole catalogue, and
    iroh-docs' one actor was busy for over 9 minutes with nothing projected.

    *Done:* a read returns the content hashes it lacked, and the projection keeps the items,
    bookmarks and wishes waiting by them, in the clean-stop record too; a batch of changes names
    the hashes that landed, from iroh-docs' `ContentReady` and from the repair sweep's fetches,
    and re-reads only what waits on them (P6-37); an item still waiting at a clean stop is
    projected whole once its content lands after the next start. A newcomer joining the 5-member group on 100k
    items, with the store watchdog's limit lifted: three full syncs of 300,000 entries each ran
    at once and held iroh-docs' actor for 184 s; the read model then projected about 1,000
    items a second, and listed every item 286 s after the newcomer started, where before it
    had projected none after 11 minutes.
  - **6g-8g3** — a catalogue store that is busy writing is not silent. A newcomer's first sync
    alone held iroh-docs' actor for 108 s, and with several peers at once the store watchdog
    stopped the node at 120 s.

    *Done:* the store counts as silent only after two minutes with no answer and no request
    taken by iroh-docs' sync actor (P6-38). That alone did not save a newcomer: the rounds
    after the first were quadratic in iroh-docs, one message holding the actor for over six
    minutes, so `vendor/iroh-docs` looks a peer's values up (P6-39). A newcomer joining the
    5-member group on 100k items, with the real watchdog: all five full syncs done in 210 s,
    the store answered at 204 s, and every item listed 286 s after it started.
- **6g-8h** — idle work: coverage only on change, the content sweep from one blob listing
  (items 5, 6).

  *Done:* lighter than that, as the numbers allowed (P6-40). On 6 nodes holding 100k items,
  a coverage pass every 30 s spent 5–10 s reading each held item from the read model and 1 ms
  counting; it now takes creator and size from custody's view. The content sweep took 21 s
  every 5 minutes; it runs every 30 (Ivan). Restarted on the same data and idle for 15
  minutes: 0.4–0.9 % of a core per node, against 22–33 % on master.
- **6g-8i** — the backstop syncs with 3 random members (item 7), the small fixes (item 10), and a
  proposal the log rejects is answered as rejected, not applied. In three PRs:
  - **6g-8i1** — the backstop syncs with 3 random members.

    *Done:* a repair round, every 10 minutes or on a membership change, offers the catalogue to
    3 members chosen at random (`rand`) and any whose address is new, and iroh-docs adds the 5 it
    remembers; it offered every member. The membership change is sampled too (Ivan, P6-42): a new
    member is offered as its address is learned.
  - **6g-8i2** — the small fixes.

    *Done:* a `DISTLIB_*` variable that names no configuration section is ignored with a
    warning, where it stopped the node (P6-43); a typo inside a section is still refused.
    iroh-docs' per-round `sync failed` warning was already off (`iroh_docs=error` by default). The
    repair task warns when a fetch times out or the catalogue cannot be read; both were `debug`,
    so 6g-8g1's 80 minutes of hung fetches showed nothing at `info`. `bench/scale.py` no longer
    sets `RUST_LOG=info`, which overrode the default filter: one newcomer logged 176k lines of
    download-pool chatter in a minute.
  - **6g-8i3** — a proposal the log rejects is answered as rejected.

    *Done:* it already was; the note that put it here came from reading the API, not from a run.
    A refusal reaches the proposer as an error on every path, and a stale one is sent again once
    caught up and answered `Ok` only once in effect. A test now races a follower's pledges against
    the founder's: every round was refused as stale once, sent again, and in effect when answered.
    The refusal each node logs is a `warn` now, not an `error`: such a race wrote one on every
    node.

- **6g-8j** — heartbeats stretch from 20 members, not 50 (#282 item 7, Ivan).

  *Done:* D4's budget is 20 beats per interval (P6-44): a member of a group of 40 beats every 2
  minutes and is counted offline after 6, and the 20-minute cap is reached at 400 members, not
  1,000. A beat still goes out at once when what a node holds changes. #282's week-long run of
  30–50 members is not done (Ivan: no resources for it); 6h-2's soak is the long-run evidence.

- **6g-8k** — a join replays nothing (#282 item 4, Ivan).

  *Done:* measured first on the 6 nodes holding 100k items: admitting a member made every node
  replay its read model, 115–136 CPU-seconds each at up to 3 cores, and an item added a second
  later was listed 175–186 s after, while `node.status` stayed under 0.2 s. The read model now
  replays only when a member left, or when one joined who has written to the catalogue before (an
  expelled member admitted again), one lookup by author; the same rule decides whether a start
  goes on from a clean stop. Re-filtering by author instead of replaying is not done (P6-45).

Accepted on `bench/scale.py` at 100k items: a newcomer joins, steady memory is under 300 MiB, and
idle work is under 5 % of a core. Replaying the read model on a membership change (item 4) waits
for these numbers.

*Done:* a newcomer joins (6g-8g3) and idle work is 0.4–0.9 % of a core (6g-8h). Memory is relaxed
to what the numbers show (P6-41): restarted on 100k items with `MALLOC_ARENA_MAX=2`, which
`bench/scale.py` now sets as production does, 6 nodes used 283–327 MiB each once settled and
318–387 MiB after 30 minutes idle. A heap profile put about 135 of a 239 MB peak in redb's two page caches.

### 6h — §9's acceptance, drills and soak (2 PRs)

- **6h-1 — the compose cluster.** 10 nodes under scripted churn — random restarts and one partition
  — for an hour, then every catalogue compared by hash and every item's independent copies counted.

  *Done:* `bench/harness.py --churn SECONDS` (bench/README.md). On the `v0.1.0-rc.1` image, 10
  members, 500 books seeded: an hour of 90 restarts one at a time, founders included (24), a book
  added during each, and a third of the group (node4, node7, node9) cut off for 60 s halfway, a
  book on each side. Then all ten catalogues hashed alike over 592 items, and every item had
  exactly 3 holders, by member: none short of `replicas`, none over. 61 minutes in all.
- **6h-2 — the drills, on the release candidate.** 6g's runbook executed on a new host; a lost voter
  with quorum surviving; catalogue loss with and without peers; a partition with disk pressure;
  repeated observer restarts; a soak across several GC and repair cycles. Recovery time and data
  loss stated, results attached to #242 as its sign-off evidence.

  *Drills done* (`bench/harness.py --drill`, bench/README.md), on the `v0.1.0-rc.2` image, 10
  members (one held back as a spare), 500 books and five 256 KiB media files, on one 12-core
  WSL2 machine (Core Ultra 7 265H, 19 GB). After each, every catalogue hashed alike and every
  item had `replicas` holders; no item and no media file was lost.
  - *lost-voter:* a core node started on an older `raft.redb`: the leader logged the reverted
    log, sent it again and kept committing, and the node rejoined. Then lost for good and
    replaced as the runbook says; copies placed again 25.7 s after it stopped.
  - *catalogue-loss:* `docs/`, `db/` and `index/` deleted: with peers, back in 2.0 s; with none
    until a garbage collection ran, the node listed no items and kept its 3 media files, and
    was back 0.5 s after the heal.
  - *pressure-partition:* a third short of disk and cut off for 60 s: an upload there refused
    with 507, one item short of a copy until the pressure lifted, placed 10 s after.
  - *observer-restarts:* 10 restarts, every other one killed: caught up in 0.4–1.1 s.
  - *format-rollback* (D3): format `2` and `0` each refused at start with its message, exit 1;
    restored from the backup taken stopped, caught up with the book added meanwhile in 0.5 s.
  - *soak:* an hour, a book a minute, each of the 15 kept media copies overwritten with zeros in
    turn (all three of one file, one after another): all 15 repaired before the hour ended,
    12 garbage collections on every node, 565 items.

  Results on #242. *The runbook by hand* (6h-2b, P6-46): on fresh Ubuntu 24.04 containers, no
  checkout, the release archives from GitHub, every command as the docs give it. Three founders
  founded on `v0.1.0-rc.1`; a fourth member backed up, upgraded to rc.2, rolled back from its
  backup (same identity, caught up with an item added meanwhile), then every member upgraded one
  at a time; its backup restored on another host (caught up in 4 s); catalogue loss with peers
  (4 s, its media files kept); a core node lost for good and replaced (core set: 2 approvals;
  core remove: 3, every voter still up; expel), its copies placed again in 15 s. What the docs
  missed: `init`'s config has a `[net]` already, so founding.md's block is an edit, not an
  addition; the restore had no command. Both fixed. A founding with `min_pledge_bytes` below
  `weight_step_bytes` let every pledge under one step weigh nothing, nothing placed and no
  warning: 6h-2c. `distlib ping` cannot run beside a node on a pinned port
  (C71). Not run: the systemd unit, Windows, NAT and relays.

  *6h-2c* (P6-47): `distlib run --found-group` refuses a `[group]` whose `min_pledge_bytes`
  weighs nothing against its `weight_step_bytes`, before anything starts; `group.pledge_set`
  answers with the pledge's `weight_bytes`, and `distlib pledge` warns when a pledge weighs nothing.

---

## Carried forward

| # | Item | Where it goes |
|---|---|---|
| **C66** | **Near the floor, admitted downloads can all fail at export.** A download reserves its fetch's bytes, while its export on the same volume is only checked; fetches admitted together fill what is left above `min_free_percent`, and then every export is refused (6e-4). The floor holds | **A later version** (Ivan). A download whose destination is on the blob store's volume reserves its export bytes at admission too. |
| **C67** | **Idle catalogue sync loops once a group outgrows a gossip active view.** C31's sync again asks iroh-docs for a round with `start_sync`, which also joins gossip with the peer and up to five remembered ones; past five neighbours HyParView evicts one to take another, the new neighbour comes up while a round with it runs, and that asks for another sync again. At 9 members a node sees about one such request a second and ten rounds, and its memory grows (6f-1a). | **Fixed** (P6-12): asked for only after a write of this node's; idle network at 9 members fell from 4.4 MB/s to 152 kB/s. |
| **C68** | **A healed partition can wait for the ten-minute backstop.** Each side's gossip neighbours are its own members, so nothing starts a round across the cut until the catalogue offers every peer again; 490 s at 9 members, 43 s at 24 (6f-1b). | **A later version** (Ivan): ten minutes stands for v1, a sync started when a member comes back online is the candidate. |
| **C69** | **A member can miss every broadcast until the ten-minute backstop.** When a membership change makes every node offer all its peers at once, a gossip neighbour can end up one-sided: the member keeps a neighbour that has dropped it, hears nothing, and catches up only when a backstop offer joins it again. At 24 members a 200-book import reached every node after 574 s in three runs of nine, 13–15 s in the rest (6f-3; explained with debug logs after 6g-6). | **A later version** (Ivan, P6-24): ten minutes stands for v1. The candidate: each node syncs with one random member about once a minute, which also joins it to that member's gossip. |
| **C70** | **A core node restored from a backup may break Raft.** Its `raft.redb` holds its log and vote; an older copy can let it vote twice in one term, and a log shorter than the leader knows it acknowledged tripped openraft's log-reversion assertion, panicking the leader's Raft while its node ran on (reproduced 3 of 3 after 6g-6b). | **Half done** (Ivan, P6-25): `loosen-follower-log-revert` makes the leader send the log again, and a node whose Raft stops exits with status 75 to be restarted. The double vote stays open past v1; the runbook forbids restoring a core node, and 6h-2's lost-voter drill tries it. |
| **C71** | **`distlib ping` cannot run beside its own node on a pinned port.** It opens an endpoint from the node's config, binds the same port, and fails with `Address already in use`; founding.md pins the port on every core node (6h-2b). | **A later version** (Ivan): ping binds a port the OS chooses. The runbook does not use it. |
| **C72** | **A collection pass slower than two intervals can delete a new catalogue value** (#310's finding 4). A write's value is held until the next pass begins, unless collection counts as stopped: no pass seen for two intervals, 20 minutes by default. A pass still sweeping by then lets go of what a write made meanwhile needs. | **A later version** (Ivan). The vendored collector says when it stops, which replaces the timer. |
| **C73** | **An expelled member can mark a healthy copy failed.** A probe under way when the prober is expelled, or when the probed node stops, ends in `connection lost`, which counts as a failure. The expelled member can still record it, and it counts for `failure_window_secs`, 7 days by default: the copy is taken as missing for the emergency copy and for letting go of custody. Seen once, on Windows CI for rc.5: `three_copies_are_kept_through_a_lost_copy_an_expulsion_and_stopped_holders` waited in vain for an emergency copy. Not new in rc.5. | **Open**, for Ivan to decide. Two possible fixes: a lost connection counts as unreachable, not failed; failures recorded by someone no longer a member do not count. |

## Verification

Per PR, as in phase 5: `cargo fmt --all`, `cargo clippy --workspace --all-targets --all-features --
-D warnings`, `cargo test-all`, hand-written mutations of the PR's key behaviours, and for UI PRs
`npm run check`, `npx vitest run` and `npm run e2e`.

At the end of the phase: 6h, `manual-check.md` re-run on the release build, and #242's sign-off
evidence attached to it.
