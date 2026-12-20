# Measurement harness

`harness.py` runs a group of release nodes in containers on one Docker network and measures it
(phase 6's 6f-1). It founds a group of three, admits the others by ticket, seeds a catalogue
through the upload API, waits until every item has the group's `replicas` copies, and then
measures these phases:

| Phase | What happens | Done when |
|---|---|---|
| idle | nothing, for `--idle` seconds | the time is up |
| join | the last node is admitted and started | it counts every member and every item |
| restart | a non-core member stops, a book is added, it starts again | it has that book |
| expel | a member is expelled | every other node counts one member fewer |
| replicas | the expelled member's copies are placed again | every item has `replicas` copies; timed from the expulsion |
| bulk | `--bulk` books added on one member, one after another | every node has them |
| downloads | `--downloaders` members ask for one `--download-mb` item at once, from members that do not hold it | every download has finished |
| split | a third of the members, none of the founders, cut off from the rest by iptables for `--split` seconds; a book added on each side | the time is up |
| heal | the cut removed | every node has both books |

The group is founded with `settle_secs` of `--settle` (10) rather than an hour, so that copies
are placed within the run. The containers run the release image with iptables added
(`<image>-iptables`, built by the harness) and `NET_ADMIN`, for the split.

For each phase it reports CPU (cgroup `usage_usec`), block IO operations (`io.stat`),
network bytes (`/proc/net/dev`), peak memory (`docker stats`), and the latency of
`node.status` asked of every running node once a second.

```sh
python3 bench/harness.py --members 10 --build   # builds the image from this checkout first
python3 bench/harness.py --members 25 --out results-25.json
```

It needs Docker with Compose v2 and Python 3.10 or later, standard library only. `--keep`
leaves the group running for a look (`docker compose -p distlib-bench ls`); otherwise the
containers and their volumes are removed at the end. Relays are off: nodes reach each other
by the addresses on the compose network.

## Churn (6h-1)

`--churn SECONDS` replaces the measured phases. Every node is admitted, the catalogue is seeded
and its copies placed, and then, for that long:

- one member at a time, founders included, is stopped for 5–30 s, with a book added on another
  member meanwhile, and started again;
- once, halfway, a third of the members, none of the founders, is cut off for `--split`
  seconds, with a book added on each side.

`--seed` picks the members. Once every node has every book and every item its `replicas`
copies, the harness compares every node's catalogue, a SHA-256 of all items' summaries, and
counts each item's holders by member. It prints the result as JSON (`--out` writes it too), and
exits with 1 unless every catalogue agrees and no item has fewer than `replicas` holders.

```sh
python3 bench/harness.py --members 10 --churn 3600 --split 60 --out churn.json
```

Every node runs on one machine, so the holders are independent members, not independent disks.

## A large catalogue (6g-8)

`scale.py` runs `distlib run` processes on loopback, no containers, for a catalogue too large to
seed through the upload API: it founds a group of `--members` (5; three of them core), adds
`--items` (100,000) small books on the founder with `library.add`, and then measures convergence,
API latency, one member's restart, a newcomer's join, and `--idle` seconds of idle. Every 5 s it
samples each process's CPU and memory from `/proc` into `samples.jsonl`; the results go to
`results.json`, both under `--dir`, which it empties first.

```sh
cargo build --release -p distlib
python3 bench/scale.py --binary target/release/distlib --dir ~/bench-scale --items 100000
```

## Drills (6h-2)

`--drill NAME` runs one of 6h-2's drills instead, on a group of `--members - 1` nodes (at least
6) seeded with `--items` books and five 256 KiB media files, which are kept as files. The last node
is held back as a replacement. Each drill prints its steps' seconds, its recovery time and what
was lost, then the same check as churn: every catalogue compared, every item's holders counted.
It exits with 1 unless the catalogues agree and every item has `replicas` holders.

| Drill | What happens |
|---|---|
| `lost-voter` | A core node is started on a copy of its `raft.redb` from before every member changed its pledge (C70): does the leader survive, and does the node rejoin or exit with 75? Then it is lost for good and replaced as [the runbook](../docs/runbook.md#a-core-node-lost-or-damaged) says: the spare admitted, made core, the lost one removed from the core and expelled, its copies placed again. |
| `catalogue-loss` | [Catalogue loss](../docs/runbook.md#catalogue-loss), on the two members keeping the most media files: one member's `docs/`, `db/` and `index/` deleted with its peers reachable; another's with every peer dropping its packets until a garbage collection has run, then healed. Counts its media files before, while alone, and after. |
| `pressure-partition` | A third of the members, none of the founders, given `min_free_percent = 99`, so short of disk, and cut off for `--split` seconds, with a book added on each side. Healed, the pressure lifted `--split` seconds later. |
| `observer-restarts` | A member that does not vote restarted `--restarts` times, killed every other time, with a book added while it is down. |
| `format-rollback` | A member that does not vote backed up while stopped, as [the runbook](../docs/runbook.md#back-up) says, then its `format` file set to `2` (what a newer build's migration would leave) and to `0`: each start must exit with its message. Then rolled back from the backup, it must catch up with the book added meanwhile (D3). |
| `soak` | For `--soak` seconds, every `--damage-every` seconds a book added and one kept media file overwritten with zeros, then every damaged copy must be put right. Counts each node's garbage collections. |

```sh
python3 bench/harness.py --members 10 --drill lost-voter --out lost-voter.json
python3 bench/harness.py --members 10 --drill catalogue-loss --env DISTLIB_STORAGE__GC_INTERVAL_SECS=60
python3 bench/harness.py --members 10 --drill soak --soak 3600 \
  --env DISTLIB_STORAGE__GC_INTERVAL_SECS=300 --env DISTLIB_STORAGE__CHECK_PERCENT_PER_WEEK=1000000
```

`--env KEY=VALUE` sets a variable on every node. Without a shorter GC interval, `catalogue-loss`
waits the ten-minute default for its collection; without faster checks, a pass over every kept
copy takes most of a week, and the soak's damage is not found within it.

Numbers from a run are machine-dependent; the recorded ones, and the machine they came from,
are in `docs/plan-phases/phase-6-hardening-release.md` under 6f-1.
