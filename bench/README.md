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

Numbers from a run are machine-dependent; the recorded ones, and the machine they came from,
are in `docs/plan-phases/phase-6-hardening-release.md` under 6f-1.
