# Measurement harness

`harness.py` runs a group of release nodes in containers on one Docker network and measures it
(phase 6's 6f-1). It founds a group of three, admits the others by ticket, seeds a catalogue
through the upload API, and then measures four phases:

| Phase | What happens | Done when |
|---|---|---|
| idle | nothing, for `--idle` seconds | the time is up |
| join | the last node is admitted and started | it counts every member and every item |
| restart | a non-core member stops, a book is added, it starts again | it has that book |
| expel | a member is expelled | every other node counts one member fewer |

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

Numbers from a run are machine-dependent; the recorded ones, and the machine they came from,
are in `docs/plan-phases/phase-6-hardening-release.md` under 6f-1.
