# Reaching 10,000 members: design notes for after v1

The design (§2) targets "~1,000s of members, millions of items". v1 is measured to 25 members and
100,000 items (README, *Supported size*). This note says what v1 does not lock in, and what a
later version changes to reach thousands of members. It comes from a design spike before 6g-8
(code reading and arithmetic); 6g-8 has since removed the limits that grew with the number of
items, so what is left here is about the number of members.

## 1. v1 locks nothing in

**No one-way door blocks 10k members or 1M items, and none needs a format change.**

| Door | Stored or replayed? | Blocks 10k / 1M? | Why |
|---|---|---|---|
| Signed membership log, `MembershipState` fold | log, replayed by all | No | ~8 entries per member (added, approvals, pledge, protocol per release): 80k at 10k members, ~30 MB, verified in seconds |
| Raft entries, `raft.redb` | per core node | No | 5–7 voters; one entry per membership event |
| Catalogue keys (`item/{id}/{field}`, ≤ 9 per item) | replicated to every node | No at 1M, yes at ~10M+ | 1M items ≈ 9M entries ≈ 3–4 GB per node; tombstones never leave (C58) |
| Custody inputs (rendezvous, `distlib.custody.v1`, pledges in the log) | derived from the log | No | `is_custodian` stops after ~3 ln n scores; a full ranking at 10k is ~1–2 ms |
| Heartbeats, holdings | **in memory only** | No | nothing on disk (`distlib-sync` `availability.rs`); replaceable behind a protocol raise |
| Data-dir files (`checks.json`, `damaged.json`, read model, index) | local, rebuildable | No | `format` gates them; the read model rebuilds from `docs/` |
| ALPNs, gossip topics | wire | No | ALPNs are versioned (`distlib/raft/0`); availability has its own topic |
| Group settings | log, set once at founding | No, but only through a raise | no `SettingsChanged` event; a raise can add one |

**A protocol raise can carry a new availability protocol without migrating stored data.** The
group's protocol is in the log (`ProtocolRaised`), and a build stops following at a protocol above
its `PROTOCOL_MAX`. A release speaks its protocol and the one before, so a later version runs the
old heartbeats until the raise and the new availability after it. Nothing reads
`membership.protocol()` to switch behaviour yet: that switch is the later version's first PR.
Code, not a door.

## 2. What still grows with the group

Every node follows every member:

- **Who holds what.** Each node keeps every member's holdings, from their heartbeats and the base
  lists fetched at start (`availability/holders.rs`): about `replicas` × items entries, 150 MB at
  1M items whatever the group's size. The beats have to reach everyone because of it.
- **Liveness.** Beats are stretched in proportion above 20 members, to at most every 20 minutes
  (`[availability] beat_interval_secs`). That bounds the traffic: at 10k members a node hears
  about 8 beats a second, roughly 7 kB/s at ~0.8 kB a beat. It does not bound detection: a member counts offline
  after three missed beats, an hour at 400 members and more. Downloads ask members that left an
  hour ago, and an item's last copy is noticed an hour late.
- **Emergency copies** (`distlib-custody` `emergency.rs`) come from that group-wide view: every
  node looks for items down to one live copy among everybody's holdings. **Coverage**
  (`coverage.rs`) reads the same view for the members obliged to hold what this node holds.
- **Admissions** by 5–7 core people: busy at 1,000 members, and at 10k a social limit, not code.

Items beyond 100k are not measured. At 1M, the catalogue is 3–4 GB on every node, and a newcomer
pulls all of it.

## 3. Design for 10k members

The principle: **a node follows only the members it shares items with, and the rest of the group
reaches it only when something changes.**

### 3.1 Who holds an item: computed, not heard

- An item's expected holders are its rendezvous order: the custodians, the creator, then the next
  members in score order, which is where emergency copies already go (D6). Every node computes it
  from the log alone (`distlib-core` `custody.rs`).
- **Downloads** ask the first live members in that order. A member without the copy says no, and
  the fetch moves on to the next. Cache copies are no longer advertised, so one is used only if its
  holder is in the order: custody copies are what the guarantees are about.
- Alternative: a DHT of holder records. More moving parts for nothing rendezvous does not give.

### 3.2 Liveness: on change, a slow refresh, and direct checks

- A beat on start, on a clean stop (`leaving`), and a refresh every 30 minutes. No holdings in it.
- The group-wide view becomes coarse: "probably online".
- **The members that matter are checked directly**: the co-holders of what a node holds, and the
  sources of a download. A ping on an existing connection, every 5 minutes for co-holders.
- A node has at most 3 × H co-holders, H being what it holds: at most 900 at 1M items and 10k
  members, 90 at 100k. A few pings a second.
- Alternatives:
  - SWIM (random probing, failures gossiped piggyback): exact and O(1) per node, but a new
    protocol to own.
  - Stretching the beats further, as now: simplest, but detection stays an hour or more.

### 3.3 Coverage and emergency copies: among co-holders

- **Coverage** (D10) asks each co-holder, every 10 minutes, which of the items they share it holds:
  a short list per pair. Probes keep checking the bytes, as now.
- **Emergency copies** are decided by the item's holders. One that sees an item down to one live
  copy for `emergency_after_secs` asks the next member in score order to fetch it, and that
  member checks for itself. No node needs the group-wide map of single holders.
- **Base lists and the all-to-all holdings map go.**

### 3.4 What stays

The log, Raft, catalogue keys, custody assignment, probes and the blob protocol.

## 4. How to test it

**Per-node cost, measured at 30, 100 and 300 members.** The target: the later version's per-node
cost stays flat as the group grows.

| Members | Hosts | What it shows |
|---|---|---|
| 30 | one machine (`bench/harness.py`, as 6f) | baseline, measured |
| 100 | 4 hosts, LAN or cloud | the slope of bytes, CPU and memory per node against members |
| 300 | ~10 cloud VMs (2–4 vCPU, ~30 nodes each), a day | the slope confirmed; churn at realistic online fractions |

- **Fit a line** per cost and extrapolate to 10k. v1's costs should show a slope; the new ones
  should not.
- **Gossip and liveness at 10k, simulated in memory:** extend iroh-gossip's own simulator
  (`vendor/iroh-gossip/src/proto/sim.rs`) with the new beat schedule and a churn model (60 %
  online, sessions of hours). Measure messages per node, detection delay and false "down".
- **Placement and copies at 10k, simulated:** drive `CustodyGroup` directly with churn, and count
  items below two live copies over time, and the emergency fetches. Pure Rust, no network.

To build: a multi-host mode for the harness (nodes per host, results gathered over SSH), and the
two simulators.

## 5. Phasing

About 9 PRs:

| PR | What |
|---|---|
| 1 | Protocol-gated switch: subsystems read `membership.protocol()`; the protocol rises to 2 |
| 2 | Simulator: gossip and liveness at 10k |
| 3 | Simulator: placement and churn at 10k |
| 4 | Holders computed from rendezvous; downloads walk the order |
| 5 | Liveness: beats on change plus a 30-minute refresh, direct checks of co-holders |
| 6 | Coverage among co-holders |
| 7 | Emergency copies decided by the item's holders |
| 8 | Holdings, base lists and the old beats removed at the raise |
| 9 | Harness multi-host mode, the 100- and 300-member runs, stated limits |

Optional with it: `SettingsChanged` in the log, so a group can retune `settle_secs`, intervals and
`replicas` as it grows. A fold change, carried by the same raise.
