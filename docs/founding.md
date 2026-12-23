# Founding a group

How to start a distlib group across the internet, for whoever founds it. The
[README's quickstart](../README.md#quickstart-found-a-group) does the same on one machine, on
loopback, and explains each command; this guide is about the choices that matter on real
machines, several of which cannot be changed afterwards.

## Decide first

### Who votes: the core

The **core** members vote on the membership log; everyone else follows it. Founders are the
first core. The core decides admissions, expulsions and core changes, and the log needs a
majority of it online to record anything new. While no majority is online, members still serve,
download and keep their copies, but nobody can be admitted or expelled.

- **Three or five core members.** Three keeps working with one away, five with two. One is a
  group whose log stops whenever that node is off. An even number adds a vote without adding
  tolerance.
- **Core nodes are always-on machines with a stable address**, such as a home server or a small
  VPS. Their addresses are written into the log at founding, and every member dials them.
- The core can change later (`distlib core set`, `distlib core remove`). Changing who votes needs
  a majority of the current core; recording a new address for one of them needs one approval.

### The group's settings: fixed for good

The `[group]` section in the founding node's config becomes part of the founding entry. **No
command changes it afterwards**: a group that wants other settings is a new group. `init` writes
the section with each default commented out.

| Setting | Default | What it decides |
|---|---|---|
| `replicas` | 3 | Copies kept of each item, the adder's included. |
| `min_pledge_bytes` | 100 GB | The least a member pledges before it may add or download. |
| `cap_bytes` | 2,000 GB | The most a pledge counts for, so no one member keeps most items. |
| `weight_step_bytes` | 10 GB | Pledges count in steps of this, so a small change moves nothing; a pledge under one step keeps no copies for the group. |
| `settle_secs` / `max_settle_secs` | 1 h / 1 day | How long membership must stay unchanged before custody moves, and the longest it waits. A group with fewer pledged members than `replicas` does not wait: every item is a copy short. |
| `emergency_after_secs` | 1 day | How long an item may have one live copy before another member makes an emergency copy. |
| `min_transfer_rate` | 1 MB/s | The lowest upload or download limit a member may set. |
| `probes` | true | Whether custodians check each other's copies. |
| `probe_every_secs` | 5 min | How often one member makes a probe. |
| `failure_window_secs` | 7 days | How long a failed probe counts against a member. |
| `pending_expiry` | 128 | How many membership changes a proposal waits for its approvals. |

`replicas` and `min_pledge_bytes` are the two to think about. Every member must pledge at least
`min_pledge_bytes` and keep that much disk for the group; a member that adds content must pledge
`replicas − 1` times what it added. A group of people with small disks wants a lower minimum, and
a lower `weight_step_bytes` with it: founding is refused when the minimum is below one step. An
archive nobody may lose wants more replicas.

### How members reach each other

The whole group uses one relay mode, and a join ticket carries it to each new member: the default
public relays, your own relays, or none. See [relays.md](relays.md) before choosing; the default
is right unless you have a reason.

### One member per machine and disk

Copies count by member, not by machine. Two members on one machine, or on one disk, are two of an
item's copies that one failure takes together. Give each member its own host and disk.

## Each founder

1. **Install** the binary for the platform from the
   [releases](https://github.com/izderadicka/distlib/releases), or use the Docker image (see the
   [README](../README.md#docker)).
2. **Create the identity:** `distlib init`. The key is in `<data-dir>/keys/node.key`; anyone who
   has that file is this member. Back up the whole data directory, not just the key.
3. **Pin the port**: in `<data-dir>/config.toml`, change `bind_addr_v4` in the `[net]` section
   `init` wrote (a second `[net]` is refused), and let it through the firewall as UDP:

   ```toml
   [net]
   bind_addr_v4 = "0.0.0.0:11204"
   ```

   The founding entry records this address, and an OS-chosen port is a different port after the
   next restart. The Docker image fixes it at 11204 already; publish it with `-p 11204:11204/udp`.
4. **Send your line** to whoever assembles the core: `distlib whoami` prints it.

## The founder who assembles the core

Collect the founders' lines, give each a name, and fill in `addrs` with the address the others
reach that founder at: its public IP or name and the pinned port, or the host's for a container.
With relays on, `addrs` may be left empty, and the member id alone is enough to find someone.

```toml
[consensus]
core = [
  { member = "<alice's id>", name = "alice", addrs = ["203.0.113.10:11204"] },
  { member = "<bob's id>",   name = "bob",   addrs = ["198.51.100.7:11204"] },
  { member = "<carol's id>", name = "carol", addrs = ["192.0.2.33:11204"] },
]
```

Send the finished block back. **Every founder's config needs exactly the same list**, and the
same `[net]` relay settings. Put the `[group]` settings in your own config: yours is the only
one read.

## Founding

1. Every founder but you starts the node: `distlib run`. It logs that it is in no group and waits.
2. You found the group, once: `distlib run --found-group`.
3. Each node logs `membership group=… members=3 core=3` within a few seconds.
   `distlib members` lists the founders on every machine.

From here on the log decides, and `[consensus] core` is never read again. A core node that moves
is recorded with `distlib core set <member> --addr <host:port>`, not by editing configs.

## Afterwards

- **Pledge,** on every member: `distlib pledge 200000000000` (bytes; at least
  `min_pledge_bytes`). Until then a member can browse but not add or download. Set
  `[storage] limit_bytes` above the pledge if distlib must not use the whole disk.
- **Admit others:** they run `distlib init` and send you `distlib whoami`'s id;
  `distlib admit <id> --name <name>` proposes it. A core member's own proposal is its own
  approval; a proposal from anyone else waits for one core member's `distlib approve`.
- **Hand them a ticket:** `distlib ticket` prints one; they run `distlib join <ticket>`, then
  `distlib run`. A ticket only says where the group is; it admits nobody.
- **The web UI:** `distlib ui` prints a signed-in link on the node's own machine. To reach it
  from elsewhere, see the README's [reverse proxy](../README.md#behind-a-reverse-proxy) section.
