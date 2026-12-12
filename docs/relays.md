# Relays and address lookup

How members find and reach each other, and how to run your own relay instead of depending on the
public ones. For whoever founds or runs a group.

## What a relay does

Members connect directly over QUIC whenever they can. Behind home routers they often cannot at
first, and a **relay** helps: both sides connect out to it, it helps them punch through to a
direct path, and it carries the traffic itself if no direct path is found. A relay sees encrypted
QUIC and the metadata around it (which member ids talk to which, when, how much), never the
library's contents.

## The three modes

`[net] relay_mode` in each node's config. **The whole group uses one mode**: a join ticket carries
it, and a node on another mode may not reach the rest.

| Mode | Relays | Address lookup | Choose it when |
|---|---|---|---|
| `default` | n0's public relays | n0's DNS: each node publishes where it is, keyed by its id | Almost always. Nothing to run. |
| `custom` | yours, in `relay_urls` | none | You do not want to depend on n0's servers, or let them see who is in the group. |
| `disabled` | none | none | Every node has a public address, or the group is one LAN. |

Whatever the mode, members also learn each other's addresses from the group itself: the core's
from the log and the ticket, everyone's from the signed address each node announces to the group,
which names its relay. That is why `custom` and `disabled` need no DNS server of their own.

### `default`

Nothing to configure. A node looks up a member it has no address for by id, through n0's DNS
servers, and n0's relays carry what cannot go direct. n0 learns which ids exist and where they
are; it cannot tell which group they belong to or read what they send.

### `custom`

```toml
[net]
relay_mode = "custom"
relay_urls = ["https://relay.example.org"]
```

Every member lists the same relays. More than one is fine: each node uses the one nearest to it,
and a member can be reached through whichever relay it announced. There is no DNS lookup, so a
member is found only through what the group itself says. List `addrs` for each founder in
`[consensus] core` as well, so the founders can reach each other before there is a log.

### `disabled`

```toml
[net]
relay_mode = "disabled"
```

No relay and no lookup: a node reaches another only at an address it has been given. Every node
needs a public address and a forwarded UDP port, or all of them are on one network; each founder's
`addrs` in `[consensus] core` is required. The README's quickstart and the tests run this way, on
loopback.

### Changing mode later

Possible, but by hand on every member: each changes `[net]` and restarts, and each core node's
address in the log is recorded again with `distlib core set <member> --addr <host:port> --relay
<url>`, since the old one names the old relay. Choose before founding if you can.

## Running your own relay

A relay is `iroh-relay`, n0's server, at the same major version as distlib's iroh (1.0):

```sh
cargo install iroh-relay --version 1.0.3 --features server
```

It needs a public machine with a DNS name, and these ports open:

| Port | For |
|---|---|
| 80/tcp | HTTP, and Let's Encrypt's certificate challenge |
| 443/tcp | the relay itself, over HTTPS |
| 7842/udp | QUIC address discovery: tells a node its public address, which helps hole-punching |

A config, `relay.toml`:

```toml
enable_quic_addr_discovery = true

# Only the group's members may use the relay: their ids, as distlib prints them.
# Leave this out to let anyone use it; they still see only encrypted traffic.
access.allowlist = [
  "07238d74e704f99a52d4616ebea33e2f044d89271d355b2685c632af3bfefc92",
]

[tls]
cert_mode = "LetsEncrypt"
hostname = "relay.example.org"
contact = "admin@example.org"
cert_dir = "/var/lib/iroh-relay/certs"
```

```sh
iroh-relay --config-path relay.toml
```

An allowlist has to be edited, and the relay restarted, as members are admitted. `cert_mode =
"Manual"` with `manual_cert_path` and `manual_key_path` takes a certificate you already have.
`iroh-relay --help` and the crate's README list the rest, including rate limits.

**Run two**, on different machines, and list both in `relay_urls`: a group whose only relay is
down can still reach members with direct addresses, but no others.

**Tested here:** distlib's tests connect two nodes through a relay alone, an in-process
`iroh-relay` with a test certificate. A relay on a public host has not been run against distlib
yet.
