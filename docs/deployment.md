# Deployment policy

What a member's machine has to get right for the group's copies, keys and admin access to be what
they look like. For whoever runs a node. Founding is in [founding.md](founding.md); backups,
restores and upgrades in [runbook.md](runbook.md).

## One member per machine and disk

The group keeps `replicas` copies of each item, and it counts them **by member**. It cannot see
machines or disks. Two members on one machine, or with their data directories on one disk, are
two copies that one failure takes together; the group still counts two.

- One member per host, with its data directory on a disk no other member uses.
- Members in one house share a power cut and a burglary: copies are independent only as far as
  the members are.
- A RAID or a NAS under one member is still one copy.

## The key and the token

`<data-dir>/keys/node.key` **is** the member: whoever has it can act as this member in the
group. `<data-dir>/api.token` lets its holder drive the node through the API.

- **Linux and macOS:** both are written readable by their owner alone, and a node refuses to
  start if either is readable by anyone else.
- **Windows:** permissions are not checked, and the node logs a warning saying so. Restrict the
  data directory to the account that runs distlib yourself:

  ```bat
  icacls "C:\distlib-data" /inheritance:r /grant:r "%USERNAME%:(OI)(CI)F"
  ```

- **Docker:** the data directory is the volume; anyone who can run `docker` on the host can read
  it.
- **Backups contain the key.** Keep them as private as the machine.

**Never run two nodes from copies of one data directory**, say a restored backup while the
original still runs. They are one member twice, and each undoes what the other says.

## The API and remote admin

The API is the node's admin interface: its token lets a caller admit and expel as this member,
add files, and download. It listens on `127.0.0.1:11280`, without TLS.

- Keep it on loopback. To reach the UI from elsewhere, put a reverse proxy that terminates TLS in
  front of it, as the README's [reverse proxy](../README.md#behind-a-reverse-proxy) section shows.
- Never publish port 11280 to a network as it is. The Docker example publishes it on the host's
  loopback only.
- `[api] enabled = false` switches it off; the CLI's commands that need a running node then stop
  working too.

## The account that runs distlib

Run distlib under an account of its own, which owns the data directory and nothing else.

- **It reads what is added by path.** `distlib add <file>`, and `library.add` through the API,
  import any file this account can read. Whoever holds the token can import any such file into
  the group's library, so do not let this account read private files.
- **It writes downloads** to `[library] download_dir` (the data directory's `downloads` unless
  set), and wherever `distlib download --dest` points.
- **Stop it with a signal, not a kill.** A clean stop is what commits the blob store's record of
  what this node fetched; after `kill -9` it fetches those files again. Give it time: under
  systemd, `TimeoutStopSec=60`; with Docker, `docker stop -t 60`.

A systemd unit:

```ini
[Unit]
Description=distlib node
After=network-online.target
Wants=network-online.target

[Service]
User=distlib
Environment=MALLOC_ARENA_MAX=2
ExecStart=/usr/local/bin/distlib --data-dir /var/lib/distlib run
TimeoutStopSec=60
Restart=on-abnormal
RestartForceExitStatus=75

[Install]
WantedBy=multi-user.target
```

`on-abnormal`, not `on-failure`: the node exits with an error when the group expels it or its
store fails (a full disk, say), and restarting does not help either. Both are in the log. A core
node whose Raft stops for good exits with status 75 instead, and a restart is what it needs:
`RestartForceExitStatus=75` does it. So does a node that has not finished stopping 30 s after it
began: it logs an error and exits with 75 rather than wait for systemd's kill. Docker's restart
policies cannot tell the statuses apart.

`MALLOC_ARENA_MAX=2` keeps glibc to two heaps, where its default allows eight per core; with a
100k-item catalogue a node then uses 15–34 % less memory. Set it however the node is started; the
Docker image does.

## A node behind the group's protocol

A group raises its protocol by hand (`distlib raise-protocol`), once every core member's build
speaks the next one. A member whose build does not **stops following the log** at the raise,
and `distlib status`, its log and the web UI say `UPGRADE REQUIRED`. Until it is upgraded:

- it keeps serving what it holds, and keeps its custody copies;
- it releases nothing, so it holds on to copies it no longer has to keep;
- its picture of the membership is frozen: it still talks to a member expelled after it stopped,
  and refuses one admitted after.

Upgrade it promptly. A release speaks its own protocol and the one before, so upgrading every
member before raising keeps anyone from being stopped.
