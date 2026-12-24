# Backup, restore and upgrade runbook

What to do, step by step, to back a node up, bring it back, and upgrade it. For whoever runs a
node. The machine it should run on is in [deployment.md](deployment.md).

## What a data directory holds

| Path | What | If lost |
|---|---|---|
| `keys/node.key` | the member's identity | the member is gone; the group can admit a new one |
| `config.toml`, `api.token` | configuration, the API's token | written again by `init` and the first start |
| `raft.redb` | the membership log, and a core node's Raft log and vote | a follower fetches it again; a core node is [replaced](#a-core-node-lost-or-damaged) |
| `docs/` | the catalogue | fetched again from any peer; see [catalogue loss](#catalogue-loss) |
| `blobs/` | content: media files, and the catalogue's values | fetched again from the group, where others hold it |
| `db/`, `index/` | the read model and search index | rebuilt from `docs/` at the next start |
| `checks.json` | how far the checks of kept copies got | they start over |
| `damaged.json` | the copies found damaged and not put right yet | the checks find them again; until then the node announces them |
| `format` | the data directory's format | written again |

`docs/` and `blobs/` belong together: the catalogue's entries are in one and their values in the
other (C65). Back them up at the same moment, with the node stopped.

## Back up

1. **Stop the node** with a signal: `Ctrl-C`, `systemctl stop distlib`, or `docker stop -t 60
   distlib`. A running node holds its databases open, and a copy taken then may not open.
2. **Copy the whole data directory.** `db/` and `index/` may be left out.

   ```sh
   tar czf distlib-$(date +%F).tgz -C /var/lib/distlib .
   # Docker, with the container stopped:
   docker run --rm -v distlib:/data -v "$PWD":/backup debian \
     tar czf /backup/distlib-$(date +%F).tgz -C /data .
   ```

3. **Start it again.**

The backup holds the key: keep it as private as the machine.

## Restore

**A member that does not vote**, on the same machine or a new one. A core node is never restored
from a backup: see [below](#a-core-node-lost-or-damaged).

1. **Make sure the original is not running**, anywhere. Two nodes from one data directory are one
   member twice.
2. Stop the node if it runs, and put the backup in place of its data directory, with the account
   that runs distlib owning it:

   ```sh
   mv /var/lib/distlib /var/lib/distlib.old   # if there is one; delete it once the node runs
   mkdir /var/lib/distlib && tar xzf distlib-<date>.tgz -C /var/lib/distlib
   chown -R distlib: /var/lib/distlib
   ```
3. Start it. `distlib status` shows the same member id.

A backup is behind the group by however old it is. The node catches up on its own: the
membership log from the core, the catalogue from its peers, and the copies it keeps for the group
from whoever has them.

**A core node that only moved**, its data directory intact and never restored, has to be
recorded at its new address, or the others go on dialling the old one: from any member,
`distlib core set <member> --addr <host:port>`, which one core approval completes.

## Catalogue loss

`docs/` gone or damaged, `blobs/` intact.

- **In a group:** stop the node, delete `docs/`, `db/` and `index/`, and start it. The catalogue
  comes back from a peer, and the media files in `blobs/` serve it as before.
- **Alone, or with no peer reachable:** the catalogue's entries are gone, and their values follow
  them at the next garbage collection: titles, authors, and each file's name. The media files
  stay, kept by the node for what it added or keeps for the group. Restore `docs/` and `blobs/`
  together from a backup if there is one.

### Finding the media without a catalogue

Each media file is stored whole, under the BLAKE3 hash of its bytes:

```sh
ls -lS /var/lib/distlib/blobs/data/*.data     # largest first
file /var/lib/distlib/blobs/data/<hash>.data  # EPUB, MP3, MP4...
```

Copy a file out under a name and extension that `file` and its embedded metadata (an EPUB's
title, an MP3's tags) suggest, with the node stopped. Files under 16 KiB are kept inside
`blobs/blobs.db` rather than as files. The names an item had are not stored anywhere else: from
a lone node without a backup they cannot be recovered, only given again. Adding the files again
with `distlib add` makes them a new item.

## A core node lost or damaged

A core node's `raft.redb` holds its Raft log and its vote, and the others rely on both: an older
copy, or none, can make it vote twice in one term, or hold less of the log than the leader knows
it acknowledged. The leader survives the second, sending the log again; nothing guards against
the first. **Do not restore a core node from a backup, or start one whose `raft.redb` is
gone.** Replace the member instead, while a majority of the core is up:

1. **Admit a replacement**: a new identity, `distlib init` in a new, empty data directory (on
   the old machine too: the old directory holds the old member's `raft.redb`). Let it join and
   follow.
2. **Add it to the core:** `distlib core set <new member> --addr <host:port>`, approved by a
   majority of the current core (`distlib pending`, `distlib approve <proposal>`).
3. **Drop the lost node:** `distlib core remove <lost member>`, approved by a majority of the
   core, which now counts the replacement and the lost node: with three core members before,
   that is every voter still up.
4. **Expel it:** `distlib expel <lost member> --reason ...`. Until then the group counts it as
   keeping its copies, offline or not; once it is expelled, they are placed on other members.

Raft keeps a majority throughout: the replacement votes before the lost node is removed.

**With the majority lost for good**, there is no way back in v1. Members go on serving,
downloading and keeping their copies, and the catalogue still changes, but nobody can be
admitted, expelled or made core. Five core members rather than three make this less likely.

## Upgrade

1. **Back up** the node, as above.
2. **Replace the binary** and start it, or for Docker: `docker pull
   ghcr.io/izderadicka/distlib:<version>` and start a container of it on the same volume.
3. `distlib status` shows the version's protocol, and whether a raise is possible.

A release speaks its own protocol and the one before, so members can upgrade one at a time.
Once every core member runs the new release, `distlib raise-protocol` proposes the raise, and a
majority of the core decides it. A member still on the old release then stops following the log,
says `UPGRADE REQUIRED`, and keeps serving what it holds until it is upgraded (see
[deployment.md](deployment.md#a-node-behind-the-groups-protocol)).

### Rolling back

Downgrades are not supported. A data directory a newer release wrote may be refused by an older
one:

```
the data directory /var/lib/distlib is in format 2, written by a newer distlib; this build reads
format 1 at most, and downgrades are not supported: run the newer build
```

To roll back **a member that does not vote**: stop the node, put back the backup taken before
the upgrade, and start the old release. What the node learned since then it fetches again from
the group.

**A core node is never rolled back from a backup**: its `raft.redb` would go back with it (see
[above](#a-core-node-lost-or-damaged)). Start the old release on the data directory as it is; if
that release refuses it, [replace the member](#a-core-node-lost-or-damaged) with one running the
old release, while a majority of the core is up.

After a protocol raise there is no rolling back: the group speaks the new protocol, and an older
release stops at it.

## Known log lines

`ERROR ... task failed: task ... panicked with message "poisoned storage should not be used"`,
with a panic message printed just before it, comes from iroh-blobs. It appears when a copy's file
is gone, or while the node shuts down. One task inside the blob store stops, and the download
that reached it fails and is tried again later. The node keeps running, and nothing on disk is
lost. A copy whose file is gone is found at the next start, or by the checks while it runs, and
fetched again from the group.

## Drilled

On `v0.1.0-rc.2`, in a 10-member Docker group (`bench/harness.py --drill`, 6h-2): restoring a
member that does not vote from a backup, after its start was refused for a newer and an
unreadable format; a core node replaced, after one was started on an older `raft.redb`;
catalogue loss with and without peers.

By hand, with the commands above, on fresh Ubuntu 24.04 containers standing in for new hosts
(6h-2): a group founded on `v0.1.0-rc.1` from the release archives; a member that does not vote
backed up, upgraded to `v0.1.0-rc.2` and rolled back; every member upgraded one at a time; that
member's backup restored on another host; catalogue loss with peers; a lost core node replaced.
Not run: the systemd unit, Windows, and members behind NAT or reached through relays.
