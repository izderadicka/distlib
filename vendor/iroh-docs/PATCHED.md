# iroh-docs 0.101.0, patched

The crates.io release, with its `[[example]]` and `[[test]]` targets removed from
`Cargo.toml`. Everything else is upstream, except three changes, in `src/engine/live.rs`,
`src/store/fs.rs` and `src/ranger.rs`, each marked `distlib patch`.

**The live actor's queue of replica events is unbounded.** Upstream bounds it at 1,024.
The sync actor puts one event in it for every entry it inserts and waits when it is full.
The live actor is the only one draining it, and it in turn waits on the sync actor: in
`start_sync` (`open`, `get_sync_peers`) and in `on_sync_report` (`has_news_for_us`).
When the queue is full and the live actor is inside one of those calls, neither actor
moves again, and every later call to the document store waits forever.

A newcomer catching up fills the queue, and the catalogue calls `start_sync` whenever it
learns a peer's address, which is mostly then. In #282's runs every member that joined a
1,000-item group froze at zero CPU this way. The store watchdog then stopped the node, and
its shutdown hung, waiting on the same store. Unbounded, the queue holds at most what the
sync rounds in flight insert: entries the node is storing anyway.

Pinned by `distlib-sync/tests/iroh_docs.rs`,
`a_catch_up_while_peers_are_offered_again_does_not_freeze_the_store`. Against the
upstream crate it fails within seconds.

**A peer's values are looked up, not searched.** A peer whose view of a range is empty
sends every value it holds there and asks for ours back. Upstream works out which of ours
to send by searching all of the peer's values for each of its own entries. A newcomer gets
such a message from every member that saw it empty; once the first round has filled it,
each of the others is quadratic. At 300,000 entries one message held the sync actor for
over six minutes, and the store watchdog stopped the node. The patch looks the peer's
values up by key: the same answer, pinned by `distlib-sync/tests/iroh_docs.rs`,
`a_peers_values_are_answered_with_only_what_it_lacks_or_holds_older`.

**redb's page cache is capped at 64 MiB.** Upstream opens the database with redb's default
of 1 GiB, which a node fills as its catalogue grows; see `vendor/iroh-blobs/PATCHED.md`.

To drop the patches: remove the `[patch.crates-io]` entry and this directory, once an
iroh-docs release no longer lets the two actors wait on each other (that test says
whether it does), lets its caller size the cache, and no longer searches a peer's values.
