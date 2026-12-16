# iroh-docs 0.101.0, patched

The crates.io release, with its `[[example]]` and `[[test]]` targets removed from
`Cargo.toml`. Everything else is upstream, except two changes, in `src/engine/live.rs` and
`src/store/fs.rs`, each marked `distlib patch`.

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

**redb's page cache is capped at 64 MiB.** Upstream opens the database with redb's default
of 1 GiB, which a node fills as its catalogue grows; see `vendor/iroh-blobs/PATCHED.md`.

To drop the patches: remove the `[patch.crates-io]` entry and this directory, once an
iroh-docs release no longer lets the two actors wait on each other (that test says
whether it does) and lets its caller size the cache.
