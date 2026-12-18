# iroh-blobs 0.103.1, patched

The crates.io release, with its `[[example]]` and `[[test]]` targets removed from
`Cargo.toml`, and its `iroh-util` dependency raised from 0.6.0 to 0.7.0. Everything else is
upstream, except one change in `src/store/fs/meta.rs`, marked `distlib patch`.

**redb's page cache is capped at 64 MiB.** Upstream opens the store's metadata database
with redb's default cache of 1 GiB, and gives its caller no way to change it. The cache
fills as reads reach more of the database. On a 3-member group restarted on 100k items, a
node used 812–1,436 MiB at 5 minutes with upstream's caches here and in iroh-docs, and
305–335 MiB with both at 64 MiB; reads were no slower (a deep page of `library.list` in
473 ms, against 654).

**iroh-util 0.7.0.** 0.6.0's connection pool, which the downloader fetches through, waits
on itself once more than 100 requests for one peer are queued: its actor sends each to the
peer's actor over a channel of 100, and only its own loop runs that peer's actor. Every
download of the node then hangs for good. A member of a 5-member group importing 100k items
stopped at 26,575 of them this way, until it was restarted. 0.7.0 rewrote the pool as one
actor and builds unchanged here; `a_burst_of_fetches_from_one_member_all_arrive` in
`distlib-net` hangs on 0.6.0 and passes on 0.7.0.

To drop the patch: remove the `[patch.crates-io]` entry and this directory, once an
iroh-blobs release lets its caller size the cache and depends on iroh-util 0.7 or later.
