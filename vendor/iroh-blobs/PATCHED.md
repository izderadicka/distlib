# iroh-blobs 0.103.1, patched

The crates.io release, with its `[[example]]` and `[[test]]` targets removed from
`Cargo.toml`. Everything else is upstream, except one change in `src/store/fs/meta.rs`,
marked `distlib patch`.

**redb's page cache is capped at 64 MiB.** Upstream opens the store's metadata database
with redb's default cache of 1 GiB, and gives its caller no way to change it. The cache
fills as reads reach more of the database. On a 3-member group restarted on 100k items, a
node used 812–1,436 MiB at 5 minutes with upstream's caches here and in iroh-docs, and
305–335 MiB with both at 64 MiB; reads were no slower (a deep page of `library.list` in
473 ms, against 654).

To drop the patch: remove the `[patch.crates-io]` entry and this directory, once an
iroh-blobs release lets its caller size the cache.
