# iroh-gossip 0.101.0, patched

The crates.io release, with `[[bin]]`, `[[example]]` and `[[test]]` targets and the
`cdylib` crate type removed from `Cargo.toml`. Everything else is upstream, except two
changes in `src/net.rs` and `src/net/util.rs`, each marked `distlib patch`.

**A gossip connection is closed once neither side sends on it.** Upstream never closed
one: when gossip dropped a peer, the connection stayed open and iroh's keep-alive held it
open indefinitely. HyParView drops and re-dials peers every few seconds (shuffle replies,
evictions from a full active view), so an idle node in a 25-member group held some 500
connections after 25 minutes, and kept gaining more (phase 6's 6f-1 audit).

1. `SendLoop::run` ends when its channel closes. Upstream matched `Some(msg)` and relied
   on `else => break`, which never runs while the `closed` branch is pending.
2. `RecvLoop::run` closes the connection once the send loop has ended, and the remote
   has opened streams and ended every one, with none left waiting to be accepted
   (a stream for another topic can queue behind the last one to end). A connection one side still sends on stays
   open, and so does one the remote has not sent on yet. When two peers dial each other
   at once, each may send on a different connection of the two, and the other side may
   not have opened its stream yet.

Pinned by `distlib-net/tests/gossip.rs`, `a_connection_both_sides_have_left_is_closed`.
The second condition is pinned by `distlib-sync/tests/availability.rs`. Without it,
six of its tests lose their only neighbour.

To drop the patch: remove the `[patch.crates-io]` entry and this directory, once an
iroh-gossip release closes such connections itself (that test says whether it does).
