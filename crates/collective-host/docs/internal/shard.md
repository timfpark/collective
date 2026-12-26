# Shard admission, quarantine, and release

The [shard module](../../src/shard/mod.rs) keeps its inventory outside the
edition. Follow [`admission.rs`](../../src/shard/admission.rs) for both
initial admission and repair.

1. Check quarantine and acquire a per-shard slot in
   [`ShardHostState`](../../src/shard/state.rs). Never hold its mutex across
   an await. [`intake.rs`](../../src/shard/intake.rs) verifies the descriptor
   and manifest against format bounds and [local caps](../../src/shard/config.rs).
2. Under the write gate, verify local bytes and reserve missing bytes, net
   repair growth, and net metadata growth. [Fetch](../../src/shard/fetch.rs)
   only missing or corrupt objects. Bound wire bytes and retries separately;
   check each CID before trusting the manifest length.
3. Audit visible links before writing retention and flushing.
   [`metadata.rs`](../../src/shard/metadata.rs) keys `shard.manifest_pages`
   by page CID and `shard.descriptors`, `shard.retained`, and
   `shard.quarantine` by shard ID.

On a [publisher fault](../../src/shard/error.rs), block re-admission in
memory immediately. [`quarantine.rs`](../../src/shard/quarantine.rs) rolls
back uncommitted writes and defers quarantine persistence when space is
reserved. Retry with `flush_pending_quarantines`.

[`release.rs`](../../src/shard/release.rs) preserves shared pages and
objects. Hold the pending deletion guard through flush or rollback so
`reserve_cached_objects` cannot reserve an object being deleted.
