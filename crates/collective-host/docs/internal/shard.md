# Shard admission, replication, and release

The [shard module](../../src/shard/mod.rs) keeps its inventory outside the
edition. [`ShardRuntime`](../../src/shard/state.rs) lets `Host` and
`ShardReplicationEngine` run the exact same [`admission.rs`](../../src/shard/admission.rs)
pipeline for initial admission, seeding, and repair.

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

For the [two-provider experiment](../../src/shard/pipeline.rs), split
one bounded window of pending CIDs between two independent streams.
Poll one frame per peer. Keep the other pull alive across admission
checks. Only removal from the pending set acknowledges progress. Reject
a sibling's pending CID as unsolicited and charge failures to the
stream's peer and its own retry item. Drop failed sources, recheck local
progress and drain the survivor before assigning the remaining holes.
Drop both streams before rollback or flush. See the [pipeline tests](../../tests/shard_admission/pipeline.rs).

On a [publisher fault](../../src/shard/error.rs), block re-admission in
memory immediately. [`quarantine.rs`](../../src/shard/quarantine.rs) rolls
back uncommitted writes and defers quarantine persistence when space is
reserved. Retry with `flush_pending_quarantines`.

[`release.rs`](../../src/shard/release.rs) checks surviving shard inventories
and shared manifest pages. Both release and admission rollback use the
[host-wide mark phase](../../src/retire/mark.rs) under the write gate.
Recheck ownership at rollback, since other operations can retain an object
between fetches. Hold the pending deletion guard through flush or rollback
so `reserve_cached_objects` cannot reserve an object being deleted.

## Shard replication and release suppression

- [`shard_replication/engine.rs`](../../src/shard_replication/engine.rs)
  drives periodic and wakeup-triggered reconciliation behind
  `shard_reconcile_gate`, sharing a per-pass `tainted_peers` set so corrupt
  or malformed peers are excluded for that pass while honest peers serving
  publisher-faulty shards are never penalized. `BuiltShardFetchSource` seeds
  local `BuiltShard` cuts with zero network traffic.
- [`ShardControlState`](../../src/shard_replication/state.rs) (configured by
  [`config.rs`](../../src/shard_replication/config.rs)) never holds its mutex
  across awaits. `ShardTrackGuard` checks tracking generation and
  cancellation before storage writes and flushes so stale work stops after
  deliberate release.
- When `ShardReleaseOptions::untrack_shards` is `true`, `release.rs` records
  released IDs in `ShardControlState`'s bounded `released_shards` set to
  suppress `OP_LIST_SHARDS` and `OP_ANNOUNCE_SHARD` re-admission until
  explicit local opt-in (`track_shard`, `volunteer_shard`, `announce_shard`,
  or `admit_shard`).

## Archival recovery

- [Wire dispatch](../../src/recovery/wire.rs) uses the existing collection
  gate. A source can serve a flushed symbol or regenerate it from verified
  full holdings. [Intake](../../src/recovery/fetch.rs) shares one byte and
  retry budget across record, descriptor, pages and symbols. Prefer local
  symbols, then systematic positions. A faulty external record is not
  proof against its shard; a CID-valid object of the wrong length is.
- [Storage](../../src/recovery/storage.rs) reserves net growth in the
  shard admission pool. Share descriptor and page rows but keep symbols
  outside the object table. Never write `shard.retained` from a fragment
  transaction. Only full recovery goes through `repair_shard`.
- [Release](../../src/recovery/release.rs) checks edition references, pins,
  shard inventories and handoffs under the write gate. Mark pages and
  symbol CIDs across all surviving records before deleting. Equal symbols
  can share a CID even at different positions.
