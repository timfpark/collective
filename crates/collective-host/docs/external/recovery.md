# Optional archival recovery

Keep [full-copy replication](./shard.md) for normal use. For experiments,
[`RecoveryPolicy::tier`](../../src/recovery/mod.rs) selects redundancy
**after** partitioning. Pins stay readable offline. Roots, intermediate
shards, directories and recovery metadata stay whole. An archive can keep
hot copies plus `k` source and `m` parity fragments. A caller can test
policy and envelope-to-commit boundaries in either tier.

1. On a [durable shard holder](./shard.md), call
   [`archive_shard`](../../src/recovery/storage.rs) with the edition CID,
   shard ID and counts. Keep the returned record CID outside the edition.
   This host can generate individual fragments while it holds the shard.
2. Supply the expected IDs, metadata peers and providers by position in
   `RecoverySources`. Use the same [collection pool](./peer.md#living-collections)
   as for objects. In a [`Host::recovery` session](../../src/recovery/fetch.rs),
   `retain` stores the verified inventory and record, optionally with one
   fragment. `read_source` returns a single verified symbol, **not** an
   object. `read_objects` checks every original CID and manifest length.
3. `repair_fragment` rebuilds just one position. `recover_shard` instead
   runs ordinary [shard admission](./shard.md), including the link audit
   and flush. Only the latter can create a complete replica. Inspect
   `telemetry()` even on errors: rejected responses consume intake, not disk.
4. After [retirement](./retire.md) and release of unwanted full copies,
   call [`release_recovery`](../../src/recovery/release.rs) with retired
   edition CIDs and any additional live directory's shard IDs. Repeat after
   removing a pin. This reclaims only local, unreferenced bytes; it cannot
   erase copies elsewhere or revoke knowledge of a previous edition.

The [draft codec](../../../../spec/formats/draft-recovery-v0.md) provides
redundancy, not encryption. No read keys cross this interface.
