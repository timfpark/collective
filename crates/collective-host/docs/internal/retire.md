# Retirement and blind garbage collection

In the [retirement module](../../src/retire/mod.rs),
[`retire_roots`](../../src/retire/sweep.rs) holds the storage write gate
through planning, deletion, and flush or rollback. The
[local walks](../../src/retire/walk.rs) never contact peers or follow
payload-only commit parents.

1. Preflight the bounded retirement table in
   [`HostControlState`](../../src/replication.rs). `RetiredRootsFull` fails
   before storage changes, without evicting earlier suppressions.
2. Feed surviving pins, [pending tips and history pins](../../src/retire/retention.rs),
   [shard and cache protections](../../src/shard/release.rs), replication
   holdings, and explicit retentions to the
   [sweep planner](../../../collective-storage/src/gc.rs). Missing required
   objects, unverifiable CIDs, or unknown children block collection. An
   unpinned replication target need not have arrived yet. History pins live
   in `collection.history_pins`, separate from pending commit tips.
3. Verify backups before unpinning. Recheck active admissions and cache
   guards in [`begin_object_deletions`](../../src/shard/state.rs). Restore
   deleted objects, metadata, and pins on failure.
4. Only after success may deliberate retirement clear tracking, cancel
   stale work, and suppress peer discovery and announcements. Mere
   unpinning leaves this state alone.
