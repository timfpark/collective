# Retirement and blind garbage collection

In the [retirement module](../../src/retire/mod.rs),
[`retire_roots`](../../src/retire/sweep.rs) holds the storage write gate
through planning, deletion, and flush or rollback. The
[local walks](../../src/retire/walk.rs) never contact peers or follow
payload-only commit parents.

1. Preflight the bounded retirement table in
   [`HostControlState`](../../src/replication/control_state.rs).
   `RetiredRootsFull` fails before storage changes, without evicting earlier
   suppressions.
2. Use the [host-wide mark phase](../../src/retire/mark.rs) shared with
   shard release, admission rollback, and stale replication cleanup.
   The [sweep planner](../../../collective-storage/src/gc.rs) follows pins,
   [pending tips and history pins](../../src/retire/retention.rs), and
   explicit retentions. Missing required objects or unknown children block
   deletion. Unpinned tracked roots may be partial: protect local descendants
   and detached holdings. [Shard inventories, admissions, cache guards](../../src/shard/release.rs),
   and in-flight writes protect exact CIDs, not their descendants.
3. Verify backups before unpinning. Recheck active admissions and cache
   guards in [`begin_object_deletions`](../../src/shard/state.rs). Restore
   deleted objects, metadata, and pins on failure.
4. Only after success may deliberate retirement clear tracking, cancel
   stale work, and suppress peer discovery and announcements. Mere
   unpinning leaves this state alone.
