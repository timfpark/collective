# `collective-storage` internals

## Keep traversal local and blind

Keep [`LocalStore`](../../src/contract.rs) independent of `collective-transport`.
Verify raw bytes against the bare `Cid` before storage or envelope parsing.
Follow only `ObjectEnvelope::links`, never payload references such as commit
parents. Keep mutable records in [metadata namespaces](../../src/metadata.rs)
and report [local failures](../../src/error.rs) without inferring peer state.

- [Generation checks](../../src/contract.rs): Match only clones of the
  same in-memory identity. An adapter opting in must reauthenticate the
  whole inventory and replace the identity on every committed change or
  new session. Neither a checkpoint number nor matching byte totals suffice.
- [`pending`](../../src/pending.rs): Keep the offline tip encoding independent
  of folder registration, published heads and payload schemas. The
  [host](../../../collective-host/src/commit/mod.rs) re-exports this codec.
- [`completeness`](../../src/completeness.rs): Traverse verified envelopes
  breadth-first, skipping declared boundaries before lookup. An unfamiliar
  envelope means `UnknownChildren`, not a leaf.
- [`shard`](../../src/shard/mod.rs): Bind `ShardInventoryReport` to the exact
  descriptor and layout before checking the graph. Rejecting a combination of headers
  does not justify quarantining its valid shards.
- [`gc`](../../src/gc.rs): `GcSweepPlanner` caches envelopes across passes
  but gives each bounded retention its own visited set. A boundary in one
  traversal may be a root in another. Blocked or unfinished traversals leave
  `sweep_cids` empty and put candidates in `uncertain_cids`.

## Compare shard cuts

- [Graph](../../src/partition/graph.rs): Cache only verified lengths and links.
  Recompute incoming links for each edition because edits can create diamonds.
- [Plan](../../src/partition/plan.rs): Skip reusable cuts at their entries,
  fold remaining subtrees bottom-up and pack only exclusive siblings. Large
  shared subtrees get a separate handoff from each parent.
- [Implicit control](../../src/partition/implicit.rs): Walk from entries to
  stops independently of each manifest. Both representations use the same
  [handoff checks](../../src/shard/coverage.rs). See the
  [partition tests](../../tests/partition.rs) for edits and wrapper changes.
- [Edition index](../../src/shard_index/mod.rs): Apply added and removed
  cut IDs to the entry rows. Copy only touched prefix buckets. The optional
  [hints](../../src/shard_index/hints.rs) use all owned CIDs, including
  overlaps, but never feed back into the partition or its descriptors.

## Account for capacity and pins

Use checked `u64` arithmetic in [`budget`](../../src/budget.rs) to enforce
both `durable_bytes <= budget` and `live_bytes <= budget`. Count raw object
bytes, namespaced metadata, and one `pin_record_bytes` charge per pinned CID,
even before the object arrives. Check net growth before mutating the store.
Skip pins in eviction plans and call `validate_delete_allowed` before deletion
(`pinned_eviction_count == 0`).

## Model crashes and faults

The [provider contract](../../src/protection/mod.rs) separates new-account
checks, rotation and explicit restore. Keep backup pipes, archive bytes,
OS credentials and the authenticated write block in the
[disk adapter](../../../collective-storage-fs/docs/internal/README.md).

[`MemoryLocalStore`](../../src/memory.rs) guards `live` and `durable` snapshots
with one mutex. Each `StoreSnapshot` uses `BTreeMap` and `BTreeSet` for
deterministic enumeration.

- Writes change `live`. A successful `flush` copies `live` to `durable`;
  `simulate_crash` restores `live` from `durable`, including metadata and pins.
- Corruption hooks affect each snapshot containing the entry. In contrast,
  `inject_next_io_error` queues a one-shot failure. The next polled operation
  takes the oldest failure before mutating the store.

The [protected test owner](../../src/memory/protected.rs) uses the same mutex
and logical accounting. Use the owner's fixed CID policy for puts, reads,
durability checks and verification on recovery or rotation. It checks
the sealed inventory against `durable`
before each operation and checks for name collisions in both snapshots.
Only this opt-in path scans the full inventory. The
[scripted provider](../../src/protection/scripted.rs) matches opaque tickets
against an in-memory table, not a cipher. Losing access invalidates issued
capabilities even if the provider unlocks again.

An interrupted flush leaves one whole snapshot selected. Rotation first
flushes a replacement, then switches the selected generation. Reopen that
generation before retiring the other one. A crash or failed verification
must not clear `OutcomeUnknown`. See the [fault cuts](../../tests/protection.rs)
and [simulator parity trace](../../../collective-sim/tests/deterministic_sim.rs).

See the [storage](../../tests/storage_contracts.rs),
[shard](../../tests/shard_contracts.rs), and [GC](../../tests/gc_contracts.rs)
contract tests for edge cases.
