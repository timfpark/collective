# Using `collective-storage`

The [crate root](../../src/lib.rs) re-exports the public API. Follow the
module links to Rust `//!` and `///` comments for exact contracts and errors.

## Store data locally

- [`contract`](../../src/contract.rs): `LocalStore` reads and writes immutable
  bytes by bare content identifier (`Cid`). Object, metadata, and pin changes
  are visible before `flush` makes them crash-durable.
  Check individual entries with `is_object_durable` or `is_metadata_durable`.
  Under the owner's write gate, `verified_generation` requires a clean
  batch. Only matching `Some` results allow reuse of a prior check in the
  same session. The default returns `None` on a clean store.
- [`error`](../../src/error.rs): `LocalStoreError::UnavailableLocally` means
  this host lacks the object, not that the collection does. Handle corruption,
  capacity, pin protection, and I/O failures separately. `Pinned` retains the
  CID for callers but omits it from diagnostic output.
- [`metadata`](../../src/metadata.rs): Use `MetadataNamespace` to isolate
  mutable records such as drafts, collection heads, and history pins from
  immutable edition objects. `list_metadata_keys` lists one namespace at a time.
  The six `COLLECTION_*` constants separate policies, heads, conflict evidence,
  pending commits, local names, and history pins.
- [`pending`](../../src/pending.rs): The [host](../../../collective-host/docs/internal/commit.md)
  and [working-folder catalog](../../../collective-working-folder/docs/external/README.md)
  share the v1 `PendingLocalCommitTip` codec. Store the bare commit CID
  and optional envelope CID under one local key. Callers choose the
  format policy and own the flush.
- [`budget`](../../src/budget.rs): Read `StorageUsage` via `storage_usage`.
  Use `CapacityBudget` to check net growth and plan eviction of unpinned
  objects in caller-supplied priority order.
- [`memory`](../../src/memory.rs): Use `MemoryLocalStore` in tests to simulate
  crashes, corrupt entries, or inject I/O errors without `collective-sim`.

## Protect and recover a store

- [`protection`](../../src/protection/mod.rs): Under exclusive ownership,
  obtain a `StoreProtection` capability from `StoreKeyProvider`, never key
  bytes. Authenticate the selected checkpoint before trusting a record or
  a miss. Check the opened name, then verify object bytes against the CID.
  Neither a sealed record nor a blinded lookup token belongs in `LocalStore`.
  Only `provision_restore` can create an independent generation alongside
  unrelated stores. Unsupported providers refuse. A restored store can
  return `ProtectionError::ReconciliationRequired` for writes while
  continuing to serve local reads.
  Wrap scratch record bytes in `TemporaryValue` to erase the last
  owned copy after a verification pass.
- The [I/O adapter](../../../collective-storage-fs/docs/external/README.md)
  implements `LocalStore` with SQLite WAL and `StoreProtection` with
  libsodium. Keep its key handling, recovery and filesystem access outside
  this deterministic contract.
- [`LocalStoreError`](../../src/error.rs): `Busy` means another owner.
  `Protection` distinguishes lock, denial, cancellation, service loss,
  unsupported setups, missing keys and a store that cannot be authenticated.
  Let the adapter name the required provider. Never initialize on failure.
  A failed record check is `CorruptLocalData`.
  On `OutcomeUnknown`, stop writes, flushes and garbage collection until
  recovery verifies the decision. Do not retry the batch on a guess.
- [Testing](../../tests/protection.rs): Give `ProtectedMemoryStore` a
  [scripted provider](../../src/protection/scripted.rs). `new` uses draft
  CIDs. Choose `with_policy` and `FormatPolicy::DurableOnly` to replay
  [public v1 fixtures](../../../collective-parity/docs/external/storage-parity.md).
  Explicitly `create` once, use `store()` for ordinary calls and
  `recover` after interruption
  or a fresh unlock. The doubles test [ADR 0025](../../../../docs/adrs/0025-local-storage-and-crash-consistency.md)
  and [ADR 0026](../../../../docs/adrs/0026-local-store-protection.md)
  behavior, not real disk durability or confidentiality.

## Inspect retention and plan garbage collection

- [`completeness`](../../src/completeness.rs): Give `evaluate_completeness`
  an `EnvelopeLookup`, a root, and optional boundaries where traversal stops.
  Use `inspect_link_graph` to see which objects are missing or unverifiable.
- [`gc`](../../src/gc.rs): Supply `pinned_cids` and `GcRetention` rules to
  `plan_gc_sweep` or `plan_gc_sweep_in_store`. The latter enumerates the live
  view with `LocalStore::list_object_cids` in canonical order, including
  corrupt entries. Neither deletes objects. Check `can_sweep()` before
  acting on `sweep_cids`.

## Verify shards without keys

The [`shard`](../../src/shard/mod.rs) module separates three checks:

- [Inventory](../../src/shard/inventory.rs): `verify_shard_inventory` checks
  manifest pages and each listed object's CID and raw byte length.
- [Structure](../../src/shard/structural.rs): `verify_shard_structural` also
  checks that visible links yield the declared entry roots and stop boundaries.
- [Edition coverage](../../src/shard/coverage.rs): `verify_edition_coverage`
  checks handoffs between shard headers from the edition root without reading
  manifests or objects.

For inventory and structure, supply a `RawObjectLookup` or use the `_in_store`
variants. [Shard errors](../../src/shard/error.rs) distinguish local, peer,
policy, and publisher faults. None of these checks proves durable retention;
the host must confirm it separately after `flush`.

## Compare local partitions

Use [`partition_dag`](../../src/partition/mod.rs) with a `RawObjectLookup`
and explicit byte limits. `PartitionConfig` selects subtree weight or
content-defined cuts, single roots or sibling packs, shared-subtree overlap
limits and a [manifest layout](../../../collective-object/docs/external/shards.md#local-layout-comparisons).
Pass that layout to the `*_with_layout` inventory, structural and coverage
checks. Ordinary host checks still use the draft layout.

`Partition::repartition` needs bytes only for new CIDs. Start with the data
root, then add each wrapper as a new root to keep its cut separate. The
result identifies reused shards and pairs each manifest with a local
[`ImplicitCut`](../../src/partition/implicit.rs) over the same members.
`implicit_descriptor_bytes` counts just the two framed CID lists per cut.
Neither representation changes default whole-DAG replication.

## Index an edition

Build a [`ShardIndex`](../../src/shard_index/mod.rs) from a verified
partition. Choose a flat entry directory or independently reusable prefix
pages. `advance` takes a new bare root and a lookup for new bytes; retain
the previous snapshot for older citations. Advance from the data root to
each outer wrapper separately. An archival history root is a separate
snapshot, never an implicit traversal of commit parents.

`query` gives exact boundary handoffs and optional
[Bloom or Merkle prefix candidates](../../src/shard_index/hints.rs) inside
cuts. Neither a positive nor a miss proves membership. Authenticate the
indicated blocks, keep other peers eligible and verify the requested CID.
See the [paired simulator commands](../../../collective-sim-cli/docs/external/shard-experiments.md).
