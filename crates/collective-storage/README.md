# collective-storage

- **Kind:** `contract`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`

## Responsibility

`collective-storage` owns Collective's runtime-neutral local storage contract,
typed local storage error model, pure deterministic capacity-budget and
eviction-planning math, pure link-graph completeness evaluation, blind shard
inventory/structural/edition-coverage verification, and lightweight in-memory
contract test double, as specified in
[ADR 0001](../../docs/adrs/0001-decentralized-local-first-storage.md),
[ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md),
[ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md),
[ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md),
and [ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md).

Core host logic (`collective-host`), the deterministic simulator
(`collective-sim`), and on-disk storage adapters (`collective-storage-fs`) all
meet at these traits and pure domain helpers. `collective-storage` never
imports `collective-transport` (keeping offline local-first reads completely
independent of peer networking) and keys immutable objects strictly by bare
`Cid` without decryption keys or `ObjectRef` capabilities.

## Public boundary

- **Error model (`error`):** `LocalStoreError` (`UnavailableLocally`,
  `CapacityExceeded`, `CorruptLocalData`, `Pinned`, and `Io(String)`) cleanly
  separating locally unretained data from missing collection data, enforcing
  capacity limits, surfacing local integrity failures, and protecting pinned
  objects from eviction.
- **Metadata namespaces (`metadata`):** Validated canonical lowercase ASCII
  `MetadataNamespace` identifiers (`InvalidMetadataNamespace`) and standardized
  constants (`MetadataNamespace::COLLECTION_LOCAL_COMMITS` for ADR 0013 pending
  offline local commit tips) isolating mutable host-local records (pins, shard
  boundaries, placement state, routing records, drafts, pending local commits)
  from immutable content-addressed edition objects.
- **Capacity budget math (`budget`):** Exact integer `u64` accounting via
  `StorageUsage`, `CapacityBudget`, `metadata_entry_bytes`,
  `pin_record_bytes`, `validate_delete_allowed`, `EvictionCandidate`, and
  `EvictionPlan`, enforcing the hard `durable_bytes <= budget` and
  `live_bytes <= budget` invariants (across objects, namespaced metadata, and
  persisted pin records) plus the zero pinned-object eviction invariant
  (`pinned_eviction_count == 0`).
- **Link-graph completeness (`completeness`):** Pure, zero-I/O
  `EnvelopeLookup` trait, `evaluate_completeness`,
  `evaluate_completeness_with_policy`, `inspect_link_graph`,
  `inspect_link_graph_with_policy`, `CompletenessStatus` (`CompleteCopy`,
  `WholeShard { boundaries }`, `Incomplete { missing }`,
  `UnknownChildren { at }`), `LinkGraphReport`, and `CompletenessError`,
  traversing host-visible `ObjectEnvelope` links without decryption keys.
- **Blind shard verification (`shard`):** Separates ADR 0014's first three
  pure and `LocalStore`-read verification claims strictly over bare `Cid`s and
  host-visible `ObjectEnvelope::links` (leaving the fourth claim — durable
  retention across `LocalStore::flush()` — to the host layer):
  - *Inventory completeness (`shard::inventory`):* `RawObjectLookup`,
    `FnRawObjectLookup`, `ShardInventoryStatus`, `ShardInventoryReport`,
    `verify_shard_inventory`, `verify_shard_inventory_with_policy`,
    `verify_shard_inventory_in_store`, and
    `verify_shard_inventory_in_store_with_policy`.
  - *Structural completeness (`shard::structural`):* `ShardStructuralStatus`,
    `ShardStructuralReport`, `verify_shard_structural`,
    `verify_shard_structural_with_policy`, `verify_shard_structural_in_store`,
    `verify_shard_structural_in_store_with_policy`, `verify_shard_link_graph`,
    and `verify_shard_link_graph_with_policy` (requiring a descriptor-bound
    `ShardInventoryReport` so structural completeness always implies verified
    inventory and raw byte lengths), proving induced subgraph acyclicity,
    zero-in-degree antichain `entry_roots`, exact BFS reachability of `M(S)`
    stopping at `stop_boundaries`, and exact external boundary equality.
  - *Header-only edition coverage (`shard::coverage`):*
    `EditionCoverageReport`, `verify_edition_coverage`, and
    `verify_edition_coverage_with_policy`, checking root entry, boundary
    handoff closure (`union(entry_roots) == {R} union union(stop_boundaries)`),
    reachability from `R`, and explicit shard-handoff acyclicity across single-
    and multi-root coverings.
  - *Typed fault classification (`shard::error`):* `ShardVerificationFault`
    (`Local`, `Peer`, `PolicyGap`, `Publisher`), `ShardVerificationError`,
    `EditionCoverageFault` (`PolicyGap`, `CoveringRejected`, `InvalidShard`),
    and `EditionCoverageError`, cleanly separating local gaps/bit-rot
    (`CorruptLocalData`), peer integrity mismatches, host policy/envelope gaps,
    covering-level rejections (leaving valid constituent shards reusable), and
    quarantining individual shard publisher faults.
- **Local storage contract (`contract`):** Object-safe `LocalStore` async trait
  (`Send + Sync`, boxed `Send` futures) separating bare-`Cid` immutable object
  operations (including `is_object_durable` and `object_size`), namespaced
  mutable local metadata (including `is_metadata_durable` and `metadata_size`
  for per-entry crash durability and exact corrupt-entry replacement delta
  accounting), pinning and `storage_usage` accounting hooks, and the explicit
  `flush` durability barrier separating volatile writes from crash-durable
  state.
- **In-memory test double (`memory`):** Deterministic `BTreeMap`-backed
  `MemoryLocalStore` implementing `LocalStore` with volatile-vs.-durable
  snapshots, capacity-budget and pin-protection enforcement, crash simulation
  (`simulate_crash`), and corruption/I/O fault injection for unit testing
  without pulling in `collective-sim`.
