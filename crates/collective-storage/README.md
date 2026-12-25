# collective-storage

- **Kind:** `contract`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`

## Responsibility

`collective-storage` owns Collective's runtime-neutral local storage contract,
typed local storage error model, pure deterministic capacity-budget and
eviction-planning math, pure link-graph completeness evaluation, and
lightweight in-memory contract test double, as specified in
[ADR 0001](../../docs/adrs/0001-decentralized-local-first-storage.md),
[ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md),
[ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md), and
[ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md).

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
- **Local storage contract (`contract`):** Object-safe `LocalStore` async trait
  (`Send + Sync`, boxed `Send` futures) separating bare-`Cid` immutable object
  operations, namespaced mutable local metadata, pinning and `storage_usage`
  accounting hooks, and the explicit `flush` durability barrier separating
  volatile writes from crash-durable state.
- **In-memory test double (`memory`):** Deterministic `BTreeMap`-backed
  `MemoryLocalStore` implementing `LocalStore` with volatile-vs.-durable
  snapshots, capacity-budget and pin-protection enforcement, crash simulation
  (`simulate_crash`), and corruption/I/O fault injection for unit testing
  without pulling in `collective-sim`.
