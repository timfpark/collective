# collective-storage

- **Kind:** `contract`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`

## Responsibility

`collective-storage` defines the `LocalStore` contract shared by hosts and
the simulator and provides `MemoryLocalStore` for tests. Its helpers check
storage budgets, plan eviction and garbage collection, verify object graphs
and shards, and compare local DAG partitions, edition indexes and routing
hints without contacting peers or using decryption keys
([ADR 0001](../../docs/adrs/0001-decentralized-local-first-storage.md),
[ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)).

- [Using local storage](./docs/external/README.md)
- [Module layout and implementation invariants](./docs/internal/README.md)
