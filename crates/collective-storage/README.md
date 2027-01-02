# collective-storage

- **Kind:** `contract`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`

## Responsibility

`collective-storage` defines `LocalStore` for hosts and the simulator, plus
the [account-store protection contract](./docs/external/README.md#protect-and-recover-a-store)
for adapters. Its memory doubles model crashes, key access and recovery
without disk I/O or real encryption. Its helpers check
storage budgets, plan eviction and garbage collection, verify object graphs
and shards, and compare local DAG partitions, edition indexes and routing
hints without contacting peers or using content keys
([ADR 0001](../../docs/adrs/0001-decentralized-local-first-storage.md),
[ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)).

- [Using local storage](./docs/external/README.md)
- [Module layout and implementation invariants](./docs/internal/README.md)
