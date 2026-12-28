# collective-storage-trial

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-runtime`

## Responsibility

This non-shipping harness exercises [ADR 0025's storage trial](../../docs/adrs/0025-local-storage-and-crash-consistency.md#evaluation).
It builds synthetic workloads, checks a memory double, schedules matched
runs and evaluates supplied measurements. It cannot open an account store,
run a disk engine, certify recovery or choose a production backend.

- [Commands and evidence](./docs/external/README.md)
- [Modules and invariants](./docs/internal/README.md)
