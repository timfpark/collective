# collective-tokio

- **Kind:** `implementation`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-runtime`

## Responsibility

`collective-tokio` gives standalone hosts monotonic time, OS-seeded random
streams, and structured task spawning on a caller-owned Tokio runtime. It
keeps Tokio and OS access out of the shared runtime contracts and host logic
([ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).

- [Using the adapter](./docs/external/README.md)
- [Module layout and implementation invariants](./docs/internal/README.md)
