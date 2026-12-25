# collective-runtime

- **Kind:** `kit`
- **Runtime:** `deterministic`
- **Workspace dependencies:** None

## Responsibility

`collective-runtime` provides clocks, seeded randomness, cancellation, and
bounded concurrency without tying host code to a particular executor. This
lets the deterministic simulator run the same code as a standalone host
([ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).

- [Using the runtime primitives](./docs/external/README.md)
- [Module layout and implementation invariants](./docs/internal/README.md)
