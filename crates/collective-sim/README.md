# collective-sim

- **Kind:** `implementation`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`,
  `collective-storage`, `collective-transport`

## Responsibility

`collective-sim` runs single-threaded discrete-event simulations with virtual
time, seeded per-host randomness, task groups, crash-consistent storage, and
simulated peer transport. It records trace fingerprints and wire traffic for
repeatable comparisons. A scenario can also measure each host's time online,
uploads and storage peaks. An opt-in experiment runs several scoped services,
readers, and publishers on one simulated machine
([ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md),
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md),
and [ADR 0021](../../docs/adrs/0021-scoped-peer-identities.md)).

Under [ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
the simulator depends only on `contract` and `kit` workspace crates, never on
a sibling `implementation` crate.
[`collective-sim-cli`](../collective-sim-cli/README.md) wires it to
`collective-host`.

- [Using the simulator](./docs/external/README.md)
- [Module layout and implementation invariants](./docs/internal/README.md)
