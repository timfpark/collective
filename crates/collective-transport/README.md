# collective-transport

- **Kind:** `contract`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-runtime`

## Responsibility

`collective-transport` defines the runtime-neutral peer networking contracts
shared by `collective-host` and `collective-sim`. It routes bounded requests
and chunked byte streams according to host policy, checks owner-signed
contact changes separately from configured routes, checks injected proofs
and admission for scoped connections, and provides an in-memory transport
for tests
([ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0021](../../docs/adrs/0021-scoped-peer-identities.md)).

- [Using peer transports](./docs/external/README.md)
- [Module layout and implementation invariants](./docs/internal/README.md)
