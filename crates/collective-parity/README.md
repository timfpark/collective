# collective-parity

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-host`, `collective-http`,
  `collective-object`, `collective-runtime`, `collective-storage`,
  `collective-tokio`, `collective-transport`; tests also use `collective-fs`
  and `collective-sim`

## Responsibility

This non-shipping harness checks verified object exchange over loopback
HTTP/1.1. Its filesystem tests compare a deterministic simulation with
standalone `collective` processes reading the same public snapshot.
The harness invokes the CLI instead of depending on its crate
([ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).

- [Running the checks](./docs/external/README.md)
- [Wiring and cleanup](./docs/internal/README.md)
