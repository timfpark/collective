# collective-parity

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-host`, `collective-http`,
  `collective-object`, `collective-runtime`, `collective-storage`,
  `collective-tokio`, `collective-transport`

## Responsibility

This non-shipping harness connects two independent hosts over HTTP/1.1 on
the same machine. It checks that the reader verifies the public object's
exact bytes before caching them. The binary brings the implementations
together without making them depend on each other
([ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).

- [Running the exchange](./docs/external/README.md)
- [Wiring and cleanup](./docs/internal/README.md)
