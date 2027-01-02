# collective-parity

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-host`, `collective-http`,
  `collective-object`, `collective-runtime`, `collective-storage`,
  `collective-tokio`, `collective-transport`; tests and examples also use
  `collective-fs`, `collective-sim` and `collective-storage-fs`.
  The storage tests also use `collective-working-folder`.

## Responsibility

This non-shipping harness checks verified object exchange over loopback
HTTP/1.1. Its filesystem tests compare a deterministic simulation with
standalone `collective` processes reading the same public snapshot.
The harness invokes the CLI instead of depending on its crate
([ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).
Integration tests check [scoped peer authentication](../../docs/adrs/0022-peer-session-authentication.md)
in memory and [HTTP connection reuse and retirement](./docs/external/README.md#scoped-tls-and-http-on-loopback)
over loopback TCP with temporary TLS identities and fixed public test bytes.
The [R1 example](./docs/external/r1.md) rehearses that read in two processes
on one computer. Separate lab commands require a one-use authorization
and both operators to release a Linux-to-Mac connection. The trial remains
blocked. Neither the default harness nor the shipped CLI includes the test
binding or LAN adapter.

The separate [storage check](./docs/external/storage-parity.md) runs one
seeded public workload against protected memory, simulation and disposable
SQLite stores. It checks recovery, protection and space limits without
opening a user account. The tests also interrupt working-folder
registration and reopen retained editions in another process.

The [offline collection test](./docs/external/README.md#public-collection-v1)
verifies synthetic Ed25519 signatures and replays public collection v1
proofs through `collective-object`. A separate
[loopback candidate check](./docs/external/README.md#loopback-binding-candidate)
compares setup bytes offline. Neither adds a command.

- [Running the checks](./docs/external/README.md)
- [Wiring and cleanup](./docs/internal/README.md)
