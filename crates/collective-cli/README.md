# collective-cli

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** [`collective-object`](../collective-object/README.md);
  on Linux and macOS, [`collective-fs`](../collective-fs/README.md),
  [`collective-host`](../collective-host/README.md),
  [`collective-runtime`](../collective-runtime/README.md),
  [`collective-storage`](../collective-storage/README.md),
  [`collective-tokio`](../collective-tokio/README.md) and
  [`collective-transport`](../collective-transport/README.md)

`collective-cli` builds the single user-facing `collective` executable.
It handles help, version and draft public snapshot links. On Linux and
macOS it runs an optional foreground host and coordinates standalone
or attached sessions over private local control per
[ADR 0019](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md).
Its internal importer builds a bounded public snapshot of a directory
in memory on those platforms. No command imports files or contacts
peers yet. Only tests supply reader and share operations.

- [Local installation, removal and commands](./docs/external/README.md)
- [Entrypoint and implementation invariants](./docs/internal/README.md)
