# collective-cli

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** [`collective-object`](../collective-object/README.md);
  on Linux and macOS, [`collective-fs`](../collective-fs/README.md),
  [`collective-host`](../collective-host/README.md),
  [`collective-http`](../collective-http/README.md),
  [`collective-runtime`](../collective-runtime/README.md),
  [`collective-storage`](../collective-storage/README.md),
  [`collective-tokio`](../collective-tokio/README.md) and
  [`collective-transport`](../collective-transport/README.md)

`collective-cli` builds the single user-facing `collective` executable.
It handles help, version and draft public snapshot links. On Linux and
macOS it joins a public snapshot over loopback HTTP, lists verified
directories without fetching file contents, and verifies files either
once from a link or using a joined reader at a prompt or in an explicit
foreground host. Private local control coordinates sessions per
[ADR 0019](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md).
Its internal importer builds a bounded public snapshot of a directory
in memory on those platforms. No command imports files yet; snapshot
serving is not available yet.

- [Local installation, removal and commands](./docs/external/README.md)
- [Entrypoint and implementation invariants](./docs/internal/README.md)
