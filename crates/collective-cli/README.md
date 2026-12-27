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
macOS it verifies a public root directory and can serve one confirmed
directory snapshot over loopback HTTP. The outbound-only reader and
the share have separate in-memory stores, whether standalone or owned
by an explicit foreground host. Private local control coordinates sessions per
[ADR 0019](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md).
Opening files and listing directories are not available yet.

- [Local installation, removal and commands](./docs/external/README.md)
- [Entrypoint and implementation invariants](./docs/internal/README.md)
