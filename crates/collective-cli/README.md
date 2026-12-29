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
macOS it lists verified directories without fetching file contents,
verifies files over loopback HTTP — once from a link or using a joined
reader at a prompt or in an explicit foreground host — and can serve one
confirmed directory snapshot. Up to eight outbound-only readers share a
16 MiB cache, separate from the share's in-memory store. `status` reports
both roles. `leave` closes only the named reader and `unserve` withdraws
only the share. Private local control coordinates sessions per
[ADR 0019](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md) and
[ADR 0028](../../docs/adrs/0028-browsing-joined-collections.md).

The [working-folder model](./docs/internal/README.md#working-folders)
checks local bindings, compares a whole folder with a verified local
edition and rechecks the reviewed snapshot. It's read-only and in memory.
No preview command uses it or saves editions.

- [Local installation, removal and commands](./docs/external/README.md)
- [Entrypoint and implementation invariants](./docs/internal/README.md)
