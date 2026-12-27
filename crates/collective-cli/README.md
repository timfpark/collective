# collective-cli

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** None

`collective-cli` builds the single user-facing `collective` executable.
This experimental build supports only help and version. On Linux and
macOS it also implements an account-only control channel for the sessions
in [ADR 0019](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md).
Only tests use the channel today. No command starts or attaches to a host.

- [Local installation, removal and commands](./docs/external/README.md)
- [Entrypoint and implementation invariants](./docs/internal/README.md)
