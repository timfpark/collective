# collective-cli

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** [`collective-object`](../collective-object/README.md)

`collective-cli` builds the single user-facing `collective` executable.
It encodes and validates draft public snapshot links and suggests safe
local names. Only help and version run successfully. The sessions in
[ADR 0019](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md) are
not implemented.

- [Local installation, removal and commands](./docs/external/README.md)
- [Entrypoint and implementation invariants](./docs/internal/README.md)
