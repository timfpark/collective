# collective-working-folder

- **Kind:** `implementation`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-fs`, `collective-object`,
  `collective-runtime`, `collective-storage`

On Linux and macOS, check which working folder encloses the caller and
keep its fixed exclusions, local edition numbers and save outcomes in
the owner's protected account store. No session, network or command
owns this history. See [ADR 0023](../../docs/adrs/0023-working-folders-and-local-editions.md)
and [ADR 0025](../../docs/adrs/0025-local-storage-and-crash-consistency.md).

- [Using the catalog](./docs/external/README.md)
- [Module layout and invariants](./docs/internal/README.md)
