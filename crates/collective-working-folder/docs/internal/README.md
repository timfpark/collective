# Working-folder internals

The [registry](../../src/lib.rs) keeps live directory handles and reopens
locations without following links. `Directory::location()` is evidence
only while the caller retains the handle. Reject overlapping registrations,
including the account directory, even below exclusions. Check each
component before descent. Files in the tree never configure the registry.
`validate_exclusions` applies the same count, path and conflict checks
before setup and during binding. A provisional review consumes the
catalog with `into_registry`; `register` always reopens the current
catalog under the owner's gate.

- [Records](../../src/catalog/records.rs): Bind an opaque folder key to
  an absolute path, device, inode, creation time and exact exclusions.
  Refuse persistence without a creation time: a live descriptor cannot
  prevent inode reuse after exit. See the [remount checks and proposed
  rebinding policy](./identity.md). The account store seals and blinds
  both keys and values. Use its lock, never a second lock or a sidecar.
  Recovery can decode `BindingRecord` without opening a path. Its
  `check_location` uses the same physical identity checks as full open;
  never build a partial writable catalog from individual successes.
- [Catalog](../../src/catalog.rs): Check the binding revision, saved
  base and [pending tip](../../../collective-storage/src/pending.rs)
  against the ordered receipts. Use `History::revision()` rather than
  inferring it from an edition number. Numbers can skip forward; a receipt
  can't disappear. Each commit has its own pin. Verify its parent
  against the expected base, then walk the union of data graphs using
  only verified visible links.
- `History::propose` carries the open's optional
  [generation identity](../../../collective-storage/src/contract.rs) in
  memory, not in the receipt. Only preparation can reuse verified commits
  and graphs. Reopen locations and recheck exclusions, receipts, pins,
  bases and tips even on a match. `Catalog::open` always walks the graphs.
  See the [read counts](../../../collective-parity/docs/external/save-preparation.md).
- `metadata_retention` uses the same decoders under the store gate.
  Never call back into storage there. The [parity tests](../../../collective-parity/tests/storage_parity/process/catalog.rs)
  bind it to SQLite and interrupt real registrations. The
  [memory tests](../../src/catalog/tests.rs) check uncertain saves,
  stale proposals and inconsistent retained records.
