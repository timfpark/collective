# Check what survives an interrupted save

**Stop working-folder and CLI rollout on any failure or missing disk
evidence.** A memory flush cannot prove a save survived process death.
This [non-shipping example](../../examples/storage_parity.rs) uses only
synthetic public data in new private temporary directories. It accepts
no path, key, account or network input. Never supply a user store.

## Reproduce the report

Use a clean checkout, the [pinned toolchain](../../../../rust-toolchain.toml)
and locked dependencies. On macOS install the Xcode command line tools.
Run as an ordinary user with locked memory available, encrypted or disabled
swap and sleep images, and room for temporary copies. The system temporary
directory must be on writable local APFS with ownership enabled, or a
supported Linux ext-family or Btrfs volume. The adapter checks permissions,
locking, allocation and sync support. No elevated privileges, signed
bundle, vault or running host are needed.

```sh
git rev-parse HEAD
rustc --version
cargo test --locked -p collective-parity --test storage_parity
cargo run --locked --release -q -p collective-parity --example storage_parity
cargo run --locked --release -q -p collective-parity \
  --example storage_parity -- --exhaustive
```

The test runs in `./tools/check` and on
[native macOS](../../../../.github/workflows/macos.yml). It also checks
the [working-folder catalog](../../../collective-working-folder/README.md)
on disk. Two processes contend during registration. Interruptions on
either side of the SQLite commit leave no registration or the complete
one. A child starting inside a subdirectory checks independent numbers
and pending tips for two identical trees. Removing or damaging a retained
label must fail recovery, unlike asking for an unassigned number.

On Linux overlayfs or tmpfs it checks refusal instead of claiming disk
coverage. Neither example mode accepts an unsupported mount. Keep the
process-intensive runs out of routine validation. The default interrupts
every named barrier, including both marker installs. `--exhaustive`
repeats every observed position, including directory syncs, replay and
individual vacuum steps. Both modes confirm five live-child `SIGKILL`s.

Record the revision, toolchain, host OS version, volume and mount options
with the one-line JSON result in the PR. Do not commit captures or
machine-specific output. Require exit zero, `status: passed` and no
`violations`. A mismatch stops the run without a success report.

## Read the evidence

- **One trace, seed 348.** Two saved roots share a child. Change a note,
  delete a cache entry, add a pin, release the old root and reclaim unused
  bytes. Check exact verified bytes, sorted inventories, metadata, pins,
  reachability and live versus flushed usage. Exact fit must work; one
  byte over quota must change nothing. No acknowledged loss, accepted
  corruption, pin eviction or budget violation is allowed.
- **Different failure models.** Both doubles lose their state on process
  exit. A simulated I/O error leaves live edits until a simulated crash.
  Protected memory models lost replies and separate key-generation cuts.
  Only disk exercises real owner exclusion, file allocation, SQLite's
  write-ahead log (WAL), process death and repeated reopen. A failed
  switch can return `OutcomeUnknown`: block writes and collection, then
  authenticate the old or complete new inventory. Never retry on a guess.
- **`cuts` and `scans`.** `positions` counts the recorded execution;
  `exits`, `io` and `full` count exercised interruptions. After a success
  reply only process death applies. Scan full files and names before
  cleanup, including free pages, WAL, marker, replay and temporary files.
  The WAL is the journal for account writes. SQLite keeps temporary work
  and the WAL index in memory. Peak bytes distinguish named allocations
  from those including the unlinked quota reservation. Counts and layouts
  can vary with the filesystem and fresh random keys.
- **Protection.** Independent stores must not share keys, lookup tokens
  or ciphertext. Two processes compete for one lock. Reject seven key
  failure cases and five changes to each object, metadata, pin, index
  and header fixture. A calibrated scanner must find no known payloads,
  identifiers, hashes, framing, notes, paths, pin lists or key material.

The disk adapter uses real libsodium protection with **disposable custody**.
This is a file-image check, not a whole-volume or cold-cache audit. A
complete rollback of the store and header needs separate freshness evidence.
Kernel and device caches survive a killed process. These checks do not
qualify OS key services, physical power loss, rotation, backups, a CLI
cutover or release. The [independent scanner and provider review](../../../../docs/adrs/0026-local-store-protection.md#evidence-required-before-release)
in [#388](https://github.com/timfpark/collective/issues/388) and
[ADR 0031's remaining gates](../../../../docs/adrs/0031-select-sqlite-wal-for-local-storage.md#implementation-scope-and-remaining-gates)
still apply.
