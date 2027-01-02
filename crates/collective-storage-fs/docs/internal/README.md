# Account storage internals

## Account store

- [Owner](../../src/objects/mod.rs): Lock the stable account directory
  before inspecting or creating the store. Verify the persisted key on
  first use. The [adapter](../../src/objects/adapter.rs) serializes calls
  without yielding mid-write. Cancellation or an uncertain decision
  fences the handle. `LockedAccount` hands the same lock to creation or
  recovery without a gap. Check cancellation between recovery copy chunks,
  inventory rows and setup stages. Access loss closes the session.
- [SQLite](../../src/objects/database.rs): Open the checked file without
  following links or creating a missing database. Verify the
  [WAL settings](../../../../docs/adrs/0031-select-sqlite-wal-for-local-storage.md)
  on each connection. Keep temporary storage and the WAL index in memory.
  Disable checkpointing on close. Sync the WAL, checkpoint and sync
  `data` before truncating the log. Require Linux `fsync` or macOS
  `F_FULLFSYNC`, including for directory changes.
- [Decision](../../src/objects/decision.rs): Before commit, replace `head`
  with a sealed record of the old and proposed revisions, image lengths
  and inventory digests. After the barrier select only the committed one.
  Each same-directory rename follows a file sync and requires a directory
  sync. The former internal selector-only header is not recovery input.
- [Rotation](../../src/objects/generation.rs): v1 selects `data`. Before
  adding an item, durably seal the intended generation in a v2 header
  still selecting the old image. Copy verified rows one at a time into
  a new tree named by the random selector. Reopen the flushed replacement
  before switching. Only the authenticated header selects a generation;
  SQLite decides revisions within it. Preserve the spare across saves.
  Reopen through the durable decision before cleanup, reauthorize after
  each vault change and clear the spare only after verified removal.
- [Retirement](../../src/objects/retirement.rs): Sync the exclusive
  rename to `retiring` before deleting anything. Refuse unknown files.
  Remove the spare first. Replace the header with a final key receipt
  only after removing all images. With a missing key the receipt permits
  checking absence, never deleting an item. Retry only on fresh consent.
- [Recovery](../../src/objects/recovery.rs): Replay protected `replay` and
  `replay-wal` copies first. Check SQLite's result against `head` and the
  complete inventory. Only then reopen the original, compare it, repeat
  the barriers and finish any pending switch. Scratch names never vote.
  Rolling back the whole account including `head` requires independent
  [freshness evidence](../../../../docs/adrs/0026-local-store-protection.md#losing-a-machine-or-changing-a-key)
  to detect.
- [Checkpoint](../../src/objects/index.rs): The sealed directory binds
  both limits, logical totals and each blinded row's purpose, revision and
  proof. Reopen authenticates every row and recomputes usage. Check exact
  names on lookup and sort opened names in memory. The flat directory and
  individual metadata entries each have a separate 4 MiB bound.
- [Batch](../../src/objects/batch.rs): The live and flushed views share
  unchanged pages. Stage only sealed changes. Pins can precede objects;
  placements and other metadata are opaque. Flush rows, deletions and
  the next checkpoint in one transaction. Dropping the owner never
  publishes pending changes. Give each session and each successful dirty
  flush a fresh `VerifiedGeneration`. Return it only after checking the
  lease, checkpoint, row proofs and absence of staging under the gate.
- [Reclamation](../../src/objects/gc.rs): Walk verified visible links
  with the contract planner. Include both live and durable claims, ask
  the owner to classify opaque metadata, and recheck before deletion.
  Drain incremental vacuum in the removal transaction.
- [Capacity](../../src/objects/capacity.rs): Charge net logical growth.
  [Preflight](../../src/objects/batch.rs) checks the whole proposed
  batch against authenticated rows. Skip identical records and charge
  full sealed lengths for replacements on disk.
  Before staging and again at flush, count existing blocks, including
  leftovers, and reserve for all pending rows, the tree, WAL and a
  recovery copy. Check free space and probe quotas with an unlinked
  allocation. Rotation charges logical bytes once and gives no credit
  for the old image. A later full disk can still abort the transaction.
- [Backup](../../src/objects/backup/mod.rs): Read the [pipe](../../src/objects/backup/pipe.rs)
  straight into locked memory. The [secretstream](../../src/objects/backup/stream.rs)
  binds the original checkpoint, limits, charges, canonical logical
  records and final inventory digest. Verify through EOF before setup
  and again while resealing. Never copy local selectors into active
  custody or send plaintext to SQLite. Flush and reopen before installing
  the first `head` without replacement, then recover through it.
- A restored [inventory](../../src/objects/index.rs) contains a sealed
  pending prefix, outside all mutable namespaces. `ObjectStore::write`
  blocks every ordinary mutation. Only verified reconciliation flushes
  removal of the prefix. The [disk tests](../../src/objects/backup/tests.rs)
  capture the partial export, WAL and candidate header before cleanup.
- [Disk](../../src/objects/tests.rs), [GC](../../src/objects/gc/tests.rs)
  and [fault tests](../../src/objects/fault.rs) use synthetic objects,
  disposable accounts and provider doubles. Child exits leave SQLite
  open and exercise repeated recovery, not a loss of power. Rotation
  tests relay disposable item changes to the surviving parent over a
  private socket and scan cold files before reopening. Kernel and
  device caches can still finish writes. [Physical power cuts and
  independent scanner review](../../../../docs/adrs/0031-select-sqlite-wal-for-local-storage.md)
  remain release gates.

## Parity instrumentation

- [Barrier hooks](../../src/objects/cuts.rs) compile only in tests or
  with `parity-harness`. Record synchronously on the polling thread
  before returning an error or exiting. Only the caller can observe an
  acknowledgement. The feature also reports raw object reads, SQLite
  value lengths and timed inventory passes for the
  [save measurements](../../../collective-parity/docs/external/save-preparation.md).
- [Disposable provider](../../src/objects/parity_harness.rs): Substitute
  one guarded item and scripted access, never `SodiumProtection`. Expose
  fingerprints, not keys, to the scanner. The [offline checks](../../src/objects/parity_harness/offline.rs)
  lock and verify a closed fixture before damaging individual rows.
  Keep engine details here and the oracle in `collective-parity`.
- [Workspace policy](../../../../tools/check-workspace-deps) permits
  only that binary's direct dev-dependency to request the feature.

## Protection primitives

- [Daily keys](../../src/signing.rs): Keep the role with the Ed25519
  seed inside each protected item. Never derive one role from another.
  Use single-part libsodium signing on the [v1 transcripts](../../../../spec/formats/public-collection-v1.md#signatures-and-detached-bytes).
  [Insertion](../../src/objects/mod.rs) holds the account lock but drops
  the generation lease before the vault round trip. Reauthenticate the
  same sealed inventory under a new lease. No provider search by public key.
- [Linux provider](../../src/secret_service/mod.rs): [Check](../../src/secret_service/login.rs)
  the local socket and owner process (strict `/proc/<pid>/exe` inode check
  when readable, or installed enrolled binary plus readable `/proc/<pid>`
  status/cmdline/cgroup checks when `PR_SET_DUMPABLE=0` returns `EACCES`).
  [Pin](../../src/secret_service/bus.rs) the unique bus owner and recheck
  the enrolled collection without a property cache.
  [Item operations](../../src/secret_service/items.rs) use only that
  collection, negotiate a fresh [encrypted transfer](../../src/secret_service/transfer.rs)
  for initial unlock and post-save persistence verification, and use
  lightweight signal + owner/collection/item lock-state checks during
  active storage operations without repeating `GetSecret` or prompting.
  Only a distinct opaque `item` selector can be ignored for storage
  setup. Mixed, partial or duplicate selectors block the operation. See
  [setup](../external/linux.md).
- [macOS provider](../../src/keychain/mod.rs): [Build](../../build.rs)
  the [Swift bridge](../../../../platform/macos/Bridge.swift) into the
  caller, never a helper process. [SecItem](../../../../platform/macos/Keychain.swift)
  checks the signed group and login and forbids prompts. Each recheck
  reads the exact item and compares freshly derived keys in locked memory.
  Only an explicit not-found status establishes absence. Keep probes
  and generation retirement on the original `Collective` service.
- [Keys](../../src/keys.rs): Generate selectors, keys and nonces with the
  OS random source. Derive four role keys using libsodium via `alkali`.
  Provider and resident secrets use locked, non-inherited mappings. Check
  the lock on short-lived sodium buffers too. Wipe before unlocking.
  The lease mutex serializes access with close. An error drops both keys
  and provider access. Callers own returned records, not scratch space.
- [Records](../../src/record.rs): Blind the exact framed name with
  HMAC-SHA-256. An encrypted locator hides kind and sealing revision.
  Bind it and the expected location to the XChaCha20-Poly1305 body.
  Verify raw object bytes before sealing and after opening, without parsing.
- [Checkpoints](../../src/protection.rs): Seal a digest of count, tokens,
  lengths and exact sealed bytes in token order. Batch access checks by
  byte and row count when hashing or listing names. Only the authenticated
  view uses locators to find rows reused from older revisions. Sort opened
  names in memory. A whole consistent rollback needs separate evidence.
- [Paths](../../src/private.rs): Check owner, exact modes, link count,
  mounts and access control lists on open descriptors. Reject inherited
  permissions before creating children. Never reopen via a resolved alias.
  The [location walk](../../src/private/location.rs) keeps the existing
  prefix open across review. Check its identity and volume, create only
  missing components after consent and sync each parent.

The [isolated bus](../../src/secret_service/tests.rs),
[Keychain double](../../src/keychain/tests.rs) and [record tests](../../tests/protection.rs)
use in-memory items. On macOS, the [native tests](../../tests/keychain.rs)
also check real query dictionaries without accessing a user's keys.
The [path tests](../../tests/private.rs) use disposable directories. None
replaces [ADR 0026's release evidence](../../../../docs/adrs/0026-local-store-protection.md#evidence-required-before-release).
