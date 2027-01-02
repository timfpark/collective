---
title: Local storage, crash consistency and the engine test
description: What a local save must survive and how to compare three embedded stores before choosing one.
author: Collective contributors
ms.date: 2026-12-29
ms.topic: reference
keywords:
  - adr
  - storage
  - recovery
  - local editions
estimated_reading_time: 15
subsystems:
  - Storage
  - Versioning
---

## Decision summary

Status: Accepted; amended 2026-12-29 by
[ADR 0030](./0030-provisional-macos-storage-trial-and-no-winner-stop.md)
and [ADR 0031](./0031-select-sqlite-wal-for-local-storage.md);
amended 2026-12-29 by [ADR 0033](./0033-public-releases-and-local-history.md);
amended 2027-01-01 by [ADR 0050](./0050-resuming-local-saves.md) (proposed)

**Say "saved on this computer" only when the edition can be reopened
offline after a crash.** The bytes, the pin that keeps them and the entry
in the folder's history must survive together. An interrupted save leaves
the previous edition or the complete new one, never half of each. If
recovery cannot tell which, stop writes rather than guess.

**Protect the whole account store, even for public files.** Use one
local owner at a time. The `collective` executable needs no database
server, background service, network or cloud account. Saving neither
shares the edition nor confirms a second copy.

**Scope.** [Topic 005](https://github.com/timfpark/collective/issues/334)
defines the persistence contract and the [test for choosing an engine](#evaluation).
It selects no engine, key provider, cryptography or stored format.
It changes neither the user's ordinary files nor
[ADR 0019's disposable preview](./0019-cli-sessions-and-hosting-consent.md#a-narrow-draft-exception).
The preview stays public, in memory and on explicit same-machine
loopback addresses only. Reject private and Tor-only inputs before dialing.

*Under ADR 0033, publishing a selected edition consumes only the pending
release, not the folder's pending tip or saved base. The same recovery
and flush requirements apply.*

*ADR 0050 proposes applying the same durability rule to a new working
copy. Install the verified history, pins, folder binding and saved base
together before allowing a save. Serialize writes within each store.
Independent copies can save different successors to the same edition.*

## What must survive?

Sam saves a blog post, closes the terminal and opens yesterday's post
on the train. Having the bytes somewhere on disk is not enough. Sam
needs to find the right edition, verify it and read everything it needs
without contacting a peer. Keep three things separate:

| State | Owner and lifetime |
| --- | --- |
| Working files | Sam's editor and ordinary filesystem. Review the folder, but never restore over it during recovery. Unsaved editor buffers are outside this promise. |
| Immutable objects | A content identifier (CID) names the exact encoded bytes. Store one verified copy per CID. A commit links to its data root; it mentions its parent only inside its payload. |
| Mutable account records | Outside the working tree and edition: folder identity, exclusions, edition labels, last saved base, pending tip (newest unpublished local commit), pins, placement, usage and recovery information. A pin protects an object from eviction. |

This is [ADR 0001](./0001-decentralized-local-first-storage.md)'s local
copy and [ADR 0023](./0023-working-folders-and-local-editions.md)'s
single history, not a second versioning system. A pin can precede the
bytes; it is **not** evidence of a complete copy. For an ordinary folder
retain every saved commit and everything it needs until explicitly
released. For a partial holding promise only the verified, retained scope.
Publication can consume the pending tip without erasing the saved base.

## From a memory flush to a disk guarantee

Today [`LocalStore`](../../crates/collective-storage/src/contract.rs),
the [local contract](./0006-transport-independent-service-interfaces.md#local-contracts-vs-peer-transport-contracts),
exposes a **live** view. Object puts and deletes, namespaced metadata
changes and pin changes are visible there before `flush`. Presence is
not durability. `is_object_durable` and `is_metadata_durable` require
matching intact entries in both live and flushed state, not pending
deletions or replacements.

[`MemoryLocalStore`](../../crates/collective-storage/docs/internal/README.md#model-crashes-and-faults)
and [`SimLocalStore`](../../crates/collective-sim/src/store.rs) model a
successful flush by copying the live snapshot to the durable one. In
[ADR 0005's simulation](./0005-deterministic-simulated-network.md#the-host-to-environment-boundary)
an abrupt crash discards unflushed changes; graceful shutdown flushes
first. Neither memory store survives the loss of its process.

The host's [`storage_write_gate`](../../crates/collective-host/docs/internal/host.md)
keeps another task from flushing half a write.
[`Host::commit_edition`](../../crates/collective-host/docs/internal/commit.md)
can flush the commit, pins and pending tip. It cannot lock out another
process or atomically append a folder catalog entry **after** that flush.

Keep [ADR 0007's boundaries](./0007-workspace-layout-and-dependency-rules.md):

- `collective-storage` owns the deterministic contract, accounting,
  errors and memory double. Express any needed batch or recovery outcome
  here without database types or a dependency on `collective-transport`.
  Keep the simulated store in `collective-sim`.
- `collective-host` coordinates retention and writes. Storage and blind
  graph traversal use bare CIDs and visible links, never content keys,
  `ObjectRef` or filesystem schemas. Verify raw bytes against the CID
  **before** storage or parsing. The application validates names, types
  and required links ([ADR 0003](./0003-storage-objects-and-application-entities.md)).
- A future `collective-storage-fs` (`implementation`, `io`) handles
  the engine, disk protection, operating system locks and sync calls.
  `collective-cli` wires it to the host and folder application. No
  implementation depends on a sibling implementation, even in tests.
  Use contract doubles in one crate, `collective-sim-cli` for simulation
  and the non-shipping `collective-parity` binary for cross-adapter checks.

### One owner, including during recovery

Choose the owner once under
[ADR 0019](./0019-cli-sessions-and-hosting-consent.md#which-process-owns-the-work).
An explicitly started foreground `collective host` holds the store;
commands attach over account-private local inter-process communication,
never a peer interface. Otherwise a standalone command opens it for
the operation and closes it before releasing ownership.

Require an exclusive operating system lock on a stable account-private
location, not a working path or a file replaced during compaction.
Acquire before opening or recovering the store. Serialize host startup
with standalone opens. On contention wait a bounded time or report busy;
never break a lock on the strength of a stale process ID. On uncertain
ownership or a lost reply report `UNKNOWN`, not a standalone retry.
After owner death the next holder must recover before use. Refuse stores
on filesystems without the required locking and persistence guarantees.

## One save, one durable outcome

A **generation** is a consistent snapshot of the store, not a new kind
of edition. `LocalStore::flush` must make all preceding object, metadata
and pin mutations durable together, including deletions. Use one
transaction or an equivalent recoverable switch between generations.
Independent flushes followed by best-effort undo cannot do this.
We accept the cost of waiting for disk and serializing writers to
avoid acknowledging a history entry that points to missing bytes.

1. **Check the expected base.** At confirmation recheck the caller's
   folder identity, exclusions and reviewed contents. Under the owner's
   write gate compare the stable folder key, binding revision, last
   saved commit (or none) and pending tip with the reviewed state.
   A competing winner means stop and review again, not merge or overwrite.
   Save only the reviewed bytes; later edits stay pending.
2. **Reserve space and stage the change.** Write verified children before
   parents, then the commit. Keep earlier pins. Include the new pin,
   bare tip under the folder key in `collection.local_commits`, stable
   edition number to commit mapping, saved base, usage and recovery
   outcome in the same logical batch. Bind the outcome to the operation,
   expected base and proposed commit so a lost reply is distinguishable
   from a new request. Never reuse a saved label.
3. **Make the batch recoverable.** Keep the old state intact until the
   engine can recover the entire new one. A database may commit data
   and references in one durable transaction. For separate files,
   finish and sync protected bytes and length, install without replacing
   a good object, then sync affected directories **before** committing
   references. Persist the decision and all logs needed to recover it.
   Sync parent directories for creation, rename (both parents if moved)
   and removal, including new directories and database or journal names.
   Atomic rename alone gives visibility, not persistence.
4. **Acknowledge only after the barrier.** Require successful stable
   storage syncs or documented platform equivalents, including any
   device cache flush. No deferred commit on close. Keep the gate through
   completion or isolation of a failed batch, including cancellation.
   Other readers see one committed generation or wait. No later cache
   write, shutdown or unrelated flush may commit abandoned work.
   For example: `Edition 2 saved on this computer only. 0 other copies
   confirmed.` No peer traffic, donation, publication or new share.
   Restart does not restore sharing consent.

### Crash points and restart

| Last event | Required outcome |
| --- | --- |
| Rejected proposal, failed reservation or known abort before the switch | Old generation. Finish short writes or fail; never install truncated bytes. Discard only this operation's staging. |
| New files synced, no committed references | Old generation. Stray files are charged but invisible, not evidence of a save. |
| Interrupted commit, uncertain flush, cancellation or failed rollback | Report the outcome as unknown. Block further mutations and garbage collection. Recover old or complete new from the durable decision. |
| Barrier complete, even if the caller missed the reply | New generation exactly once. Show the saved number in `history`; do not replay. |
| Interrupted cleanup or compaction | Keep the selected generation. Resume only proven-safe cleanup, even after a second crash. |

Under exclusive ownership, authenticate the store and check its version,
transaction records, lengths and generation ordering. Recover the engine
before serving requests. Use its commit decision, not timestamps or the
newest object found. Validate the catalog, base, tip and pins against
that generation and reconcile usage with the inventory. For an
interrupted save verify the selected edition's entire promised graph
locally before confirming the outcome. Re-establish any uncertain
durability barrier; a read from the operating system cache is not proof.
Recovery must itself be repeatable. Suggest `status` and `history`
before retrying.

Authenticate and CID-check objects on read, including reused data. Report
[local errors](../../crates/collective-storage/src/error.rs) distinctly:
`UnavailableLocally` is not absence from an edition. A broken retained
reference, invalid record or wrong bytes mean damaged local state
(`CorruptLocalData`), not a peer fault. Isolate damage, preserve evidence
and allow only independently verified reads. Never silently fall back
past a possibly acknowledged save, invent an empty catalog or assume
unknown formats are empty. If the result is indeterminate, block writes
and reclamation until explicit recovery. Repair objects only with verified
bytes for the same CID.

### Sam's interrupted third save

Let `P` be the post and `Q` an unchanged photo. Each arrow is a required
link. [Commit parents](./0013-commit-history-edition-chaining-and-mutable-heads.md#parent-pointers-visible-links-garbage-collection-and-history-retention)
do not keep old editions alive.

| Event | What Sam can reopen offline |
| --- | --- |
| Save `C1 -> R1 -> {P1, Q}` | Label 1, pin `C1`, base and pending tip `C1`. |
| Save `C2 -> R2 -> {P2, Q}`, parent `C1` | Labels 1 and 2, both pins, base and tip `C2`. Both posts read the same stored `Q`. |
| Stage `P3`, `R3` and `C3`; crash before the switch | Still 1 and 2. No third label, pin or tip. The working post remains edited. |
| Instead, crash after the third barrier but before the reply | All three labels and pins, base and tip `C3`. A subsequent editor change is still pending. |

After an explicit release of edition 1, `C1`, `R1` and `P1` may be
reclaimed if nothing else needs them. `Q` must survive either outcome.

## Space to finish or recover

Check **both** limits before mutating, with checked integer arithmetic:

- [Logical usage](../../crates/collective-storage/src/budget.rs): live
  and durable totals must each fit `CapacityBudget`. Count distinct raw
  object bytes, namespace, key and value bytes and one record per pin,
  even before arrival. Charge net growth on replacement. Repeating an
  identical verified put or pin adds nothing.
- **Physical space:** within the user's disk ceiling reserve the peak
  additional allocation alongside existing allocations and outstanding
  reservations. Also check actual free space and filesystem quotas.
  Include block rounding, protection overhead, indexes, old and new
  versions, logs, temporary files, compaction, managed backups and space
  for recovery. Do not spend anticipated deletions. Charge leftovers and
  unused database pages until freed; reuse in place needs no new allocation.

Return `CapacityExceeded` without mutation for a budget refusal and
`Pinned` for a protected deletion. A full device or other I/O failure
can still occur mid-write or at sync. Apply the crash rules, not a
promise that a preflight check reserved the disk. Never evict saved
work to make a correction fit.

For [garbage collection](../../crates/collective-host/docs/internal/retire.md)
(GC), durably release a retention claim before destroying its bytes.
Under the write gate mark from **all** remaining pins, tips, history,
placements and other retained roots, respecting explicit partial
boundaries. Protect readers, in-flight writes and recovery candidates.
Follow verified visible links, not payload parents. Missing required data,
corruption, `UnknownChildren` or an unfinished walk blocks sweeping.
Recheck claims before deletion, flush removals and reconcile usage.
Unreferenced staging is not permission to delete shared bytes.

## Protection at the disk boundary

Require an injected host-local protection capability for **every**
durable Collective-managed account store, including public-only use.
The key is independent of [content keys](./0010-read-access-control-key-distribution-and-revocation.md)
and never travels to a peer. Encrypt and authenticate records and blind
lookups and filenames before they reach disk. Cover objects, cached
envelopes, indexes, pins, placements, folder and recovery metadata,
journals, temporary and compaction files and managed backups. No
plaintext option, fallback or silent replacement of a missing key.
If protection is unavailable, locked or wrong, fail closed without
modifying the store and direct the owner to unlock or recover it.

This protects against [offline volume inspection](./0012-threat-model-and-privacy-goals.md#hostcontent-scanner-boundary-versus-compromised-live-endpoints),
not inspection of a running, unlocked process. Sizes and timing may
still be observable. It does not encrypt Sam's source folder, change
CIDs or wire bytes, or make public data private on the network.
[#335](https://github.com/timfpark/collective/issues/335) owns the
at-rest policy and amendment to ADR 0012, established mechanisms, key
creation and custody, operating system and headless unlock, failure
guidance, recovery, rotation, retirement and clearing key material.

## Evaluation

**No measurements or engine adoption here.** Once both this decision
and #335 are accepted, [#340](https://github.com/timfpark/collective/issues/340)
must compare all three embedded layouts on real disks. A single database
simplifies atomicity but may rewrite large values. Separate immutable
files avoid moving those values with the catalog at the cost of many
directory operations and recovery across two stores. Measure rather
than assume which cost dominates.

| Candidate | Required configuration for the trial |
| --- | --- |
| SQLite | Objects and metadata in one database. [Write-ahead log](https://www.sqlite.org/wal.html) (WAL), `synchronous=FULL` and `wal_autocheckpoint=1000` on every connection, `fullfsync=ON` on macOS. |
| redb | Objects and metadata in one database. [`Durability::Immediate`](https://docs.rs/redb/latest/redb/enum.Durability.html) and [two-phase commit](https://docs.rs/redb/latest/redb/struct.WriteTransaction.html#method.set_two_phase_commit) enabled. |
| Content-addressed files plus embedded metadata | One protected file per distinct object under a blinded name. Sync files and directories before the metadata transaction. Use the same SQLite settings for metadata. |

Verify the effective settings and equivalent device syncs for all three.
Match logical flush boundaries, not the number of system calls. No
asynchronous acknowledgements or batching across saves.
Include checkpointing (moving the log into the database), compaction
and all deferred work in the cost of each run.

### Matched disk trials

Freeze the harness revision, release builds, engine versions, settings,
input hashes and reset procedure **before timing**. Use the same local
solid-state drive, CPU, memory, operating system, filesystem, mount
options and starting free space for all candidates on each reference
machine. Report Linux/ext4 and macOS/APFS separately. One writer, one
request at a time. Use identical verification, #335 protection, padding
and lookup rules with independent test keys. Include their actual cost.

For a modest laptop, allow **512 MiB logical**, **1 GiB peak disk**
including temporary space, **64 MiB total engine cache**, **512 MiB
peak resident process memory** and **120 seconds per phase**. These
are trial limits, not new scorecard floors or product defaults. The
largest trace leaves room for a second copy during compaction.

Use generated opaque buffers addressed by their digests, not persisted
draft objects. Run three separate sets of leaves: a blog (256 at 4 KiB),
many small objects (4,096 at 4 KiB) and media (256 at 1 MiB). Group
consecutive leaves 64 at a time under 4 KiB index nodes up to one root.
Use a 1 KiB commit buffer, one pin, a 256-byte catalog entry and a
32-byte tip per save. Keep the expected graph and answers independently
in the harness. Replay these phases in order:

| Phase | Fixed work |
| --- | --- |
| Import | Start empty. Insert children first, retry every fourth leaf unchanged and save edition 1 with one barrier. Close and reopen. |
| Read | Open the first leaf through the catalog, commit and verified path. Read 1,024 uniformly sampled paths, probe 128 absent keys, enumerate keys and read all leaves in order. |
| Edit | Replace leaf zero with fresh bytes 100 times. Rewrite its path and commit, advance the catalog and tip, retain every edition. One barrier per save. |
| Release and GC | Release editions 2 through 100 in one batch. Mark, sweep, flush, checkpoint and compact. Reopen 1 and 101 and check every retained byte, pin, label and charge. |

For each phase after import recreate the same starting state by replay.
**Cold:** fresh process and verified eviction of operating system data
and directory caches; reopening alone is not cold. **Warm:** prime once
with the read trace, untimed, then measure in the same process. Do not
repeat mutations to warm a store. Run **30 matched repetitions** per
case and cache state, seeds 1 through 30 for data and access order.
Cycle through all six candidate orders five times. Keep failures.

Pair each protected run with an **unprotected diagnostic only** to
isolate overhead. Use the same synthetic buffers, operations, barriers,
cache treatment and limits in a separate disposable benchmark directory.
Never open an account store, use user data or persist draft objects.
Clean up even after failure or interruption. Report paired overhead
separately; this control is neither a product mode nor a baseline or
candidate for selection.

### Vetoes before speed

Replay the recovery trace against the contract doubles and disk
candidates. Compare each interrupted disk flush with the allowed
before and after snapshots, not just the final tip. On disk, interrupt
before and after each write, sync, directory change, commit, reply,
recovery step and GC deletion. Inject short and torn writes, lost or
reordered unsynced writes, full disks, sync errors, damaged data and
metadata, and missing or wrong keys. Race two commands from one base,
including through a host. Require exactly one winner in a fault-free
race. Check exact recovered bytes, labels, pins, accounting and errors
after each restart.

Killing a process tests lock release and restart, **not power loss**:
the kernel and device can still finish cached writes. Record actual
barrier ordering, use fault injection below the engine and require
controlled power-loss evidence for each supported storage stack. Limit
claims to filesystems and devices that honor those barriers. A failed
drive still needs another copy.

Inspect protected volumes and filenames during writes, after crashes,
during compaction and in backups. Require zero plaintext or readable
metadata, recognizable Collective framing, raw known CIDs, matching
object or ciphertext hashes or exposed keys. Check that the same data
on two hosts has independent protection. Require independent review
and [ADR 0012's real scanner audit](./0012-threat-model-and-privacy-goals.md#3-simulated-verification-versus-mandatory-independent-security-review)
before deployment; synthetic trials cannot certify privacy.

**Veto on any run:** protection or durability failure, mixed generations,
lost acknowledged data, stale or duplicate save, corrupt acceptance,
pin eviction, budget overrun or unexpected network traffic. Separately
require success at exact fit and safe refusal one byte over, on accounting
overflow or when even temporary space cannot be reserved.

### How to decide

Record elapsed and CPU time, peak memory, allocated and temporary
bytes, device bytes read and written, sync counts and time, restart
time and space actually reclaimed. Report nearest-rank median and
95th percentile (p95) for reads and saves, first verified open and
phase totals separately. Pair by machine, case, cache state and seed.
Show median paired changes, middle half and worst run. Never pool
machines or hide a failure in a percentile.

Rank **only protected runs** that pass safety and resource budgets.
The primary measure is warm blog p95 time from reviewed change to
durable acknowledgement. Against **each** eligible rival on **each**
machine require a median paired reduction of at least **10% and 5 ms**:
a small percentage of an already short wait is not enough. Require a
paired 95% bootstrap interval excluding zero (10,000 resamples, analysis
seed 334) and matching two-sided Wilcoxon signed-rank `p < 0.05`.
Reject a median paired regression over 10% against any eligible rival
in any case's p95 read or save time, cold first open, phase elapsed
time, CPU, peak memory, peak disk or device writes. Disclose smaller
trade-offs.

A sole eligible candidate can qualify on feasibility, not a speed
claim. Missing evidence, no eligible candidate, a tie, conflicting
winners or inconclusive gains mean **no winner**. Do not relax the
barriers or tune on failed trials to break a tie. Require human review
of the measurements and verdict **before implementing a backend**.

### Scorecard evidence

Keep this real-machine comparison beside, not inside,
[ADR 0008's scorecard](./0008-scorecard-for-evaluating-changes.md).
The simulator measures neither disk latency nor power-loss safety.
Run [PR Smoke](../../scorecard/README.md) on every change (5 paired
seeds). Before accepting a measured storage decision require Full ADR
(20 pairs) and protected Holdout (20 disjoint pairs plus fresh unseen
seeds, no tuning). Compare matching revisions of inputs against locked
baselines, `direct` and `tor` separately, plus separate `dual` on Full
and Holdout. Require repeatable traces, all safety invariants on every
seed, active floors including worst-seed bounds and Holdout agreement
with any claimed simulated gains. Never combine dimensions or rebaseline
with the storage change.

Link the Full paired tables, Holdout verdict, trade-offs and sanitized
[non-simulated companion](../../scorecard/records/README.md#companion-reports-and-adr-comparison-snapshots)
(`record_kind: non_simulated_report`) from the measured decision.
Include reproducible settings, hardware, sample and failure counts,
protection overhead, crash evidence and limits of the claims. Keep
multi-process parity and ADR 0008's live calibration checks separate
from offline disk timing. This contract changes no scores or rollout stage.

## Existing work and compatibility

| Issue | Responsibility |
| --- | --- |
| [#345](https://github.com/timfpark/collective/issues/345) | Protected key access and immutable storage on the reviewed engine. [#344](https://github.com/timfpark/collective/issues/344) separately gates the durable public core format. |
| [#346](https://github.com/timfpark/collective/issues/346) | Protected metadata, blinded indexes, pins, usage and capacity enforcement. |
| [#347](https://github.com/timfpark/collective/issues/347) | Real barriers, process serialization and interrupted-write recovery. |
| [#348](https://github.com/timfpark/collective/issues/348) | Contract and crash parity, real-disk artifacts, key separation, corruption and wrong or missing keys. |
| [#349](https://github.com/timfpark/collective/issues/349) | Account-private bindings, stable folder keys and retained edition labels. |
| [#330](https://github.com/timfpark/collective/issues/330) | Coordinate the protected expected-base save across objects, pins, pending tip and catalog. [#358](https://github.com/timfpark/collective/issues/358) and [#359](https://github.com/timfpark/collective/issues/359) check real-process restart, competing and interrupted saves. |

No migration from the preview. Never persist or promote draft identifiers
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).
Require [durable format approval](./0004-implementation-language-and-stored-formats.md#when-a-specification-is-ready-for-durable-data)
for objects, commits and filesystem entities before saving real editions.
Start from original files. Private authoring remains deferred.
