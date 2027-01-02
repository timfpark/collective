---
title: Select SQLite WAL for local storage
description: Selects SQLite WAL as the v1 embedded engine for collective-storage-fs by explicit trade-off weighting and defines when to revisit size-tiered blob spilling.
author: Collective contributors
ms.date: 2026-12-29
ms.topic: reference
keywords:
  - adr
  - storage
  - sqlite
  - wal
  - crash consistency
estimated_reading_time: 8
subsystems:
  - Storage
  - Versioning
  - Docs
---

## Decision summary

**Adopt SQLite in Write-Ahead Log (WAL) mode as the v1 embedded engine
for `collective-storage-fs`.** Configure every connection with
`journal_mode=WAL`, `synchronous=FULL`, `wal_autocheckpoint=1000`, and
`fullfsync=ON` on macOS, with no plaintext temporary or spill files
([ADR 0026](./0026-local-store-protection.md)). This closes
[#340](https://github.com/timfpark/collective/issues/340) and unblocks
`#345`–`#348` and their downstream storage and working-folder work
(`#349`, `#385`, `#384`, `#386`, `#330`).

**Choose by explicit trade-off weighting rather than zero-regression
dominance.** [ADR 0030](./0030-provisional-macos-storage-trial-and-no-winner-stop.md)
showed that all three candidates passed synthetic safety with zero
failures, yet none can clear [ADR 0025](./0025-local-storage-and-crash-consistency.md#how-to-decide)'s
zero-regression speed bar because their costs are orthogonal. For v1,
Collective prioritizes reliable garbage-collection (GC) space
reclamation under strict local budgets, fast interactive saves and
small-object imports, and single-transaction crash-recovery simplicity
over large-blob WAL write amplification.

**Revisit a size-tiered hybrid against real-world workloads.** Do not
add dual-store complexity speculatively in v1. Keep the authenticated
store header versioned and keep engine internals behind
`collective-storage-fs` so a size-tiered hybrid (small objects inline in
SQLite WAL, large blobs in blinded filesystem files) can be measured and
adopted in a future version if real media workloads hit SQLite's large-blob
write amplification, peak import disk footprint, or read latency.

**Keep cross-platform and power-loss gates intact.** Verified cold-cache
runs on macOS/APFS (after resolving the APFS `macos-purge` probe defect
observed below), Linux/ext4 matched trials, controlled physical
power-loss testing, independent [ADR 0012](./0012-threat-model-and-privacy-goals.md)
scanner review, and future Windows/NTFS specification remain mandatory
pre-release gates ([#442](https://github.com/timfpark/collective/issues/442),
[#388](https://github.com/timfpark/collective/issues/388)).

Status: Accepted; amends
[ADR 0025](./0025-local-storage-and-crash-consistency.md) and
[ADR 0030](./0030-provisional-macos-storage-trial-and-no-winner-stop.md)

## Why select by trade-off weighting now?

[ADR 0030](./0030-provisional-macos-storage-trial-and-no-winner-stop.md)
and its companion record
[`adr-0030-storage-trial-macos.json`](../../scorecard/records/adr-0030-storage-trial-macos.json)
measured all three predeclared embedded layouts across 100% of synthetic
safety checks (zero failures) and 30 matched warm repetitions across all
3 workloads and 4 phases (360 blocks, 2,160 runs, zero failures) on
macOS/APFS (`7581695`).

That trial established why ADR 0025's zero-regression rule cannot pick a
winner among these three engines:

- On the primary warm `blog/edit` p95 save metric, `sqlite` (`10.69 ms`)
  beats `redb` (`13.80 ms`) consistently (`+2.23 ms` / `+15.91%`,
  Wilcoxon `p = 1.061e-05`), but misses the `>= 5 ms` practical gap.
- Every eligible candidate incurs **20–31 guarded `>10%` warm
  regressions** against its rivals across read latency, write
  amplification, peak disk, RSS, and small-object sync counts.
- Running additional cold-cache blocks across all three engines can only
  add guarded regression checks; it cannot reverse the `< 5 ms` warm gap
  or erase existing warm regressions.

Continuing to block `#345`–`#348` waiting for zero-regression dominance
would stall durable offline storage without producing new ranking
signal. A deliberate human trade-off decision is the right way to move
forward.

## Measured trade-offs across the three candidates

Protected warm medians from
[`adr-0030-storage-trial-macos.json`](../../scorecard/records/adr-0030-storage-trial-macos.json)
(30 matched seeds on macOS/APFS):

| Workload / metric | `sqlite` (WAL) | `redb` | `files` (all objects as files) |
| --- | ---: | ---: | ---: |
| `blog/edit` save p95 | **10.69 ms** | 13.80 ms | 28.89 ms |
| `blog/import` elapsed (syncs) | **43.4 ms** (6) | 56.7 ms (12) | 1,177.6 ms (269) |
| `small/import` elapsed (syncs) | **332.2 ms** (6) | 351.2 ms (12) | 19,340.4 ms (4,169) |
| `small/edit` save p95 | **15.89 ms** | 15.91 ms | 37.23 ms |
| `small/release_gc` reclaimed | 7.2 MiB | **0.0 MiB** | **8.7 MiB** |
| `media/import` peak disk / writes | 537.8 / 536.8 MiB | 515.0 / 515.3 MiB | **257.3 / 257.2 MiB** |
| `media/edit` save p95 / writes | 26.04 ms / 266.8 MiB | **20.01 ms** / 245.8 MiB | 34.70 ms / **114.8 MiB** |
| `media/read` read p95 | 11.29 ms | **7.23 ms** | 7.40 ms |
| `media/release_gc` reclaimed (writes) | **115.5 MiB** (111.6 MiB) | **0.0 MiB** (65.7 MiB) | 105.9 MiB (**0.6 MiB**) |

### Why SQLite WAL wins for v1

- **Best interactive save and small-object performance:** Fastest on
  `blog/edit` (`10.69 ms` p95), `blog/import` (`43.4 ms`, `6` syncs),
  `small/import` (`332.2 ms`, `6` syncs), `small/edit` (`15.89 ms`
  p95), `blog/release_gc` (`97.4 ms`), and `small/release_gc`
  (`633.8 ms`).
- **Reliable space reclamation on GC:** Reclaimed `115.5 MiB` on
  `media/release_gc`, `7.2 MiB` on `small/release_gc`, and `6.0 MiB` on
  `blog/release_gc`, directly supporting Collective's `CapacityBudget`
  and physical disk ceilings on modest laptops.
- **Simplest crash-recovery model:** Objects, blinded metadata, pins,
  and authenticated checkpoints commit in one SQLite WAL transaction.
  There is no cross-store staging protocol, parent-directory sync per
  object, or orphan-file reconciliation after interrupted saves or GC
  across macOS, Linux, and future Windows.
- **Accepted v1 trade-offs:** SQLite WAL writes large objects twice
  (into the WAL and again during checkpointing), giving ~2x peak disk
  and device writes on bulk 1 MiB imports (`537.8 MiB` vs `257.3 MiB`
  for `files`), higher writes on 100 consecutive 1 MiB edits
  (`266.8 MiB` vs `114.8 MiB`) and compaction (`111.6 MiB`), and slower
  1 MiB overflow-chain reads (`media/read` p95 `11.29 ms` vs
  `7.23–7.40 ms`).

### Why the other two candidates were not chosen for v1

- **`redb`:** Despite leading on warm reads (`0.25 ms` on `blog`/`small`,
  `7.23 ms` on `media`) and `media/edit` p95 (`20.01 ms`), `redb`
  reclaimed **0.0 MiB** on both `media/release_gc` and `small/release_gc`
  and consumed nearly **2x peak disk** on `media` (`716.5–717.5 MiB` vs
  `374.1 MiB` for `sqlite`, `+92%`). An embedded store that cannot
  return freed disk space to the user is a practical disqualifier under
  ADR 0025's local capacity guarantees.
- **`files` (all objects as individual blinded files + SQLite WAL
  metadata):** Despite winning large-blob disk footprint, RSS, and write
  amplification, writing and syncing one file per small object caused
  `small/import` to take **19.34 s with 4,169 syncs** (`+5,692%` vs
  `sqlite`) and pushed `blog/edit` p95 to `28.89 ms` (`+166.5%`), while
  adding dual-store crash-recovery complexity.

## Targeted elevated macOS/APFS verification on SQLite WAL

After merging ADR 0030 (`4b07d36`), we ran a targeted elevated (`sudo`)
check on the same macOS `25.6.0` / APFS host to verify real kernel
barriers and attempt cold-cache spot checks:

1. **Kernel `fs_usage` barrier verification (`blog`, seed 1, `edit`,
   `warm`):** Running `fs_usage -w -f filesys collective-storage-trial`
   confirmed that each SQLite worker arm (both protected and diagnostic
   control) emitted **228 kernel `fcntl(F_FULLFSYNC)` barriers**:
   - `113` `F_FULLFSYNC` calls on `data-wal`
   - `104` `F_FULLFSYNC` calls on the private store directory
   - `7` `F_FULLFSYNC` calls on `data` (checkpoints and close)
   - `4` `F_FULLFSYNC` calls on `data-journal` (initial WAL transition)
   - Per-save ordering was strictly `pwrite` WAL frames to `data-wal`,
     then `fcntl(F_FULLFSYNC)` on `data-wal` (~3.5 ms), then
     `fcntl(F_FULLFSYNC)` on the parent directory (~3.8 ms), with zero
     `fsync`-only commits on `data` or `data-wal`.
2. **Cold-cache spot checks (`blog`, `small`, and `media`, seed 1,
   `read` and `edit`, `cold --cold-cache-cmd macos-purge`):** All six
   elevated runs failed the harness's cache-eviction self-check
   (`cold cache not verified: require a successful eviction and physical
   directory and data reads`). In
   [`cache.rs`](../../crates/collective-storage-trial/src/trial/cache.rs),
   verification requires `getrusage(RUSAGE_SELF).ru_inblock` to
   increment independently on both `symlink_metadata` (directory lookup)
   and a 128 KiB file read after `/usr/sbin/purge` while the parent
   directory handle remains open in the same process. On macOS 25.6
   APFS, that probe does not observe both `ru_inblock` increments. We
   record this failure transparently rather than weakening the probe and
   track fixing and executing APFS cold-cache verification in
   [#442](https://github.com/timfpark/collective/issues/442).

## Revisit trigger: size-tiered hybrid on real workloads

Neither [ADR 0030](./0030-provisional-macos-storage-trial-and-no-winner-stop.md)
nor earlier storage trials tested a **size-tiered hybrid** that keeps
metadata and small objects (commits, index nodes, small leaves) inline
in SQLite WAL while spilling only large blobs above a threshold (for
example `> 64 KiB`) to blinded filesystem files.

From the measured `sqlite` and `files` profiles, a size-tiered hybrid
would likely preserve SQLite's small-object latency while roughly
halving large-media peak disk and write amplification and improving
large-blob read latency. We intentionally defer that layout for v1 to
avoid dual-store crash-recovery complexity across macOS, Linux, and
future Windows before observing real user collections (and because
candidate filesystem chunk sizes in `#217`/`#218` are smaller than the
synthetic 1 MiB `media` leaves).

**Revisit based on real workloads:** Once local persistence ships and
real collections (especially photo, audio, video, or dataset folders)
are measured, re-evaluate adding a versioned external-blob tier to
`collective-storage-fs` via a matched `collective-storage-trial`
comparison and follow-up ADR if any of the following materialize:

1. Bulk media imports or edits run into local disk ceilings because of
   SQLite WAL's ~2x peak disk footprint.
2. SSD write amplification or GC compaction pauses on large media stores
   become user-visible.
3. Large-blob read latency or memory pressure on modest laptops becomes
   a bottleneck compared to direct blinded-file reads.

To keep this path clean, `#345`–`#348` must carry an explicit store
format version in the authenticated store header and keep SQLite details
strictly inside `collective-storage-fs` behind the `LocalStore`
contract.

## Implementation scope and remaining gates

- **Unblocked work (`#345`–`#348` and downstream):** Implement
  `collective-storage-fs` (`kind = "implementation"`, `runtime = "io"`)
  on SQLite WAL with [ADR 0026](./0026-local-store-protection.md)
  per-record protection, authenticated checkpoints, OS key custody,
  exclusive OS file locking, `CapacityBudget` and physical disk
  accounting, real `flush` barriers, and crash-recovery parity.
- **No relaxed barriers or plaintext spills:** Enforce
  `journal_mode=WAL`, `synchronous=FULL`, `wal_autocheckpoint=1000`,
  `fullfsync=ON` on macOS, and prevent SQLite temporary files or
  journals from leaking unencrypted data outside protected records.
- **Pre-release gates remain mandatory:**
  - [#442](https://github.com/timfpark/collective/issues/442): fix and
    run verified macOS/APFS cold-cache checks, execute matched
    Linux/ext4 warm and cold trials, gather controlled physical
    power-loss evidence (`hardware_power_loss_tested: true`), and track
    future Windows/NTFS support separately.
  - [#388](https://github.com/timfpark/collective/issues/388): verify
    real OS key providers, physical power-loss barriers, and the
    independent [ADR 0012](./0012-threat-model-and-privacy-goals.md)
    offline scanner audit before release.
- **Scorecard status:** This decision changes no protocol code, locked
  scenarios, profiles, thresholds, or baselines. The ADR 0008 PR Smoke,
  Full ADR, Locked Holdout, and unseen Holdout passes recorded in
  [ADR 0030](./0030-provisional-macos-storage-trial-and-no-winner-stop.md#adr-0008-scorecard-verification)
  remain unchanged.
