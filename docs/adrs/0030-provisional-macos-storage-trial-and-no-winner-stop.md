---
title: Provisional macOS/APFS storage trial and no-winner stop
description: Amends ADR 0025 for macOS/APFS-first evaluation and records a measured no-winner stop across SQLite, redb and split files.
author: Collective contributors
ms.date: 2026-12-29
ms.topic: reference
keywords:
  - adr
  - storage
  - trial
  - macos
  - sqlite
  - redb
estimated_reading_time: 10
subsystems:
  - Storage
  - Tooling
  - Scorecard
  - Docs
---

## Decision summary

**Allow macOS/APFS-first provisional storage evaluation while keeping
cross-platform and power-loss checks as pre-release gates.**
`collective-storage-trial analyze --provisional-macos` evaluates a
single macOS/APFS machine using native per-process storage I/O byte
counters (`proc_pid_rusage` / `RUSAGE_INFO_V2`) and complete synthetic
safety trials, deferring Linux/ext4, physical power-loss hardware
testing and future Windows/NTFS validation to follow-up gates. The
default `analyze` command stays strict (both Linux/ext4 and macOS/APFS
plus `hardware_power_loss_tested: true`).

**Record an explicit `no_winner` stop for [#340](https://github.com/timfpark/collective/issues/340)
and keep `#345` onward on hold.** On the frozen macOS/APFS trial
(`7581695`), all three candidates (SQLite WAL, redb, and split files
with SQLite metadata) passed 100% of synthetic safety and warm resource
checks with zero failures. Neither the official provisional verdict
(`no_winner` / `missing_evidence`, because elevated `/usr/sbin/purge`
cold-cache runs and kernel `fs_usage` barrier traces were not run
without root) nor the complete 30-seed warm paired analysis
(`no_winner` / `inconclusive_gain`) selects a winner under
[ADR 0025](./0025-local-storage-and-crash-consistency.md#how-to-decide).

**No production backend or default changes.** Do not implement
`collective-storage-fs` against a guessed engine, relax durability
barriers or retune candidates on failed trials. Implementing `#345`–`#348`
requires a human decision after reviewing these measurements: either
complete the elevated cold-cache and Linux/ext4 runs, or adopt a narrow
follow-up ADR choosing an engine by explicit trade-off priorities rather
than zero-regression dominance.

Status: Accepted; amends
[ADR 0025](./0025-local-storage-and-crash-consistency.md); amended
2026-12-29 by
[ADR 0031](./0031-select-sqlite-wal-for-local-storage.md)

## Why amend ADR 0025 before executing `#340`?

[ADR 0025](./0025-local-storage-and-crash-consistency.md#evaluation)
required matched trials on both Linux/ext4 and macOS/APFS reference
hardware plus controlled physical power-loss evidence before any engine
decision. Two practical blockers surfaced when executing `#340` on
macOS-only hardware:

1. **Missing macOS process I/O counters:**
   `crates/collective-storage-trial` previously returned `null` for
   `device_read_bytes` and `device_write_bytes` on macOS, which blocked
   any competitive `Verdict::Speed` result whenever two or more
   candidates survived safety screening. Adding a small `swift-bridge`
   wrapper around Darwin `proc_pid_rusage(RUSAGE_INFO_V2)` provides
   exact per-process APFS `ri_diskio_bytesread` and
   `ri_diskio_byteswritten` deltas without `unsafe` Rust code or new
   external dependencies.
2. **Mac-only reference hardware:** Only a macOS/APFS reference host was
   available to run `#340`. Amending ADR 0025 to permit a provisional
   macOS/APFS-first gate lets contributors collect real disk evidence
   without silently waiving criteria, while keeping Linux/ext4 and
   physical power-loss verification mandatory before any cross-platform
   release claim. Windows/NTFS remains outside ADR 0025 and
   [ADR 0026](./0026-local-store-protection.md) until Windows key custody
   and filesystem locks are specified.

## Frozen macOS/APFS trial results

All measurements ran on the frozen release binary from commit
`7581695239753b807a83f9d3ea39fd25ea6824d1` (rustc `1.100.0`, SQLite
`3.55.0` via rusqlite `0.44.0`, redb `2.6.4`, libsodium `1.0.23`) on an
18-core `aarch64` macOS `25.6.0` host (128 GiB RAM, 4 TB internal APFS
SSD, 1.32 TiB free at start, 4 KiB blocks). The complete sanitized
companion record lives in
[`adr-0030-storage-trial-macos.json`](../../scorecard/records/adr-0030-storage-trial-macos.json).

### Safety veto suite

`collective-storage-trial safety 1` passed with **zero failures** across
all three candidates (`complete: true`, `failures: []`,
`hardware_power_loss_tested: false`):

| Candidate | Injection boundary | Flush cuts | Recovery cuts | Cold-image scans | Fault & race cases | Failures |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `sqlite` | `sqlite_wal_frame_and_page_image_vfs_proxy` | 116 | 62 | 117 | 297 | 0 |
| `redb` | `redb_storage_backend` | 280 | 88 | 215 | 53 | 0 |
| `files` | `file_io_and_sqlite_wal_frame_and_page_image_vfs_proxy` | 162 | 102 | 176 | 209 | 0 |

Because all three candidates passed safety and every warm resource
limit, all three remain eligible (`not_vetoed: ["sqlite", "redb",
"files"]`); no sole-eligible feasibility verdict applies.

### Primary warm `blog` p95 save time (30 matched seeds)

Across seeds `1..=30` (360 warm blocks, 2,160 engine executions, zero
failures):

| Candidate | Protected p95 median [p25, p75] | Protected p50 median | Worst seed p95 | Protection overhead (p95) | Median `device_write_bytes` | Median `peak_disk_bytes` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `sqlite` | 10.69 ms [10.14, 11.93] | 5.85 ms | 14.20 ms | +14.0% | 23.95 MiB | 7.36 MiB |
| `redb` | 13.80 ms [11.91, 14.85] | 9.97 ms | 16.12 ms | +13.4% | 42.12 MiB | 8.57 MiB |
| `files` | 28.89 ms [27.77, 30.07] | 23.81 ms | 33.13 ms | +6.2% | 15.09 MiB | 9.48 MiB |

Exact paired comparisons from the frozen `stats::primary` analyzer
(`ChaCha20Rng` seed 334, 10,000 bootstrap resamples, exact two-sided
Wilcoxon signed-rank test):

| Pair (candidate vs rival) | Median paired reduction | 95% bootstrap CI | Exact Wilcoxon `p` | Clears `>=10%` and `>=5 ms`? | Warm `>10%` guarded regressions |
| --- | ---: | ---: | ---: | :---: | ---: |
| `sqlite` vs `redb` | +2.23 ms (+15.91%) | [+1.38, +2.89] ms | `1.061e-05` | No (`< 5 ms`) | 20 |
| `sqlite` vs `files` | +17.76 ms (+62.47%) | [+17.46, +18.75] ms | `1.863e-09` | Yes | 31 |
| `redb` vs `sqlite` | -2.26 ms (-22.80%) | [-3.03, -1.51] ms | `1.061e-05` | No | 26 |
| `redb` vs `files` | +15.82 ms (+53.64%) | [+14.47, +16.28] ms | `1.863e-09` | Yes | 27 |
| `files` vs `sqlite` | -17.91 ms (-170.67%) | [-19.22, -17.46] ms | `1.863e-09` | No | 29 |
| `files` vs `redb` | -15.89 ms (-121.12%) | [-16.35, -14.78] ms | `1.863e-09` | No | 27 |

### Structural trade-offs across all 12 warm conditions

Even setting aside the 5 ms primary gap between `sqlite` and `redb`,
each layout exhibits genuine architectural regressions exceeding 10% on
guarded warm metrics against its rivals:

- **`sqlite` (WAL, `synchronous=FULL`, `fullfsync=ON`):** Fastest warm
  blog saves (10.69 ms p95), fastest small-object imports (332 ms,
  6 syncs) and strong space reclamation on GC (115.5 MiB reclaimed on
  `media/release_gc`). Trades off slower large-blob reads (`media/read`
  p95 11.29 ms vs 7.23 ms for `redb` and 7.40 ms for `files`, +51–57%),
  slower `media/edit` p95 (+31.4% vs `redb`), and higher write
  amplification than split files (`media/import` peak disk and writes
  +109%, `media/edit` writes +132%).
- **`redb` (`Durability::Immediate`, two-phase commit):** Fastest reads
  across all three workloads (`blog` 0.25 ms, `small` 0.25 ms, `media`
  7.23 ms p95) and fastest `media/edit` p95 (20.01 ms). Trades off near
  2x peak disk footprint on `media` (716.5–717.5 MiB vs 374.1 MiB for
  `sqlite`, +92%), **0.0 MiB reclaimed** on `media/release_gc` and
  `small/release_gc` (compared with 115.5 MiB / 7.2 MiB for `sqlite`
  and 105.9 MiB / 8.7 MiB for `files`), +75.7% higher `blog/edit`
  device writes than `sqlite`, and +31–101% higher RSS on `blog`/`small`.
- **`files` (blinded object files plus SQLite WAL metadata):** Lowest
  peak RSS across all workloads (379–387 MiB on `media`, 43–48 MiB on
  `small`), lowest `media` disk footprint (257 MiB on import) and lowest
  write amplification (`media/edit` 114.8 MiB vs 266.8 MiB for `sqlite`
  and 245.8 MiB for `redb`). Trades off severe sync-bound latency on
  small objects (`small/import` 19.34 s with 4,169 syncs vs 0.33 s and
  6 syncs for `sqlite`, +5,692%; `blog/import` +2,596%; `blog/edit` p95
  save 28.89 ms, +166.5% vs `sqlite`).

Adding cold-cache runs can only add guarded regression checks; it cannot
convert a failed warm primary threshold (`+2.23 ms < 5 ms`) or 20–31
existing warm regressions into a speed winner under ADR 0025.

## ADR 0008 scorecard verification

No simulation, protocol, scenario, profile, threshold or baseline files
were modified. Against the locked Stage 2 baselines on commit `7581695`:

- **PR Smoke** (`pr-smoke-v1`, seeds `1000..=1004`, `direct` and `tor`):
  **PASS** (38 metric rows, all safety and duplicate-seed checks pass).
- **Full ADR** (`full-adr-v1`, seeds `10000..=10019`, `direct`, `tor`
  and `dual`): **PASS** (219 metric rows, all safety and duplicate-seed
  checks pass).
- **Locked Holdout** (`holdout-v1`, seeds `90000..=90019`, `direct`,
  `tor` and `dual`): **PASS** (132 metric rows, all safety and
  duplicate-seed checks pass).
- **Fresh Unseen Holdout** (`holdout-unseen-issue-340`, seeds
  `91000..=91019`, 5 scenarios x 3 profiles): **PASS** (0 corrupt
  accepts, 0 pinned evictions, 0 budget violations, 20/20 duplicate-seed
  trace checks pass on every scenario/profile pair).

## Limitations and deferred gates

1. **Unprivileged session (no elevated cold-cache or kernel trace):**
   macOS system-wide cache eviction (`/usr/sbin/purge`) and kernel
   `F_FULLFSYNC` tracing (`fs_usage`) require elevated privileges that
   were not granted during this unattended run (`cold_blocks_completed =
   0`). `collective-storage-trial analyze --provisional-macos` therefore
   records `missing_evidence` as its official verdict.
2. **Linux/ext4 deferred:** Matched Linux/ext4 trials are tracked as a
   follow-up cross-platform validation gate before release.
3. **Physical power loss deferred:** `hardware_power_loss_tested` is
   `false` for all three candidates; synthetic VFS/file fault injection
   and `SIGKILL` tests verify lock release and restart recovery, not
   hardware power cuts.
4. **Windows/NTFS deferred:** Windows remains out of scope until its
   key-custody and filesystem-locking contracts are specified.

## Next step for human review

Because ADR 0025's zero-regression dominance rule cannot distinguish
three safe embedded engines with genuine orthogonal trade-offs (SQLite
WAL's balanced latency/GC reclamation, redb's read speed vs 2x disk and
zero media compaction reclamation, and split files' low write
amplification vs 58x slower small-object imports), `#345`–`#348` remain
on hold pending human review. To unblock implementation, a human should
either authorize elevated cold-cache plus Linux/ext4 runs first, or
approve a narrow follow-up selection ADR that weights these measured
trade-offs explicitly.
