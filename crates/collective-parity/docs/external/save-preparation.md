# Preparing a one-byte edit

How much of yesterday's work does the computer reread before saving
one correction? The [workload](../../tests/storage_parity/process/catalog/scaling.rs)
changes `1890` to `1891` in the same small root. Each edition links to
two 16 KiB leaves: one shared by that folder's editions and one distinct
per edition. Add older editions **behind** the same current tree, or add
unrelated folders with two editions each. The proposed data is identical;
the next number and parent commit reflect the history.

## Reproduce

Use the [storage prerequisites](./storage-parity.md#reproduce-the-report).
No user account, key service or network is involved.

```sh
cargo test --locked --release -q -p collective-parity --test storage_parity \
  process::catalog::scaling:: -- --include-ignored --nocapture --test-threads=1
```

Each trial starts a fresh process without an open store or catalog.
This is a cold **application open**, not an
[OS cold-cache trial](../../../../docs/adrs/0025-local-storage-and-crash-consistency.md#matched-disk-trials).
The harness does not evict system caches.

1. `store` opens protected SQLite with disposable key custody, including
   recovery, inventory verification on both images and disk barriers.
2. `catalog` opens all folders, checks receipts, pins and tips, then
   reads commits and the union of their required data graphs.
3. `prepare` uses the reviewed request on that owner. `full` repeats
   preparation on a new owner at the same checkpoint, forcing the old
   full traversal. The pin and three metadata writes must match exactly.
   Neither call stages or flushes anything.

The catalog calls each hold an uncontended, single-permit owner write
gate. Elapsed time includes acquisition; gate time excludes waiting.
Process startup, fixture writes, proposal encoding and output are untimed.

## Observations

macOS 26.7.4 arm64, local APFS, Rust 1.100.0, SQLite 3.55.0, release
build. Times are medians of five trials in milliseconds. Read counts
must agree across trials. `catalog` and `full` each made the indicated
raw object reads. **Same-owner preparation made zero in every case.**

| Older | Other folders | Store open | Catalog open | Full preparation | Same owner | Objects per walk | Raw bytes per walk |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 517.25 | 5.81 | 5.97 | 4.01 | 4 | 33,078 |
| 8 | 0 | 426.51 | 27.80 | 27.81 | 14.54 | 28 | 166,622 |
| 32 | 0 | 433.83 | 93.41 | 93.10 | 46.98 | 100 | 567,254 |
| 0 | 2 | 378.95 | 20.32 | 19.33 | 11.94 | 18 | 132,620 |
| 0 | 8 | 414.48 | 68.82 | 66.34 | 37.62 | 60 | 431,246 |
| 32 | 8 | 400.70 | 158.95 | 158.86 | 84.64 | 156 | 965,422 |

Detail for 32 older editions and eight unrelated folders, in microseconds
and bytes. Before the change, ordinary preparation on instrumented
`45d8367` also read 156 objects and 13,593,113 SQLite value bytes,
holding the gate for 160,737 microseconds.

| Phase | Elapsed | Gate held | Inventory time | Sealed object rows | Sealed object bytes | All SQLite value bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Store | 400,700 | 0 | 29,858 | 312 | 1,972,652 | 2,112,356 |
| Catalog | 158,949 | 158,948 | 32,789 | 624 | 3,945,304 | 13,593,113 |
| Full | 158,863 | 158,862 | 33,112 | 624 | 3,945,304 | 13,593,113 |
| Prepare | 84,639 | 84,638 | 32,893 | 624 | 3,945,304 | 7,777,339 |

Raw bytes are `get_object` results. Inventory time covers all rows;
sealed object counts cover only object rows in those passes. SQLite
bytes count returned values, including the sealed directory, metadata,
pins and object rows. These measures overlap. They are not physical
I/O counters and exclude file copies, page overhead and OS caching.

## What still scales

The [catalog](../../../collective-working-folder/src/catalog.rs) still
checks every location, receipt, pin and pending tip. SQLite checks the
flat directory on each lookup and scans the entire inventory four times:
once for a clean generation and once per metadata namespace. A future
batch listing could return all three sets of names under one authenticated
inventory check. These timings are diagnostics, not scorecard floors.

The [optional storage check](../../../collective-storage/src/contract.rs)
matches only within one live session. A dirty batch, damage or uncertainty
is an error. An unsupported store, any committed change or a new owner
requires the full walk. Matching sizes or checkpoint numbers cannot prove
continuity across recovery. Any future cross-owner reuse would need a
reviewed contract binding an authenticated inventory to the recovered
decision and a fresh access lease. It cannot replace
[verification of the entire promised graph](../../../../docs/adrs/0025-local-storage-and-crash-consistency.md#crash-points-and-restart)
before reporting an interrupted save as successful.
