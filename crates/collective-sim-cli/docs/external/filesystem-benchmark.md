# What does a filesystem layout cost on one machine?

Virtual time does not charge for hashing, sorting or disk access. Run
this companion to the [archive](./filesystem-experiment.md) and
[directory](./directory-experiment.md) experiments from the repository
root. Use one release process per layout, with no competing runs. Declare
the actual CPU, RAM, OS and local temporary volume, not a host or user name.

```sh
cargo build --locked --release -p collective-sim-cli
target/release/collective-sim-cli filesystem-benchmark \
  --case sizes --layout fixed-256 --repeats 5 \
  --hardware 'Apple M5 Max 18 cores, 128 GiB, macOS 26.7.4, local APFS' \
  --rustc "$(rustc --version)" --output "$TMPDIR/fixed-256.json"
```

Omit `--output` for JSON on stdout. Use a new filename for each report.
The two descriptions are operator declarations. Keep reports temporary.

**Need cold storage evidence?** Use the [FSX-19 runbook](./filesystem-hardware.md)
for matched `combined` runs on macOS/APFS and Raspberry Pi/Linux.
The ordinary `disk_proxies` below are buffered, even in that mode.
Only the additional probes check for physical reads and a hot repeat.

For `personal-web-tiny` or `personal-web`, see the separate
[compression trial](./compression-experiment.md). Its feature-gated
benchmark measures memory-resident encodes and verified decodes, not
the disk proxies described below.

| `--case` | `--layout` | What changes |
| --- | --- | --- |
| [`sizes`](./filesystem-sizes.md) | `fixed`, `fastcdc-gear` or `rabin64` followed by `-64`, `-256`, `-512` or `-1024` | Target part size in KiB. For inline cutoffs compare `inline-1`, `fixed-1024` (4 KiB) and `inline-16` at fixed 1 MiB cuts. |
| [`trees`](./filesystem-trees.md) | `flat`, `fixed`, `anchored` | File index over identical 64 KiB leaves. |
| [`quick` or `million`](./directory-experiment.md) | `flat`, `ordered`, `prefix`, `adaptive` | Directory layout. Flat cannot represent more than 256 names. |
| [`combined`](./filesystem-adaptive.md) | `flat`, `ordered`, `adaptive` | The flat control, ordered directories with indexed files, or both adaptive policies. |

For FSX-18 run each `combined` layout separately on the same machine.
Match `control_sha256` to the corresponding Smoke `layouts[].control`.
Each read measures the intact local citation, including the paths used
for fault injection on the network. No simulated fault or retrieval
schedule applies here. Use `quick` to isolate directory costs. These
diagnostics never qualify or veto a layout.

`million` needs several GB of memory. Budget for repeated writes too:
three repetitions plus warmup wrote about 1.9 GB per index here, one
anonymous file at a time (at most 257 MiB and 1,100,000 accesses per
sequence). There is no input path, peer, persistent draft or user data.

## Match the simulation before comparing

Match `fixture_sha256`, `policy`, simulator version and each
`simulation_profiles` link hash separately. No link is used. Compare
`results.control_sha256` with the SHA-256 of the matching
`layouts[].control` in `filesystem-experiment`. For directories, match
catalog `id` and `logical_sha256` first, then hash the matching layout's
`history` instead. Use [compact sorted-key JSON](../../src/json.rs)
without a newline. These hashes never include machine observations.

The [history gate](./filesystem-corpus.md#comparing-histories) compares
fresh and incremental histories of the same public image under the same
versioned policy. Require identical filesystem root content identifiers
(CIDs) and **every reachable CID and byte**, including interior nodes.
Do not compare roots across policies or include private ciphertext,
commits or shard coverings. A mismatch is comparison-only, never eligible:
the command fails rather than publishing costs. Unsupported inputs retain
their place without timings. A supported file with an unsupported parent
can be rebuilt but has no incremental edit score.

## Read the observations

- `fixture_setup` covers generation and fingerprinting. `control_setup`
  covers the simulation's local checks. Each operation then has one
  verified warmup and 3 to 9 measured repetitions (default 5). `samples`
  preserve order. Compare minimum, nearest-rank median (`p50`) and maximum.
  Rates use total work divided by total monotonic wall time, not CPU time.
  Zero elapsed time gives no rate.
- On macOS and Linux `cpu_us` counts process user plus system microseconds.
  Very short calls can round to zero. Peak resident set size (RSS) is the
  process high-water mark in bytes, sampled before and after each call.
  It includes setup, retained versions and earlier work. It is **not**
  memory allocated by that call. Other systems report both counters as
  unsupported (`null`).
- `fresh_build` includes encoding and checking the reachable graph.
  Compare with `incremental_edit` on the same file checkpoint. Match
  reads by `target_index` or directory operations by `probe_index`.
  Each starts a fresh reader on resident objects. Timing includes verified
  reads, lookup logging and listing digests. Check answers, paths and
  encoded edit batches outside the clock.
- `original_input_io` reads the actual generated file contents packed in
  path order in 64 KiB blocks. It checks the digest, not OS directory
  traversal. `*_proxy` indexes `disk_proxies`: replay each distinct
  sequence of raw object lengths with **unrelated synthetic bytes**.
  Use lookup order, CID order for distinct reachable or newly added
  objects, and encode order for directory edit batches. Time writes,
  one `sync_all` and readback separately. Verify every readback.
  These are contiguous, buffered accesses after writing, with no cache
  eviction, physical disk throughput estimate or durability claim.
  [Draft objects stay in memory](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md#a-narrow-draft-exception).

## One local observation

Same release command and host as above, Rust 1.100.0 (`0ef1bc386`),
simulator 0.1.0, five repetitions except three for `million`. Fingerprint
prefixes: `sizes` `be370b577dfc`, `trees` `cfac2eeb403a`, `quick`
`870cfc274b5e`, `million` `161f15094a07`, direct `f2574ac3d27e`, simulated
Tor `b8a3115014ba`. Times below are median **CPU microseconds**. MB is
decimal. Process peaks include different supported inputs, not just the
rows shown.

For the original scan, read a seeded random 64 KiB range and the whole
file. Insert 64 bytes (`sizes`) or one leaf (`trees`) near the start.
Compare the edit with rebuilding that result. Gear reduced the insertion
work here but did not improve the random read over fixed 256 KiB cuts.

| Case / layout | Build | Range | Insert (min-max) | Rebuild | Sequential MB/s | Peak MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| sizes fixed-256 | 34384 | 1087 | 52391 (52275-52414) | 34394 | 465.5 | 541 |
| sizes fastcdc-gear-256 | 36370 | 1194 | 13783 (13769-13982) | 36355 | 465.6 | 276 |
| sizes rabin64-256 | 45880 | 746 | 14523 (14480-14535) | 45903 | 465.2 | 238 |
| trees flat | 65910 | 355 | 29126 (28959-29359) | 66566 | 428.2 | 360 |
| trees fixed | 67045 | 301 | 35497 (35352-37862) | 78042 | 423.1 | 538 |
| trees anchored | 65669 | 283 | 29505 (29015-30184) | 65459 | 435.7 | 518 |

Reading the fixed-256 source took 0.265 ms median **wall time**. For
its insertion the 35 new-object lengths totaled 8,392,444 bytes. Proxy
write, sync and read took 0.530, 5.487 and 0.382 ms respectively. Gear's
three lengths totaled 84,147 bytes (0.047, 3.647 and 0.007 ms). On
`page_4097`, `fixed-1024` and `inline-16` used three and two lookups
respectively but their CPU ranges overlapped (11-17 vs 10-12 us).

For a million names the prefix index needed fewer pages for a hit,
but still sorted the whole catalog for the first 32 names.

| Names / layout | Hit | Proven miss | First 32 | List all | Delete | Peak MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 flat | 85 | 84 | 85 | 92 | 162 | 25 |
| 256 ordered | 17 | 16 | 17 | 123 | 224 | 25 |
| 256 prefix | 11 | 13 | 156 | 170 | 300 | 25 |
| Million ordered | 30 | 25 | 31 | 816987 | 1714986 | 2145 |
| Million prefix | 39 | 37 | 1265860 | 1307395 | 2620883 | 1971 |

This is [companion evidence](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md#non-simulated-measures-alongside-simulated-scores),
not a scorecard, threshold or recommendation. The
[FSX-13 evaluation](../../../../scorecard/records/fsx-13/README.md#build-host-companion)
used a separate three-repeat run for experimental eligibility only.
Representative small-machine and cold-storage measurements are still
required for [the human decision](https://github.com/timfpark/collective/issues/218).
