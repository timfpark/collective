# Measuring cold and warm archive reads

Use `one_shot` to answer "How long until I can read the first page?"
Use `after_listing` only if the reader has already browsed to that page.
Run the [public archive cases](./filesystem-corpus.md) from the repository root:

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-experiment \
  --output "$TMPDIR/quick.json"
cargo run --locked --release -q -p collective-sim-cli -- filesystem-experiment \
  --case edits --seeds 1000..=1004 --output "$TMPDIR/edits.json"
```

Omit `--output` for the table alone. `--seeds` selects a subset of those
five seeds. `quick` (default) covers small pages, deep paths, sequential
reads, hits, misses and the first 32 or all names of a catalog. `edits`
includes the first 64 KiB, aligned, boundary-crossing, tail and seeded
random ranges, and a full read of the original 8 MiB file. `parts` tests
repeated data. `million` exceeds the flat directory limit.
The [personal web cases](#personal-web) use the same flat control.
[`sizes`](./filesystem-sizes.md) varies chunk targets and inline cutoffs.
[`trees`](./filesystem-trees.md) compares three file indexes.
[`catalogs`](./filesystem-catalogs.md) tests when a directory needs pages.
[`manifests`](./filesystem-manifests.md) tests when to use an index.
These and [`combined`](#combined-public-tree) report `control` and
`profiles` under each `layouts[]` entry instead of once.
[`parallel`](./filesystem-parallel.md) shares one ordered/anchored
`control` between two request schedules in `arms[]`. [`batch`](./filesystem-batch.md)
adds a third schedule on the same pages.

For FSX-18 use [the adaptive tier driver](./filesystem-adaptive.md).
It keeps these development cases and the FSX-13 commands below separate
from the new five-layout comparison and its protected evidence.

## Pairing the observations

`filesystem_experiment` JSON (schema 1) includes the unchanged `workload`,
`fixture_sha256` and [history checks](./filesystem-corpus.md#comparing-histories).
The history check runs **before** timing. A different root or any different
reachable bytes for the same public tree and policy fail the command.
This is not a candidate for [`compare`](./reports.md).

Match the inputs, selected seeds, cache and retry settings, simulator
version and `link_profile_sha256`. Pair by profile, seed, `target_index`
and `phase`. Never combine direct and simulated Tor. On each `broadband`
profile one publisher holds the verified objects. The reader knows only
that publisher. There is no background traffic. Only the personal web cases,
`combined`, `catalogs`, `manifests`, `parallel` and `batch` inject faults. In `catalogs`
the publisher has only directory metadata.
Each seed runs twice, requiring identical trace fingerprints and results.
Only the first run counts.

Each `profiles.<name>.runs[].operations` sequence visits `workload.requests`
in order. `target_index` names the original request; `request_index`
names the request actually executed. Both are zero-based.

| Phase | Starting cache | Timed operation |
| --- | --- | --- |
| `one_shot` | Empty | Resolve from the trusted root identifier and finish the request. |
| `cold_list` | Empty, different reader and fresh connection state | List the target's parent (root for root requests). |
| `after_listing` | Directory metadata warm | Issue the target request, reusing the browsing session. |
| `repeat` | All required objects retained | Verify the same result again. Any peer traffic fails the run. |

Only a verified directory can prove a miss. A missing proof is `unavailable`.
Unsupported requests and steps blocked by a failed prerequisite keep their
place with a `null` observation, outside the eligible count.

## Reading the costs

Per-seed and profile summaries group attempts by phase and operation.
Nearest-rank p50 and p95 latency use verified successes only. They are
censored below 50% and 95% success respectively, and `null` without
completions. Local verification can take zero virtual time: the simulator
does not model CPU or disk costs. Use the [local benchmark](./filesystem-benchmark.md)
to cross-check the sizing and file index layouts on real hardware.

- `lookup_cids` includes local hits. `requested_cids` includes every
  requested object, including retries. In `batch`, see `calls` for the
  actual grouping. `round_trips` counts completed
  payload replies, even if the reader rejected their bytes.
- `metadata_bytes` counts verified directory and file objects less inline
  content, including local hits. `metadata_reply_bytes` counts actual
  replies for those lookups, including any inline content. A first listing
  page still requires the entire flat directory.
- `costs` charges elapsed time and reader request and reply bytes once,
  including failures and retries. Only complete verified file or range
  reads earn useful bytes. Throughput divides these by elapsed virtual
  seconds. Traffic ratios divide by useful bytes from **remote** reads
  only. No useful bytes or zero elapsed time leaves the corresponding
  rate `null`, not a speed advantage.

## Personal web

The [two-home report](./personal-web-experiment.md#verify-file-access-across-two-homes)
opens a subset of these paths across physical simulator slots. It checks
what survives losing a disk or a home, not just a reader's cache.

For a real application rather than a simulated peer, the
[mount companion](./mount-benchmark.md) exports the same questions,
checks the answers and reports native times separately.

The [compression trial](./compression-experiment.md) preserves these
inputs as size controls and adds separately encoded JPEG, FLAC and
Motion JPEG samples. The media below are random bytes, not media codecs.

Replay generated files in memory, with no live peers or media decoding:

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-experiment \
  --case personal-web --seeds 1000 --output "$TMPDIR/personal-web.json"
```

Use `personal-web-tiny` for the smaller fixture. `filesystem-corpus` with
the same case and no `--seeds` runs just the local checks. Both commands
hash the [logical workload](./filesystem-corpus.md#shared-case-format),
including every size, edit, request, expected answer, fault and
`access_schedule` (cache phases, retries and distributions). Media use
independent streams named by initial path under data seed 205. Request
seed 285 fixes the seeks. The network seed selects a run from the five
paired seeds, not new files or offsets.

| Operation | Tiny | Larger |
| --- | --- | --- |
| Blog | 256-byte post and a 43-byte index | 8 KiB post, same index |
| Album | 33 photos cycling through 256, 512, 1,024 and 2,048 bytes | 256 photos cycling through 16, 32, 64 and 128 KiB |
| Music | 1 MiB + 17 bytes | 8 MiB + 17 bytes |
| Video | 2 MiB, four scattered seeks | 16 MiB, 16 scattered seeks |

Correct one digit of `2025`, prepend a 32-byte heading, undo both
changes and try the reverse edit order. Rename `photo-032.jpg` to
`cover.jpg` and back. Verify the first 32 names, full listing, hit,
proven miss and untouched siblings. Reopen the original post and photo
last. `control.checkpoints[].delta.new_object_bytes` charges each new
raw object once against its parent. The [exact history check](./filesystem-corpus.md#comparing-histories)
must pass before timing. A 257th photo and a separate 256 MiB + 1 byte
video of repeated `Z` need 257 names and 257 parts respectively. Both
are `unsupported`, never smaller successful trials.

Read `music_playback` in consecutive 1 MiB windows through the short
tail. `first_window_ns` measures the first verified window of a whole-file
read, `latency_ns` the entire operation. The separate `music_prefix`
checks the first 64 KiB after adding the video. All video seeks request
64 KiB. Draw one start uniformly within each equal region so the window
fits, then shuffle. Also center a window on each odd MiB boundary.

Two cold attempts withhold the album proof or a named file (`unavailable`,
not `proven_miss`). Two more corrupt the second part of a boundary seek
or drop its first attempt. `failed_object_requests` counts failed calls
and rejected replies. `incomplete_verifications` earn no useful bytes
or latency, but their time and traffic count toward throughput and wire
amplification. Only `timed_successes` supply percentiles. Local-only
successes, including every retained repeat, have zero traffic and `null`
timings. See `unmeasured` for excluded costs. This is not a layout
comparison and does not change the [FSX-13 verdict](../../../../scorecard/records/fsx-13/README.md).

## The town-history page

For the [same 5,120-byte page](./filesystem-read.md), all five `quick`
seeds succeeded on each profile. The browsing sequence has the same
object identifiers and byte counts as the small fixture. Jitter differs
because the archive runs other requests first.

| Phase | Direct p50 / p95 ms | Simulated Tor p50 / p95 ms | Request / reply bytes |
| --- | ---: | ---: | ---: |
| `one_shot` | 91.073 / 94.313 | 1,508.413 / 1,518.093 | 144 / 5,654 |
| `cold_list` | 43.630 / 45.456 | 960.291 / 973.400 | 72 / 399 |
| `after_listing` | 46.992 / 48.176 | 534.039 / 538.519 | 72 / 5,255 |
| `repeat` | 0 / 0 | 0 / 0 | 0 / 0 |

## Combined public tree

Run the local history check or repeat it with five paired Smoke seeds.
Keep the reports temporary. Neither command saves draft objects.

```sh
cargo build --locked --release -p collective-sim-cli
target/release/collective-sim-cli filesystem-corpus \
  --case combined --output "$TMPDIR/combined-edits.json"
target/release/collective-sim-cli filesystem-experiment \
  --case combined --seeds 1000..=1004 --output "$TMPDIR/combined-reads.json"
```

This checks **composition**, not the effect of any one choice or a
production default. `layouts[0]` uses the flat 4 KiB inline, fixed 1 MiB
control. `layouts[1]` uses [ordered directories](./directory-experiment.md)
(32 names per leaf, fanout eight). Empty files through 16,384 bytes use
inline `file` v3. Larger files point directly to an
[anchored index](./filesystem-trees.md) (8–16 at every level) over
[Gear cuts](./filesystem-corpus.md#comparing-content-defined-cuts)
(64 KiB minimum, 256 KiB target, 1 MiB maximum, short tail allowed).
The full versioned identifier is `control.policy`.

Grow and shrink a page by one byte on each side of the cutoff. Insert
64 bytes into `shelf/scan.bin`, rename it, undo each and try both orders.
Reopen the original scan after all edits. Compare each history with a
clean import **within its policy**, including all reachable bytes. The
flat control cannot represent name 257 or part 257 (256 MiB + 17 bytes).
These checkpoints have no control root or timing. Compare the candidate
with the logical answers only. Returning from an unsupported parent
requires a fresh flat import, not a measured edit.

Match `combined.layouts[]` in the local report with `layouts[].control`.
`checkpoints[].delta` counts new objects once against the parent and
retained data by occurrence. `new_metadata_bytes` excludes inline content.
`work` includes repeated encodes. For matched cold paths compare
`costs.directory_requests`, `file_metadata_requests` and `data_requests`
by target, not averages across different supported inputs.

`workload.failure_schedule` withholds the last page of a gap proof and
the named file root, then corrupts the last data reply of a range.
These three separate `one_shot` failures must be `unavailable`,
`unavailable` and `corrupt_rejected`, never absence or partial success.
The independent browsing session gets intact bytes. Every retained
`repeat` must verify without traffic.

## Full and protected runs

For the completed [FSX-13 comparison](../../../../scorecard/records/fsx-13/README.md),
use the recorded revision, not a new protected run. Its externally
supplied unseen seeds are now replay inputs. The single composition
exceeded both small-input limits despite passing the history check.

To collect evidence for a layout decision, freeze the [sizes](./filesystem-sizes.md),
[trees](./filesystem-trees.md), [combined](#combined-public-tree),
[directory](./directory-experiment.md) and
[single-factor shard](./filesystem-shards.md) trials together. This does
not choose a winner or enable sharding. Use a clean, committed checkout
and unused output paths:

```sh
cargo build --locked --release -p collective-sim-cli
target/release/collective-sim-cli filesystem-experiment full \
  --output "$TMPDIR/fs-full.json" --raw-dir "$TMPDIR"
```

Full uses `10000..=10019` with the original data and request seeds
`205` and `285`. Keep the executable and frozen JSON. **Only at a
protected acceptance gate**, have CI supply `new_seeds`: 20 fresh,
distinct comma-separated integers outside the Smoke and Full tuning
ranges and `90000..=90019`. Do not tune against either protected batch.

```sh
target/release/collective-sim-cli filesystem-experiment holdout \
  --frozen-full "$TMPDIR/fs-full.json" --extra-seeds "$new_seeds" \
  --output "$TMPDIR/fs-held.json" --raw-dir "$TMPDIR" --jobs 4
```

- The gate reproduces Full byte for byte before checking the ordinary
  Smoke, Full and Holdout suites against their own floors. `--jobs`
  applies only to those suites, including `dual` where defined.
- `holdout` (`90000..=90019`) and `holdout_unseen` are separate. For
  each network seed `s`, sizes, trees and combined use `2*s` for generated data
  and `2*s+1` for requests. Both must fit in `u64` without reusing an
  earlier corpus draw. Every layout and both broadband profiles share
  the draw. Catalogs, shard fixtures and edit scripts stay fixed.
- Supplemental trials run serially. Allow space for the
  [million-name check](./directory-experiment.md#process-memory):
  **one diagnostic**, on the lowest seed in each batch. No paired
  statistics for it. `--raw-dir` is optional; it saves temporary
  `filesystem-<seed_set_id>-<trial>-<seed>.json` observations, not
  objects. Budget for 181 reports per batch (128 MiB limit per report).
  No file is overwritten. Discard raw reports after inspection.

Match the recorded build, profile hashes and `trials.<name>.runs[]`
inputs. `checkpoints_sha256` and `requests_sha256` hash the corresponding
compact `workload` arrays, including logical digests and expected answers.
`output_sha256` covers the complete canonical raw report, even when not
saved. Check `failures` and `unsupported` before reading timings.

Read `profiles.direct` and `profiles.tor` separately. Each cell uses one
value per network seed, never another pair for a path, edit or replay.
The [paired intervals and signed-rank tests](../internal/scoring.md#compare-paired-seeds)
describe candidate minus control, not a verdict. Missing completions leave
the affected comparison `null`. Keep `--raw-dir` for an evaluation that
needs within-seed p95, individual edit TX or worst-case cold paths.
These cannot be reconstructed from the gate's p50 summaries.
