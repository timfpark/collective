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
[`sizes`](./filesystem-sizes.md) varies chunk targets and inline cutoffs.
[`trees`](./filesystem-trees.md) compares three file indexes. Both report
`control` and `profiles` under each `layouts[]` entry instead of once.

## Pairing the observations

`filesystem_experiment` JSON (schema 1) includes the unchanged `workload`,
`fixture_sha256` and [flat control](./filesystem-corpus.md#comparing-histories).
The history check runs **before** timing. A different root or any different
reachable bytes for the same public tree and policy fail the command.
This is not a candidate for [`compare`](./reports.md).

Match the inputs, selected seeds, cache and retry settings, simulator
version and `link_profile_sha256`. Pair by profile, seed, `target_index`
and `phase`. Never combine direct and simulated Tor. On each `broadband`
profile one publisher holds the verified objects. The reader knows only
that publisher. There is no background traffic or scheduled failure.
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
  `GetObject` attempt, including retries. `round_trips` counts completed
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
