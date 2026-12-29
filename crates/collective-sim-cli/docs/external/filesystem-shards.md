# What does a filesystem edit cost to preserve?

Reusing file parts locally does not tell a library how much it must
send. A changed directory can move a whole shard to another library.
Run these [filesystem scaling](../../../../docs/adrs/0018-read-only-filesystem.md#evidence-needed-before-scaling)
comparisons from the repository root:

```sh
cargo build --locked --release -p collective-sim-cli
for factor in chunk-target chunker inline-cutoff file-index directory; do
  target/release/collective-sim-cli filesystem-shard-experiment \
    --vary "$factor" --output "$TMPDIR/fs-$factor.json"
done
```

Use `--seeds 1000` for a single pair per network instead of all five
(`1000..=1004`). Omit `--output` for the terminal summary. Keep the
per-seed reports temporary. These are single-factor measurements for
[issue 217](https://github.com/timfpark/collective/issues/217), not a
combined shortlist, a scorecard or a recommendation.
The [Full and protected gate](./filesystem-experiment.md#full-and-protected-runs)
runs all five factors on the same fixed fixtures.

| `--vary` | Control | Candidate | Shared input |
| --- | --- | --- | --- |
| `chunk-target` | Fixed 1 MiB | Fixed 256 KiB | [8 MiB scan](./filesystem-sizes.md) |
| `chunker` | Fixed 256 KiB | [Gear](./filesystem-corpus.md#comparing-content-defined-cuts) at 256 KiB | Same scan |
| `inline-cutoff` | 4 KiB | 16 KiB | 4,096-byte file, fixed 1 MiB cuts |
| `file-index` | Groups of 16 | Anchored groups of 8 to 16 | Same [255-leaf scan](./filesystem-trees.md), 64 KiB per leaf |
| `directory` | Ordered pages | Hash prefixes | [Catalog editors](./directory-experiment.md) on 16 shelves of 64 files |

Overwrite 64 bytes at offset 64, insert the same bytes there, then insert
them again at offset 128. For `file-index`, use whole 64 KiB leaves
instead of 64 bytes. For `directory`, file number `i` (zero-based) holds
`1024 + floor(i / 256)` copies of byte `i mod 256`. Under `library/county`,
use two decimal digits for `shelf-00` through `shelf-15` and three for
`item-000` through `item-063`. Add `added`, rename it to `moved`, then
delete `item-000`, all on the first shelf.

**Before timing**, compare each edited public snapshot with a clean build
of its logical paths, kinds and bytes. Also reach the last edition with
one splice, or by deleting first and adding under the final name. Require
the [same root and exact reachable bytes](./filesystem-corpus.md#comparing-histories),
including every file and directory level, within each versioned policy.
A mismatch is comparison-only, ineligible and stops the command. Never
require equality across policies, private ciphertext, commits or shard
coverings. For example, the ordered addition used 138 shards with prior
cuts and 136 with fresh cuts for **the same citation**.

## Reading a pair

Match `fixture_sha256` (compact sorted-key `workload` JSON), simulator
version, profile hash, seed and edition. `pairs` keeps direct and
simulated Tor separate. Both arms replay from scratch, checking the trace
and observations. Only the first pass counts.

- `workload.filesystem.checkpoints` gives logical bytes written, removed
  and retained, and expected reads. Top-level `control.editions` and
  `candidate.editions` charge each new content identifier (CID) once
  against the immediate parent. New object bytes sum raw data objects,
  inline content, file metadata (including interior nodes) and directory
  metadata. The import starts from empty.
- The [shard control](./shard-experiments.md) uses single-root 32 KiB
  subtree cuts with separate shared branches, explicit manifests and a
  flat external index. `covering` counts new and reused shard IDs and
  distinct manifest pages. Encoded bytes are **not** wire traffic.
- Six broadband hosts have 64 MiB each. Only host 0 starts with the
  pinned original. Hosts 1 to 4 pull full copies. Host 5 reads, never
  serves. Require **three distinct verified, flushed holders per shard
  and per index** across all retained editions, not three whole archives.
  Allow 600 virtual seconds for the initial placement and 120 for each
  edit. Start each edit only from a converged parent. Drop the first
  `GetObject` request of edit three after transmission.
- `bytes_sent_per_edit` counts all honest senders up to the first event
  meeting the target. Include requests, replies, control, retries and
  failures, not a second charge for receiving. No reads share these
  windows. A missed deadline leaves completed cost and time `null`;
  `window.observed` still charges actual traffic. `edit_summary` uses
  nearest-rank percentiles, not a subset of successful edits. `storage`
  counts actual flushed bytes after local deduplication, including pins
  and namespaced metadata.
- `after_edits` reopens every published citation offline. After successful
  edits, remove the publisher and its disk. Freeze `repair` at 165 seconds,
  charge remaining work to `late_repair`, then read the same paths from
  the surviving hosts. `reader` includes failed attempts. `reader_offline`
  repeats successful reads from the flushed cache. Any offline traffic,
  wrong answer, lost pin, budget violation or replay mismatch fails the
  command. Check `completed` and `failed_at` even on exit 0.

## Five-seed observations

The second edit (first insertion or rename), **control / candidate**.
The [FSX-13 verdict](../../../../scorecard/records/fsx-13/README.md#three-flushed-copies-and-publisher-loss)
uses the **second insertion**, `repeat`, for cutter and grouping TX.
TX is transmitted bytes, identical on both profiles across these seeds.
Times are median virtual seconds to three copies, not CPU or disk times.

| Factor | New shards | TX bytes | Direct | Simulated Tor |
| --- | ---: | ---: | ---: | ---: |
| Chunk target | 9 / 33 | 16,788,240 / 16,813,388 | 9.528 / 10.345 | 13.301 / 24.487 |
| Chunker | 33 / 2 | 16,813,388 / 180,752 | 10.345 / 0.588 | 24.487 / 2.134 |
| Inline cutoff | 1 / 1 | 10,498 / 9,998 | 0.624 / 0.479 | 2.996 / 2.128 |
| File index | 1 / 1 | 99,496 / 82,336 | 0.878 / 1.196 | 6.638 / 9.642 |
| Directory | 3 / 4 | 27,640 / 178,866 | 0.568 / 1.594 | 3.214 / 14.429 |

For the chunker pair, the fixed cuts replaced 35 objects including
8,389,693 raw data bytes. Gear replaced three objects including 81,616
raw data bytes. Here is the same insertion by seed, in virtual seconds:

| Seed | Direct fixed / Gear | Simulated Tor fixed / Gear |
| --- | ---: | ---: |
| 1000 | 10.355 / 0.588 | 24.385 / 2.108 |
| 1001 | 10.352 / 0.629 | 24.487 / 2.216 |
| 1002 | 10.238 / 0.610 | 24.105 / 2.134 |
| 1003 | 10.235 / 0.572 | 25.449 / 2.093 |
| 1004 | 10.345 / 0.542 | 24.495 / 2.142 |

The prefix rename wrote **less** directory metadata (4,428 vs 7,242 B)
but sent 86,060 B for the external index alone, versus 19,600 B ordered.
Both directories met all five direct repair deadlines and **missed all
five Tor deadlines**. Ordered left one shard below target, prefix 58.
The 30/30 successful reads per layout and profile came **after** draining
late work. They do not reverse the failures.

To check reproduction, the five canonical reports from simulator `0.1.0`
in command order have SHA-256 prefixes `6ccdad26c7b3`, `591d689fe37c`,
`b291f6387f75`, `a8b7eb696759` and `8a54ed4c2905`. The chunk-target
candidate and chunker control match exactly on every seed.

The fixture knows flushed providers and departures, stripes placements by
entry CID and copies an index with shard pulls. It does not model provider
discovery, guarantee independent disks or separately repair an index
deficit. The [known edit and repair failures](../../../../docs/adrs/0015-shard-partitioning-and-edition-indexes.md#holdout-verdict-and-rollout)
still rule out activation. Keep the whole-DAG default. Never compare these
shard counts with `objects_pre_sharding` or use this as Full or Holdout
evidence under [ADR 0008](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md).
