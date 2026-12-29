# When does a directory need pages?

Run FSX-14 from the repository root. `filesystem-corpus` checks local
edits. `filesystem-experiment` repeats those checks before timing reads.
Only the reports go to disk, never the generated public draft objects.

```sh
cargo build --locked --release -p collective-sim-cli
target/release/collective-sim-cli filesystem-corpus \
  --case catalogs --output "$TMPDIR/catalogs-local.json"
target/release/collective-sim-cli filesystem-experiment \
  --case catalogs --seeds 1000..=1004 --output "$TMPDIR/catalogs-reads.json"
```

## One choice per directory

All three layouts use the same file references as the
[original directory experiment](./directory-experiment.md):
public `file` v1, inline through 4,096 bytes, then
fixed 1 MiB parts. Only directory metadata goes to the simulated publisher.
A file hit checks its exact name, kind and child content identifier (CID).
No hit, miss or listing opens a file.

- `flat` writes one [directory v1](../../../../spec/formats/draft-directory-v0.md).
  Above 256 names the checkpoint is unsupported: no root, timing or
  zero-cost sample. The next supported tree needs a fresh import.
- `ordered` always uses [ordered pages](../../../../spec/formats/draft-ordered-directory-v0.md):
  32 names per leaf, eight children per index, at most 1,048,576 names.
- `adaptive` uses flat through 256 names, including empty directories,
  and ordered pages otherwise. Count names, not distinct child CIDs.
  Recheck after each edit, including undo. Malformed input never selects
  another decoder.

Match `fixture_sha256` and local `directory_layouts.layouts[]` to network
`layouts[].control`. The [history gate](./filesystem-corpus.md#comparing-histories)
requires the same root **and every reachable CID and byte** for clean
imports and equivalent edits within one `policy`. One difference withholds
that policy's graphs from `combined_inputs`. Replays check the evidence
without adding samples. Neither this case nor the [file manifest trial](./filesystem-manifests.md)
changes defaults or runs the protected FSX-18 evaluation.

## Five development seeds

Read `profiles.direct` and `profiles.tor` separately. On each network
and seed the largest adaptive increase was **zero** over 486 matched
directory visits in 128 verified cold reads. `cold_directory_metadata`
checks each depth, allowing one extra serial request versus flat.
`worst_by_operation` identifies the target and depth. The fixed ordered
comparison still exceeds that limit.

| Cold operation on `names-256` | Flat calls | Ordered calls | Adaptive calls | Adaptive direct p50/p95 ms | Adaptive simulated Tor p50/p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Hit | 1 | 2 | 1 | 33/35 | 699/710 |
| Prove `item-000031a` absent | 1 | 3 | 1 | 34/35 | 716/734 |
| First 32 names | 1 | 2 | 1 | 34/35 | 717/727 |
| All names | 1 | 9 | 1 | 33/35 | 705/724 |

The adaptive hit transferred 21,576 bytes versus 3,604 ordered.
At 257 names both paged layouts verified all names in 12 requests.
The gap `item-000255a` crosses two indexes and needs five requests.
For each gap, separate cold runs withhold, corrupt or drop the last
proof object. Missing and corrupt proofs have censored, null latencies,
not successful misses. The drop costs one retry. Per seed, 201/205
adaptive and ordered cold reads verified, versus 128/130 supported flat.

Use the [four phases](./filesystem-experiment.md#pairing-the-observations)
to separate browsing costs from the next read. `costs.logical_lookups`
includes local hits. `serial_fetches` counts remote dependencies,
`object_requests` and `wire_bytes` include retries, and `round_trips`
counts completed replies. `directory_calls_by_depth` starts at the root.
Every supported read verified after listing and again with zero peer
traffic on the retained repeat.

## What switching costs

`web/album` starts with 254 names of 255 bytes sharing four files and
one small `trip` directory. Its parents and the adjacent blog stay flat
in the adaptive tree. Add at both ends, delete in either order, stage
a rename and undo it. Reopen the old 256- and 257-name citations last.

For each checkpoint, `directories` describes the verified pages. `work`
counts all directory encodes and high-water marks for input pages,
buffered entries and output batches, not process memory. `delta` counts
distinct new, reused and retired pages relative to the **immediate parent**.
Ancestor counts are included in directory totals.

Growing from 256 to 257 rewrote 14 adaptive objects (81,274 bytes),
including two ancestors. Shrinking rewrote three (75,350 bytes).
Both retained three other pages (263 bytes) and peaked at 261 buffered
entries. Regrowing incurred the same encoding work even though the old
citation was still held. `retained_history_bytes` counts each object
once across citations, including files.
