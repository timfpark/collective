# Comparing public directory layouts

How many bytes and round trips does a librarian need to find a title,
prove it is absent or browse a catalog? Run from the repository root:

```sh
cargo build --release --locked -p collective-sim-cli
target/release/collective-sim-cli directory-experiment \
  --output "$TMPDIR/directories.json"
target/release/collective-sim-cli directory-experiment \
  --case million --output "$TMPDIR/million.json"
```

The second run is deliberately large. Use `--seeds 1000` for one pair
instead of all five (`1000..=1004`). Omit `--output` for the table only.
This is an [ADR 0018 experiment](../../../../docs/adrs/0018-read-only-filesystem.md#evidence-needed-before-scaling),
not a scorecard, a new preview format or a layout decision.

## What stays fixed

The [archive corpus](./filesystem-corpus.md) supplies `workload` and
`fixture_sha256` unchanged. Pair by that fingerprint, catalog `id`,
`logical_sha256`, question or edit index, link profile hash, seed and phase.
Both layouts use identical uncompressed public files, inline through
4,096 bytes and then in fixed 1 MiB parts. The [flat control](../../../../spec/formats/draft-directory-v0.md)
reports `unsupported` above 256 names. The [ordered candidate](../../../../spec/formats/draft-ordered-directory-v0.md)
packs from the left, 32 names per leaf and eight children per index.

- `quick` uses the empty folder and the 16-directory path from `pages`,
  plus the 255-, 256- and 257-name catalogs. `skewed` adds an empty
  directory `A` and 64 names under `library/county/titles`. Each name
  is 252 lowercase `s` bytes followed by `000` through `063`. File `i`
  contains 4,097 copies of byte `i mod 3`. The last file is a hit and
  lowercase `a` is a miss.
- `million` uses the corpus's million names and distinct four-byte files.
  Keep space for multiple complete in-memory builds during the identity
  check. The network trial needs only the verified directory pages.

## What counts as verified

Each `catalogs` row lists `probes`: a hit when nonempty, a proven miss,
the first 32 names or fewer, and the complete ordered listing. A hit
returns the exact name, kind and child content identifier (CID), **not**
the file length. Before timing, compare every entry against the sorted
logical paths and fixed child values. Check each timed listing against
the [corpus count and digest](./filesystem-corpus.md#shared-case-format).
An unavailable or invalid proof fails the run, never earning a miss.

For each supported layout, `history` compares a reversed import and
each incremental edit with the corresponding clean build. Require
**the identical root and exact reachable CID-to-byte map** under the
same policy, including file parts, pages and ancestors. `reachable_sha256`
summarizes the initial map, not the equality test. A failure stops the
run as comparison-only and ineligible. Do not compare roots across
layouts or include private ciphertext, commits or shard coverings.

`history.edits` gives the prior root for each branch. On wide `quick`
inputs remove the first and last files, then restore them in each order
from the same reduced state. Rename the first file to `moved` and undo
it. The deep case deletes, restores, renames and restores its only file.
The empty case inserts `added` (ASCII contents `added`) and removes it.
The large case deletes and reinserts `item-999999`. `directory_encodes`
and `directory_encoded_bytes` count **all** page encodes. `new_directory_pages`
and `new_directory_bytes` count just new metadata. `rewritten_objects`
and `rewritten_bytes` count all distinct new objects relative to the
prior edition, including any file objects.

## Reading a paired run

`layouts.<name>.profiles.direct` and `.tor` are separate broadband
simulations. Each `runs[]` seed runs twice with matching observations
and trace fingerprints. Only the first pass counts. `operations` visits
the probes, then each `edit_index` (zero-based). The one publisher has
**only directory metadata**. Each operation gets a fresh reader (`cold`)
and repeats immediately (`warm`) with its actual 64 MiB cache. Fetch
locally first. A fully cached repeat must send nothing.

- `latency_ns` ends at a checked answer or an edit batch matching every
  expected CID and byte. The summary gives nearest-rank p50 and p95.
  Edits start with the requested change and any inserted file reference.
  They fetch old metadata, not file contents. No upload or replication
  is included. Virtual time does not charge CPU or disk work.
- `round_trips` counts completed object requests. `wire_bytes` includes
  requests and replies. `work.metadata_bytes` includes local reads too.
  `lookup_cids_sha256` hashes the ordered binary lookup CIDs.
- `work.peak_*` counts the largest raw page, decoded leaf entries, pending
  page references, retained cross-leaf collision names and distinct child
  CIDs, and entries buffered to rebuild an edit path. These are separate
  high-water marks, **not** estimates of process memory.

## Example results

Five seeds, cold, 256 names. Times are median virtual milliseconds.

| Operation | Layout | Direct | Simulated Tor | Round trips | Wire bytes | Rewritten bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Hit | Flat | 33.324 | 711.293 | 1 | 21,576 | 0 |
| Hit | Ordered | 45.681 | 966.129 | 2 | 3,604 | 0 |
| Complete listing | Flat | 33.204 | 688.927 | 1 | 21,576 | 0 |
| Complete listing | Ordered | 211.188 | 2,805.361 | 9 | 22,931 | 0 |
| Delete first | Flat | 33.349 | 712.118 | 1 | 21,576 | 21,456 |
| Delete first | Ordered | 211.138 | 2,828.542 | 9 | 22,931 | 22,523 |

The ordered hit saved bytes but the extra round trip cost time. All
these warm operations sent zero bytes. Deleting the first name shifted
every ordered leaf. Removing the last name next changed only two pages
but still required repacking the directory. These observations do not
establish a complexity bound or replace Full and Holdout evidence.

At one million names, the ordered hit took six requests and 7,024 wire
bytes (134.187 ms direct, 2,049.616 ms simulated Tor). A cold traversal
took 35,717 requests and 90,049,545 wire bytes. It held at most 36 pending
pages and 32 leaf entries but retained one million collision names and
one million child CIDs. The repeat still needed 8,711 requests because
the full directory exceeded the cache. Even deleting the last name
required reading all pages, though only six changed (4,786 bytes).

## Process memory

Measure maximum resident set size (RSS) separately from replayable JSON.
For example, in zsh on macOS after the release build:

```sh
TIMEFMT='%M KiB peak RSS'
time target/release/collective-sim-cli directory-experiment \
  --layout flat --seeds 1000 >/dev/null
time target/release/collective-sim-cli directory-experiment \
  --layout ordered --seeds 1000 >/dev/null
```

On macOS arm64 (Darwin 25.6.0), one run of each used 23,376 KiB and
22,976 KiB respectively. These are whole-process peaks, including the
corpus, publisher, history comparisons, caches and audit logs, not just
the cursor. Only the ordered run includes a supported 257-name trial.
The five-seed `--case million` command above, timed the same way, peaked
at 2,169,808 KiB including the complete history checks.
