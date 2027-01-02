# Comparing public directory layouts

How many bytes and round trips does a librarian need to find a title,
prove it is absent or browse a catalog? Run from the repository root:

```sh
cargo build --release --locked -p collective-sim-cli
target/release/collective-sim-cli directory-experiment \
  --layout all --output "$TMPDIR/directories.json"
target/release/collective-sim-cli directory-experiment \
  --layout all --case million --output "$TMPDIR/million.json"
```

Omit `--layout` for the original flat and ordered comparison. Choose
`flat`, `ordered` or `prefix` to isolate one layout instead of `all`.
For flat and ordered directories **in one snapshot**, use the separate
[adaptive archive case](./filesystem-catalogs.md).
The second run is deliberately large. Use `--seeds 1000` for one pair
instead of all five (`1000..=1004`). Omit `--output` for the table only.
This is an [ADR 0018 experiment](../../../../docs/adrs/0018-read-only-filesystem.md#evidence-needed-before-scaling),
not a scorecard, a new preview format or a layout decision.
The [Full and protected gate](./filesystem-experiment.md#full-and-protected-runs)
runs all three layouts, reserving the million-name case for one diagnostic
per batch.

## What stays fixed

The [archive corpus](./filesystem-corpus.md) supplies `workload` and
`fixture_sha256` unchanged. Pair by that fingerprint, catalog `id`,
`logical_sha256`, question or edit index, link profile hash, seed and phase.
All layouts use identical uncompressed public files, inline through
4,096 bytes and then in fixed 1 MiB parts. The [flat control](../../../../spec/formats/draft-directory-v0.md)
reports `unsupported` above 256 names. The [ordered candidate](../../../../spec/formats/draft-ordered-directory-v0.md)
packs from the left, 32 names per leaf and eight children per index.
The [prefix candidate](../../../../spec/formats/draft-prefix-directory-v0.md)
routes by successive five-bit groups of SHA-256 over the exact name.
Split above 32 names, stopping after three groups. A terminal bucket
can hold 256 distinct names on the same route; reject any overflow.
Both indexes support up to 1,048,576 names in total.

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
- Prefix `work.entries_checked` counts every entry in visited leaves,
  including along the path. A lookup follows just one route per directory.
  A listing checks **every** bucket before returning any names. For a
  split directory, `sort_entries` and `sort_comparisons` count the
  entries and name comparisons to restore byte order. `peak_sort_entries`
  is the largest such buffer. These costs recur on warm reads and while
  reading old directories for edits. They exclude writer-side packing.

## Example results

Five seeds, cold, 256 names. Times are median virtual milliseconds.
Edits shown are delete first `[0]`, restore first `[2]` after removing
both ends, and rename first to `moved` `[6]` on the original directory.

| Operation | Layout | Direct | Simulated Tor | Round trips | Wire bytes | New objects | New bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Hit | Flat | 33.324 | 711.293 | 1 | 21,576 | 0 | 0 |
| Hit | Ordered | 45.681 | 966.129 | 2 | 3,604 | 0 | 0 |
| Hit | Prefix | 45.397 | 965.845 | 2 | 3,071 | 0 | 0 |
| Proven miss | Flat | 33.416 | 716.821 | 1 | 21,576 | 0 | 0 |
| Proven miss | Ordered | 44.840 | 966.493 | 2 | 3,604 | 0 | 0 |
| Proven miss | Prefix | 44.735 | 966.388 | 2 | 3,407 | 0 | 0 |
| First page | Flat | 33.053 | 700.928 | 1 | 21,576 | 0 | 0 |
| First page | Ordered | 45.857 | 967.003 | 2 | 3,604 | 0 | 0 |
| First page | Prefix | 740.455 | 9,189.673 | 33 | 26,219 | 0 | 0 |
| Complete listing | Flat | 33.204 | 688.927 | 1 | 21,576 | 0 | 0 |
| Complete listing | Ordered | 211.188 | 2,805.361 | 9 | 22,931 | 0 | 0 |
| Complete listing | Prefix | 735.237 | 9,194.890 | 33 | 26,219 | 0 | 0 |
| Delete | Flat | 33.349 | 712.118 | 1 | 21,576 | 1 | 21,456 |
| Delete | Ordered | 211.138 | 2,828.542 | 9 | 22,931 | 9 | 22,523 |
| Delete | Prefix | 738.256 | 9,196.373 | 33 | 26,219 | 2 | 3,083 |
| Insert | Flat | 33.456 | 694.365 | 1 | 21,408 | 2 | 21,490 |
| Insert | Ordered | 211.589 | 2,816.170 | 9 | 22,763 | 10 | 22,557 |
| Insert | Prefix | 736.552 | 9,165.692 | 33 | 26,051 | 3 | 3,201 |
| Rename | Flat | 33.840 | 710.226 | 1 | 21,576 | 1 | 21,534 |
| Rename | Ordered | 210.984 | 2,810.312 | 9 | 22,931 | 9 | 22,595 |
| Rename | Prefix | 744.511 | 9,190.480 | 33 | 26,219 | 3 | 3,785 |

The prefix hit checked seven entries. Its first page required the same
25,031 metadata bytes and 1,986 name comparisons as a complete listing.
The ordered first page read 3,532 of 22,607 metadata bytes. Flat read
all 21,540 bytes in one request. Every warm repeat here sent zero bytes.
The prefix rename changed slots 22 and 11 and their parent, but the
editor still read and encoded all 33 pages. These observations do not
select a layout or replace Full and Holdout evidence.

### One million names

Same five seeds, **cold / warm**. Times here are median virtual
**seconds**. Flat is unsupported. A prefix hit saved two round trips
but sent more bytes. Fetching the first 32 names cost as much metadata
as listing all one million, even on the repeat.

| Operation | Index | Direct | Simulated Tor | Round trips | Wire bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| Hit | Ordered | 0.134 / 0 | 2.050 / 0 | 6 / 0 | 7,024 / 0 |
| Hit | Prefix | 0.093 / 0 | 1.508 / 0 | 4 / 0 | 10,257 / 0 |
| Proven miss | Ordered | 0.136 / 0 | 2.029 / 0 | 6 / 0 | 5,086 / 0 |
| Proven miss | Prefix | 0.094 / 0 | 1.506 / 0 | 4 / 0 | 9,837 / 0 |
| First page | Ordered | 0.135 / 0 | 2.011 / 0 | 6 / 0 | 7,024 / 0 |
| First page | Prefix | 791.600 / 185.698 | 9,017.998 / 2,116.360 | 33,825 / 7,940 | 88,909,707 / 20,869,045 |
| Complete listing | Ordered | 833.756 / 203.280 | 9,519.829 / 2,321.785 | 35,717 / 8,711 | 90,049,545 / 21,968,536 |
| Complete listing | Prefix | 791.442 / 185.852 | 9,018.382 / 2,116.433 | 33,825 / 7,940 | 88,909,707 / 20,869,045 |

Neither full directory fit the cache. Ordered read 88,763,733 metadata
bytes and held at most 36 pending pages and 32 leaf entries. Prefix
read 87,692,007 bytes and peaked at 94 pending pages and 55 leaf entries.
Both retained one million collision names and one million child CIDs.
Prefix also buffered one million entries for 20,513,077 name comparisons.

Both editors reread the directory. Deleting the last name changed six
ordered pages (4,786 bytes) or four prefix pages (9,526 bytes). Restoring
it, including the file, wrote seven objects (4,904 bytes) or five
objects (9,644 bytes) respectively.

## Process memory

Use the [local benchmark](./filesystem-benchmark.md) for CPU, process memory
and temporary I/O on these same catalogs without running a network trial.

Measure maximum resident set size (RSS) separately from replayable JSON.
For example, in zsh on macOS after the release build:

```sh
TIMEFMT='%M KiB peak RSS'
time target/release/collective-sim-cli directory-experiment \
  --layout flat --seeds 1000 >/dev/null
time target/release/collective-sim-cli directory-experiment \
  --layout ordered --seeds 1000 >/dev/null
time target/release/collective-sim-cli directory-experiment \
  --layout prefix --seeds 1000 >/dev/null
```

One macOS release run per layout used 23,600 KiB (flat), 23,152 KiB
(ordered) and 23,616 KiB (prefix). Only the two indexes include a
supported 257-name trial. The five-seed `--layout all --case million`
run peaked at 2,392,320 KiB. These are whole-process peaks, including
the corpus, publisher, history comparisons, caches and audit logs, not
just the cursor.
