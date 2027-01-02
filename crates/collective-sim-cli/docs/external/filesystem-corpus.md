# Replaying a public archive

Run the small case from the repository root:

```sh
cargo run --locked -q -p collective-sim-cli -- filesystem-corpus \
  --case quick --output "$TMPDIR/archive.json"
```

Omit `--output` for just the fingerprint and results. This is a local
control for [filesystem scaling](../../../../docs/adrs/0018-read-only-filesystem.md#evidence-needed-before-scaling),
not a network run, a layout decision or a [scorecard](./reports.md).

| `--case` | Public inputs |
| --- | --- |
| `quick` (default) | The [seven-object snapshot](./filesystem-read.md), empty and shared files, 4,095/4,096/4,097-byte pages, multipart text and binary data, deep paths, alternate directory histories and catalogs of 255, 256 and 257 names. |
| `personal-web-tiny`, `personal-web` | [Correct a blog, rename a photo, play a track and seek in a video](./filesystem-experiment.md#personal-web). The larger case also probes both flat limits. |
| `edits` | One non-repeating 8 MiB scan. Overwrite or insert the same 64 bytes at offset 64, repeat and undo edits, change the middle or end. Read aligned, boundary-crossing and seeded 64 KiB ranges, then reopen the original. |
| `parts` | 255, 256 and 257 MiB of repeated bytes. The flat writer counts occurrences, not distinct data objects. |
| `million` | One million names in one directory, including a hit, a miss, the first 32 names, the full listing and a read of the last file. |
| `history` | [Compare equivalent histories](#testing-history-independence) from different starting directories and scans, including two deliberately history-dependent writers. |
| `fill` | [Measure file edits](#measuring-file-edits) at four initial fills, including a 64-byte prepend, overwrite and insertion, repeated edits, deletion, undo and publication. |
| `chunks` | [Compare fixed, Gear and Rabin cuts](#comparing-content-defined-cuts) after repeated insertions near the beginning, middle and end of the same scan. |
| `hybrid` | [Check incremental rechunking](#incremental-rechunking) on overlapping and reordered edits, shifted repeats, undo and 32 prepend/delete cycles. |
| `sizes` | [Compare chunk targets and inline cutoffs](./filesystem-sizes.md) across the same edits, page sizes and 64 KiB ranges. |
| `trees` | [Compare flat, fixed and anchored indexes](./filesystem-trees.md) on identical leaves, growing through 256 parts and seeking into a generated 257 MiB file. |
| `combined` | [Check one composition](./filesystem-experiment.md#combined-public-tree) across nested edits, inline transitions, 256/257 names and parts, and retained citations. |
| `catalogs` | [Page only large directories](./filesystem-catalogs.md) over fixed files, growing and shrinking a nested album across 256 names. |
| `manifests` | [Choose a file manifest](./filesystem-manifests.md) from final bytes, crossing the inline and flat limits in both directions with fixed Gear cuts and ordered directories. |

Use `cargo run --release` for larger cases. Names stream in order and
repeated bytes are hashed in batches. The [snapshot builder](../../../collective-fs/docs/external/README.md#a-public-snapshot)
needs contiguous file bytes, so `parts` expands one supported file at a
time (up to 256 MiB plus writer overhead). No archive is saved to disk.

## Many snapshots, few active reads

`--case million` puts a million names **inside one directory**. Instead,
use `--memberships` to generate independent public snapshot roots, local
names and expected answers for [the membership trials](../../../../docs/adrs/0045-joined-snapshot-membership.md#matched-runs).

```sh
cargo run --locked -q -p collective-sim-cli -- filesystem-corpus \
  --memberships 8 --output "$TMPDIR/memberships.json"
```

Select one count from 0 through 1,000,000. Compare 0, 1, 2, 8 (control),
9, 100, 1,000 and 10,000. Use `--release` for large inputs. Treat
100,000 and 1,000,000 as stress probes only. This generates **metadata,
not verified joins**. It uses no account, sockets, timers or disk store.
The preview still stops at eight. No result here qualifies a larger limit.
Use [`membership-experiment`](./membership-experiment.md) to verify roots
and exercise the scheduled reads over simulated links. Use
[`membership-benchmark`](./membership-benchmark.md) for real processes.

`setup` separates `requested`, `synthetic_metadata` and `verified_joins`
(always zero here). To exercise a resource stop, add `--max-generated 2`.
If the requested count exceeds that budget, expect exit 1, `truncated`,
the reached count and reason, and **null** workload and fingerprint.
Keep actual joins, refusals and resource stops separate in both drivers.
The [machine limits](../../../../docs/adrs/0045-joined-snapshot-membership.md#matched-runs)
apply to the trials, not to a successful generation.

### Replaying `public-membership-v1`

Use `workload.inputs` in ordinal order. The first nine and final binding
are examples, not the population. All files are synthetic. Source names
identify a few test roles, never addresses. Count `logical_bytes` across
all files before deduplication, excluding the separate `notices` share.

| Ordinal | Alias | `page-07.txt` | Other files |
| --- | --- | --- | --- |
| 0 | `town` | `1890\n` | `archive/notes.txt` (1,048,577 `N` bytes), `music/page-07.txt` (`Band\n`) |
| 1 | `music` | `Waltz\n` | None |
| 2 | `town-2` (also suggests `town`) | `1891\n` | Both unchanged town files |
| 3 onward | `archive-` plus six-digit ordinal | Six-digit ordinal, space, data tag, newline | The same `archive/notes.txt` |

The data tag is the first `next_u64` from the generator-named ChaCha20
substream of `data_seed`, in 16 lowercase hex digits. `bindings_sha256`
streams alias, suggestion and source (each prefixed by its unsigned
64-bit big-endian byte length), then the binary root CID for each binding.
Match `input_sha256`, `operations_sha256` and `fixture_sha256` over
compact sorted-key JSON for `inputs`, `operations` and `workload`
respectively. Preserve `paired_seeds` order.

Start each phase independently at `initial`. `cold_setup` describes
root-only joins if the population fits. Only the eight-slot control
refuses the ninth when the comparison catalog has space. `switch`,
`uniform` and `skewed` each start with an empty cache, issue 16 reads
and pause for one logical day halfway through. Switch between the first
two names. Draw uniform and skewed indices from their phase-named
`request_seed` substreams. Skew selects the first two on three of four
reads and the remainder on the fourth, when present.

Check each step's binding, outcome and exact output. For streamed aliases
check the count and SHA-256 of byte-sorted names including newlines.
An interrupted prefix is never a complete list. `peer_requests` lists
the exact CIDs in order at that binding's source; empty means no contact.
Hold the last reply on `delay_*`. Release it only at the corresponding
checkpoint. In `burst` the third read must fail before dialing. In
`churn` a late reply belongs to the old root, not the reused name.
The [two-reader walkthrough](../../../collective-cli/tests/walkthrough.rs)
distinguishes absence in a checked directory from unavailable bytes.
After leaving `town`, `music` still reads locally and an independent
visitor must still get `9-12\n` from `notices/hours.txt`.

## Shared case format

`filesystem_corpus` JSON (`schema_version: 1`) separates `workload` from
`control`, `history_independence` for `history`, `fill_factors` for `fill`,
`chunking` for `chunks`, `rechunking` for `hybrid`, `file_sizes` for `sizes`,
`file_trees` for `trees`, `combined` for `combined`, `directory_layouts`
for `catalogs` or `file_manifests` for `manifests`.
`fixture_sha256` hashes just `workload` as compact sorted-key
UTF-8 JSON without a trailing newline. Match this fingerprint before
pairing runs. The default `public-archive-v1` fixes data and request seeds,
paired seeds 1000 through 1004, publisher and reader budgets (1 GiB and
64 MiB). Both personal web cases, `combined`, `catalogs` and `manifests`
schedule faults.
Only the [explicit evidence gate](./filesystem-experiment.md#full-and-protected-runs)
changes the paired seeds or draws new file data and ranges.
The [paired read experiment](./filesystem-experiment.md)
uses these same inputs and keeps direct and simulated Tor separate under
[ADR 0008](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md).
The [directory experiment](./directory-experiment.md) reuses `quick` and
`million` but asks for a file reference rather than opening the file.

1. Replay `checkpoints` in order, retaining each `id`. `input.import`
   infers parents. A `source` is `"directory"`, UTF-8 `text` or one
   `byte` repeated `copies` times, or `chacha20_bytes` drawn from a fresh
   [`ChaCha20Rng::from_seed_u64(data_seed)`](../../../collective-runtime/src/rng.rs).
   If `substream` is present, call `derive_substream` with that exact
   string before drawing bytes. A rename keeps the original bytes.
   `input.catalog: N` generates `item-000000` through index `N - 1`
   (six decimal digits), each holding its index as four little-endian bytes.
2. `input.from` selects an earlier edition. Apply its `edit` to a copy:
   create, remove, rename or splice. At byte `offset` replace `remove_bytes`
   bytes with UTF-8 `insert_text` (a string, or `text` repeated `copies`
   times in `history`, `fill`, `hybrid`, `trees`, `combined` and `manifests`).
   `same_as` identifies
   the first earlier edition with exactly equal paths, kinds and bytes,
   including empty directories. There is no other metadata. `null` means no
   earlier match.
3. Run `requests` in order at their named checkpoints. `""` means root.
   `lookup` expects a kind and file length or proven absence. In `catalogs`
   a file hit returns its name, kind and child CID without opening it.
   `list` takes a name count or `null` for all. `read` returns the whole file;
   `start` and `end` select a half-open byte range. Check lengths or counts
   and SHA-256 against `expected`.

For a listing, hash each name in byte order as its UTF-8 byte length,
name bytes and ASCII `d` or `f`. For `logical_sha256`, use full relative
paths in byte order instead, excluding the root, and append each file's
length and contents immediately after its `f`. Lengths are unsigned
64-bit big-endian. A read hashes only the requested bytes.

## Comparing histories

`public-flat-v0-fixed-1mib-v1` uses plaintext without compression,
inline files through 4,096 bytes and fixed 1 MiB parts thereafter.
It reports `unsupported` with the required and maximum counts above
256 names or 256 parts. Keep those complete logical inputs
and expected answers. An unsupported checkpoint has no root, successful
requests or timing score. A successful command means the report was
generated, not that every layout fits.

For the **same public contents and versioned policy**, require a fresh
build and every incremental history to match the filesystem root content
identifier (CID) and the **exact reachable CID-to-byte map**, including
file and directory interior nodes. `reachable_sha256` summarizes that map
in binary CID order (CID, raw length, raw bytes); it does not replace
the byte comparison. A mismatch makes that policy comparison-only,
never eligible regardless of speed. Do not compare CIDs
across policies or include private ciphertext, commits or shard coverings.

## Testing history independence

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-corpus \
  --case history --output "$TMPDIR/history.json"
```

At each checkpoint compare a clean import of the final paths and bytes
with the actual import or edit. Also reverse multi-entry inputs, write
the last name in a separate batch and compare every `same_as` pair.
After editing, reopen all roots and check sorted listings, whole files
and ranges across both possible cuts against the logical answers.

`history_independence.profiles` reports each versioned policy separately.
The flat control uses the ordinary snapshot builder. A second control
cuts from offset zero every 768 KiB and packs names from the left into
three-entry pages. These pages are a local test fixture, not a new format.
Two **permanently ineligible** variants demonstrate why correct reads and
repeatable replay alone are not enough:

| Update | Clean import | Incremental result |
| --- | --- | --- |
| Insert 100 KiB into the first part of a 768 + 512 KiB scan | 768 + 612 KiB | 868 + 512 KiB, retaining the old second part |
| Insert a fourth name into a full page | 3 + 1 names | 2 + 2 names, with identical file nodes |

Each comparison names both histories and roots, counts reachable raw
bytes and reports the first differing path and node (`""` means root).
`eligible` requires every comparison to match and excludes both negative
controls. It indicates only this local check, not deployment approval.
`expectations_met` means the controls behaved as intended. Missing
comparisons, unexpected differences or a missing negative witness fail
the command. Read and replay failures stop the experiment separately,
never counting as expected differences.

## Measuring file edits

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-corpus \
  --case fill --output "$TMPDIR/fill.json"
```

`fill_factors.profiles` pairs two writers at each initial fill. Both
start with cuts every `floor(1,048,576 * percent / 100)` bytes from zero:
524,288, 786,432, 943,718 or 1,048,576 bytes for 50, 75, 90 or 100%.
The 100% fixed writer is the 1 MiB control. Every part is a real
[draft data object](../../../../spec/formats/draft-file-v0.md), without
padding. The 257 MiB probe needs 514, 343, 286 or 257 parts respectively:
all `unsupported`, even with repeated CIDs.

- **Fixed:** Recut the edited file from zero and publish directly.
- **Local:** Edit the previous draft, keeping untouched part references.
  Inserting exactly at a cut adds a separate part. An interior insertion
  grows the part up to 1 MiB, then splits the changed span evenly, longer
  pieces first. On shrink, try merging with one neighbor per side, left
  first, if the pair fits and one piece is below target. If the span
  disappears, try the two neighbors together.
- **Publication:** Read the actual local draft and recut from zero, even
  when already aligned. Check every published root and reachable byte
  against a clean build and every `same_as` pair within that policy.
  Publishing the draft unchanged is a `direct_draft_control`, **never
  eligible**. For example, at 75% the `grown` draft retains the 512 KiB
  second part above. Publication restores the fresh 768 + 612 KiB cuts.

On the 8 MiB scan, overwrite or insert 64 bytes at 128 KiB, or prepend
them at byte zero. These are the **100%** results:

| Edit | Old parts retained, fixed | Old parts retained, local draft | Draft bytes scanned | Additional publication scan |
| --- | ---: | ---: | ---: | ---: |
| Overwrite | 7 | 7 | 1,048,576 | 8,388,608 |
| Prepend | 0 | 8 | 64 | 8,388,672 |
| Insert | 0 | 7 | 1,048,640 | 8,388,672 |

Each `checkpoints` row gives ordered part CIDs and lengths, size
percentiles (nearest rank), unused capacity, adjacent pairs that fit in
one part and excess count over tightly packed 1 MiB parts. Compare the
count with `fixed_part_count` to separate fragmentation from initial fill.

- `delta` compares `draft` to its parent draft and `published` to the
  parent publication. Imports start from empty. Count distinct retained
  CIDs separately from matched occurrences and their decoded bytes.
  New unique data and metadata bytes include raw framing once per new CID.
  `publication_delta_from_draft` compares the two stages of the same edit.
- `work` counts prior content decoded, bytes scanned by the cutter, all
  encoded bytes (even duplicate writes) and ancestors encoded (file and
  root). `total_work` sums both passes; imports have no edit work.
  Graph verification and read checks are separate. These local counts
  are not network costs, a scorecard or a recommendation.

## Comparing content-defined cuts

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-corpus \
  --case chunks --output "$TMPDIR/chunks.json"
```

Does inserting 64 bytes change the rest of an 8 MiB file? Pair
`chunking.profiles` by checkpoint. Only the cuts in the byte stream
vary, not shard boundaries, file or directory grouping, the 4,096-byte
inline limit or the public encoding. The writer always scans from zero.
Previous cuts are not needed to reproduce a file.

`public-flat-v0-<algorithm>-65536-262144-1048576-v1` records the minimum,
target and maximum in bytes. Start with zero state. Include the current
byte before testing, first at the minimum. Cut at the maximum even without
a match. Reset the length, fingerprint and window after each cut, never
between input buffers. Keep a nonempty final remainder even below the
minimum. Empty input produces no parts.

| Algorithm | Boundary test |
| --- | --- |
| `fixed` | Cut every 262,144 bytes. |
| `fastcdc-gear` | Update `h = (2h + table[byte]) mod 2^64` on every byte. Use the first 256 SplitMix64 outputs from state zero, [generated here](../../src/filesystem/corpus/chunks/cutter.rs). Require 19 leading zero bits before the target, 17 from the target onward. |
| `rabin64` | Treat the last 64 bytes as a polynomial, most significant bit first, initially padded on the left with zeros. Divide over GF(2) by `0x3da3358b4dc173`. Cut when the remainder's low 18 bits are zero. |

The [exact vectors](../../src/filesystem/corpus/chunks/tests.rs) use the
first 2 MiB + 17 bytes of `original`. Each supported checkpoint checks
one-shot cuts against 64 KiB input buffers, decodes the whole file and
applies the [same identity gate](#comparing-histories) to clean imports,
edits and every `same_as` pair. A mismatch fails the command.

For `insert` at offset 64, all three scanned 8,388,672 bytes. Part counts
and means below describe the **original** file, including its last part.

| Cuts | Parts | Mean bytes | Bytes to realign | Suffix bytes reused | New raw data / metadata bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed | 32 | 262,144.0 | Never | 0 | 8,389,693 / 2,832 |
| Gear | 30 | 279,620.3 | 81,457 | 8,307,087 | 81,616 / 2,612 |
| Rabin | 29 | 289,262.3 | 187,016 | 8,201,528 | 187,175 / 2,538 |

`suffix.bytes_until_resync` counts unchanged bytes after the patch up to
the first shared boundary, accounting for the shift. Count only complete,
matching parts from there to EOF. EOF alone is not a match: `no_resync`
and `no_suffix` (append) both report `null`. On `constant-insert` all
three reuse old CIDs without realigning. `bytes_scanned` counts one
cutting pass over `scan.bin`, not replay or verification. `delta` counts
new raw bytes once per CID against the parent, not all encoder work.
`parts` lists every occurrence. `part_bytes` gives the range and nearest
rank median and p95; `forced_cuts` counts cuts without a fingerprint hit.

On 16 MiB + 1 zero bytes Rabin cuts at every minimum. Even with repeated
CIDs, 257 parts exceed the flat limit of 256. That row is `unsupported`,
not a smaller successful trial. Fixed and Gear need 65 and 17 parts.
These local measurements select no winner or default.

## Incremental rechunking

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-corpus \
  --case hybrid --output "$TMPDIR/hybrid.json"
```

Can an editor skip unchanged bytes and still publish exactly the snapshot a
new importer would write? Each `rechunking.profiles` entry uses one of the
[three policies above](#comparing-content-defined-cuts) for all histories.
Start from the same cuts and apply each recorded splice three ways:

- `local` keeps the [local growth, even split and merge rules](#measuring-file-edits).
- `draft` keeps those boundaries too, but recuts an overflowing window
  with the selected chunker instead of splitting evenly. Both editors
  continue from their own drafts, not the last publication.
- `published` replays the splice against the previous **canonical**
  publication. Restart at the last part start at or before the edit.
  On append, reopen the last part: end of file (EOF) may have flushed an
  unfinished chunk. After the entire splice, test before each untouched
  old part. The splice proves the remaining bytes are identical in order.
  Reuse them only if the new cutter has also reset its length, fingerprint
  and window there. Otherwise continue to EOF. No second pass or lookup by
  repeated CID is needed.

After all edits, reopen the retained snapshots. Compare each with a clean
import and each `same_as` history under the [identity gate](#comparing-histories).
Only incremental publication passed. `local_control` and `hybrid_control`
show why publishing either draft directly is ineligible: a 64-byte prepend
can preserve every old part but produce a different root. After 32 cycles
on a periodic file, the bytes were back to the original but the drafts had
31 (fixed) or 32 (Gear and Rabin) extra parts. No cited root is replaced.

Compare bytes scanned for `insert` (64 bytes at offset 64 in the 8 MiB
scan). A fresh import scanned 8,388,672 bytes. The last two columns cover
**all 79 edits**, including the cycles.

| Policy | Local | Hybrid draft | Additional publication | Full scans | Largest publication scan |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed | 262,208 | 262,208 | 8,388,672 | 40 | 8,388,736 |
| Gear | 81,585 | 81,585 | 81,585 | 34 | 2,097,233 |
| Rabin | 187,144 | 187,144 | 187,144 | 34 | 2,097,233 |

`window` replaces `[start, old_end)` with `[start, new_end)`.
`work.bytes_scanned` counts the new window; `cutter_bytes` counts only
input to the chunker. `suffix` checks actual skips against aligned ordered
references, separately from CID and byte reuse in `delta`. `part_count_growth`
counts increases over the parent. `costs` reports per-pass peaks, scans
from zero through EOF and their full byte cost. Even without a matching
suffix, the publisher can skip the prefix before the restart point.

`total_work` adds draft and publication, not the local control or the
independent `fresh_work` reference. Count all encoded occurrences, including
unchanged siblings on a clean import. Verification of the full reachable
map, reader checks and replay are outside writer work. These are local byte
counts, not elapsed times, network measurements or a change to defaults.
