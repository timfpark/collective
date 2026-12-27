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
| `edits` | One non-repeating 8 MiB scan. Overwrite or insert the same 64 bytes at offset 64, repeat and undo edits, change the middle or end. Read aligned, boundary-crossing and seeded 64 KiB ranges, then reopen the original. |
| `parts` | 255, 256 and 257 MiB of repeated bytes. The flat writer counts occurrences, not distinct data objects. |
| `million` | One million names in one directory, including a hit, a miss, the first 32 names, the full listing and a read of the last file. |
| `history` | [Compare equivalent histories](#testing-history-independence) from different starting directories and scans, including two deliberately history-dependent writers. |

Use `cargo run --release` for larger cases. Names stream in order and
repeated bytes are hashed in batches. The [snapshot builder](../../../collective-fs/docs/external/README.md#a-public-snapshot)
needs contiguous file bytes, so `parts` expands one supported file at a
time (up to 256 MiB plus writer overhead). No archive is saved to disk.

## Shared case format

`filesystem_corpus` JSON (`schema_version: 1`) separates `workload` from
`control` (or `history_independence` for `history`).
`fixture_sha256` hashes just `workload` as compact sorted-key
UTF-8 JSON without a trailing newline. Match this fingerprint before
pairing runs. `public-archive-v1` fixes data and request seeds, paired
seeds 1000 through 1004, publisher and reader budgets (1 GiB and 64 MiB)
and an empty failure schedule. The [paired read experiment](./filesystem-experiment.md)
uses these same inputs and keeps direct and simulated Tor separate under
[ADR 0008](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md).

1. Replay `checkpoints` in order, retaining each `id`. `input.import`
   infers parents. A `source` is `"directory"`, UTF-8 `text` or one
   `byte` repeated `copies` times, or `chacha20_bytes` drawn from a fresh
   [`ChaCha20Rng::from_seed_u64(data_seed)`](../../../collective-runtime/src/rng.rs).
   `input.catalog: N` generates `item-000000` through index `N - 1`
   (six decimal digits), each holding its index as four little-endian bytes.
2. `input.from` selects an earlier edition. Apply its `edit` to a copy:
   create, remove, rename or splice. At byte `offset` replace `remove_bytes`
   bytes with UTF-8 `insert_text` (a string, or `text` repeated `copies`
   times in `history`). `same_as` identifies the first earlier
   edition with exactly equal paths, kinds and bytes, including empty
   directories. There is no other metadata. `null` means no earlier match.
3. Run `requests` in order at their named checkpoints. `""` means root.
   `lookup` expects a kind and file length or proven absence. `list`
   takes a name count or `null` for all. `read` returns the whole file;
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
