# Comparing file indexes on identical data

Run from the repository root. The first command checks edits locally.
The second repeats those checks before measuring verified reads.

```sh
cargo run --locked -q --release -p collective-sim-cli -- filesystem-corpus \
  --case trees --output "$TMPDIR/tree-edits.json"
cargo run --locked -q --release -p collective-sim-cli -- filesystem-experiment \
  --case trees --seeds 1000..=1004 --output "$TMPDIR/tree-reads.json"
```

This is an opt-in [public archive](./filesystem-corpus.md) experiment,
not a scorecard, preview feature or layout recommendation. For
[Full and protected runs](./filesystem-experiment.md#full-and-protected-runs)
use the combined gate, not a larger `--seeds` range. The three
policies receive the **same ordered 64 KiB leaves**, including repeats.
Only the file metadata changes:

- **Flat:** one [`file` v1](../../../../spec/formats/draft-file-v0.md)
  list when representable. Above 256 occurrences there is no object,
  root or timing sample, even if all leaves have one identifier.
- **Fixed:** group 16 references at a time from the left.
- **Anchored:** cut on a child's content identifier (CID) between
  positions 8 and 16. Apply the [same rule at each height](../../../../spec/formats/draft-file-index-v0.md).

## Checking edits

Start with 255 generated leaves in `shelf/scan.bin`. Overwrite the second
leaf, or insert one before it and delete the displaced leaf. Undo the
insertion separately. Insert again to reach 257 leaves, then shrink to
256. A second, 257 MiB file has 4,112 occurrences of one leaf. Check
prefixes, seeded random ranges and tails, read the 257-part file in full
and finally reopen the original citation for a sequential read.

Find each local result in `file_trees.layouts[]` or the corresponding
network `layouts[].control`. Compare `fixture_sha256` and each checkpoint's
`ordered_parts_sha256` (SHA-256 of each big-endian u64 length followed
by its binary CID, in order). The [identity gate](./filesystem-corpus.md#comparing-histories)
checks the actual ordered references, every file index level, both
directories, the filesystem root and the **exact reachable bytes** against
a clean import and every equivalent history within the policy. A failure
is comparison-only: no timing for that policy and a failing exit status.

`file_level_widths` counts node occurrences bottom up, ending with the
file root. `delta` counts distinct new raw objects versus the immediate
parent. It is `null` on import or when the flat parent was unsupported.
Intermediate nodes exclude the file root and directories. `work` and
`fresh_work` count actual encodings and grouping inputs, not just changed
CIDs. Reusing a group saves an encoding, **not** a scan of its references.
Oracle verification and simulator setup are separate from writer work.

For the insertion from 255 to 256 leaves, all policies added **65,567
stored data bytes**. The fixed layout lost every old group. The anchored
layout reused 25 nodes but examined more references.

| Policy | New intermediate nodes / bytes | All new metadata bytes | References scanned | File nodes encoded / fresh |
| --- | ---: | ---: | ---: | ---: |
| Flat | 0 / 0 | 19,207 | 256 | 1 / 1 |
| Fixed | 16 / 19,584 | 21,052 | 272 | 17 / 17 |
| Anchored | 2 / 1,497 | 1,917 | 283 | 3 / 28 |

## Reading the paired results

Use `layouts[].profiles` with the [archive phases and costs](./filesystem-experiment.md#pairing-the-observations).
The table shows verified median / 95th percentile milliseconds for 64 KiB
requests across six shared checkpoints and five seeds (30/30 successes
per cell). Cold means `one_shot`, warm means `after_listing`. Sequential
throughput in MiB/s is for the original file, cold / warm. The fully
retained `repeat` always used zero network bytes and zero virtual time,
so it has no throughput estimate.

| Network | Policy | Cold prefix | Warm prefix | Cold random | Warm random | Sequential |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Direct | Flat | 133 / 136 | 89 / 91 | 191 / 193 | 146 / 148 | 1.090 / 1.094 |
| Direct | Fixed | 146 / 150 | 102 / 104 | 203 / 207 | 160 / 161 | 1.065 / 1.068 |
| Direct | Anchored | 167 / 171 | 124 / 126 | 225 / 247 | 181 / 206 | 1.048 / 1.051 |
| Simulated Tor | Flat | 1,532 / 1,559 | 578 / 586 | 1,826 / 1,862 | 876 / 887 | 0.205 / 0.208 |
| Simulated Tor | Fixed | 1,793 / 1,830 | 832 / 852 | 2,084 / 2,106 | 1,128 / 1,149 | 0.194 / 0.197 |
| Simulated Tor | Anchored | 2,050 / 2,090 | 1,090 / 1,113 | 2,347 / 2,607 | 1,402 / 1,657 | 0.188 / 0.190 |

The original cold prefix needed 4, 5 and 6 object requests respectively,
including both directories. Metadata fell from 19,133 bytes to 2,692
and 1,843, but the extra round trips increased latency. Keep the separate
`wide_*` (257 parts) and `large_*` (257 MiB) results out of flat pairs.
Both trees fetched just seven objects for the large random read, including
one shared data leaf. This simulator does not measure CPU or disk time.
