# How much data does a 64 KiB read fetch?

Run the local check or repeat it before measuring network reads:

```sh
cargo run --locked --release -q -p collective-sim-cli -- filesystem-corpus \
  --case sizes --output "$TMPDIR/sizes.json"
cargo run --locked --release -q -p collective-sim-cli -- filesystem-experiment \
  --case sizes --seeds 1000..=1004 --output "$TMPDIR/size-reads.json"
```

These are opt-in [public archive](./filesystem-corpus.md) trials, not a
scorecard, preview feature or recommendation. Keep the reports temporary.
For [Full and protected runs](./filesystem-experiment.md#full-and-protected-runs)
use the combined gate, not a larger `--seeds` range.
The two comparisons share one control: fixed 1 MiB parts and files inline
through 4,096 bytes.

1. For each [chunking method](./filesystem-corpus.md#comparing-content-defined-cuts),
   vary only the target: 64, 256, 512 or 1,024 KiB. Keep the 64 KiB minimum,
   1 MiB maximum and [`file` v1](../../../../spec/formats/draft-file-v0.md).
2. Hold the fixed 1 MiB cuts constant. Compare 1, 4 and 16 KiB inline
   cutoffs using [file versions 2, 1 and 3](../../../../spec/formats/draft-file-cutoffs-v0.md).
   Read an empty file. At each cutoff start one byte short, append twice,
   then undo the second append. Check the name, length and complete page.

## Whole parts versus wire bytes

Each trial lists the same names without opening children. Read `scan.bin`,
never `sibling.txt`. On the original 8 MiB scan, these cold reads each
returned 65,536 verified bytes. The byte counts agree on direct and
simulated Tor links. The offsets are fixed across layouts, so the 1 MiB
mark need not be a cut for Gear or Rabin.

| Fixed 1 MiB control | Start | Requests | Whole leaves | Payload / useful | Wire bytes | Wire / useful |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Aligned | 1,048,576 | 3 | 1,048,576 | 16x | 1,049,618 | 16.016x |
| Spanning | 1,015,808 | 4 | 2,097,152 | 32x | 2,098,261 | 32.017x |

Both fetched 903 bytes of directory and file metadata. Each request
cost 36 bytes and each data object added 31 bytes of framing. With
64 KiB fixed parts the same payload ratios fell to 1x and 2x, but the
file listed 128 parts instead of eight.

The flat limit is **256 occurrences**, not distinct objects. Fixed
capacity is 16, 64, 128 or 256 MiB respectively. Count actual cuts for
content-defined files. On 16 MiB of zeroes, fixed 64 KiB and all Rabin
targets reached 256 parts. One more byte needed 257: `unsupported`, with
no root or timing. Gear needed only 17 parts on that same larger input.

## Paired read and edit results

Use the [archive phases](./filesystem-experiment.md#pairing-the-observations).
Cold is `one_shot`, warm is `after_listing`, excluding the listing.
Each prefix cell is **p50/p95 milliseconds** for a complete first 64 KiB
request across five editions and five seeds (25/25 verified). The last
two columns show **cold/warm MiB/s** for the separate sequential read of
the original citation after the edits (5/5 verified). The retained
`repeat` used no network and took zero virtual time, not infinite speed.
The simulator does not model CPU or disk time.

| Cuts / target KiB | Direct cold | Direct warm | Tor cold | Tor warm | Direct MiB/s | Tor MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fixed 64 | 106.5/108.2 | 83.7/84.7 | 1261.3/1294.6 | 571.0/586.4 | 1.089/1.092 | 0.203/0.207 |
| Fixed 256 | 207.6/209.3 | 184.8/185.8 | 1362.3/1395.7 | 672.8/687.5 | 1.530/1.537 | 0.576/0.605 |
| Fixed 512 | 346.7/348.5 | 324.2/325.9 | 1502.0/1533.0 | 808.6/828.9 | 1.642/1.648 | 0.827/0.892 |
| Fixed 1024 | 626.0/627.8 | 603.5/605.2 | 1781.3/1812.3 | 1087.9/1108.2 | 1.704/1.712 | 1.061/1.164 |
| Gear 64 | 112.8/115.2 | 90.7/92.5 | 1273.7/1296.3 | 575.2/593.6 | 1.241/1.246 | 0.281/0.287 |
| Gear 256 | 110.7/112.9 | 88.5/90.1 | 1271.8/1294.4 | 576.5/588.6 | 1.544/1.550 | 0.598/0.631 |
| Gear 512 | 353.6/355.4 | 330.4/332.1 | 1505.5/1531.5 | 818.9/833.9 | 1.650/1.657 | 0.852/0.917 |
| Gear 1024 | 626.2/627.9 | 603.5/605.1 | 1782.7/1810.3 | 1088.0/1108.3 | 1.688/1.696 | 0.991/1.080 |
| Rabin 64 | 107.7/110.1 | 85.1/86.5 | 1258.3/1291.8 | 572.3/587.7 | 1.353/1.359 | 0.362/0.373 |
| Rabin 256 | 167.9/169.8 | 144.8/146.4 | 1319.9/1345.8 | 633.3/648.3 | 1.551/1.556 | 0.611/0.644 |
| Rabin 512 | 167.0/168.7 | 144.6/146.0 | 1320.2/1345.4 | 632.3/647.3 | 1.635/1.642 | 0.805/0.866 |
| Rabin 1024 | 167.2/169.1 | 144.1/145.7 | 1319.1/1345.1 | 632.5/647.6 | 1.680/1.689 | 0.959/1.046 |

For `page_4097`, the 16 KiB cutoff avoided a data request. The cost:
even a length lookup fetched all 4,097 inline bytes. Each page cell
below is p50/p95 milliseconds (5/5 verified).

| Cutoff KiB | Cold/warm requests | Direct cold | Direct warm | Tor cold | Tor warm |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 3/2 | 68.8/70.5 | 47.2/49.2 | 1214.3/1233.6 | 526.9/557.5 |
| 4 | 3/2 | 69.2/70.2 | 46.5/47.9 | 1208.5/1219.9 | 532.6/536.2 |
| 16 | 2/1 | 46.8/47.2 | 24.1/25.1 | 945.1/961.7 | 264.7/277.4 |

Overwrite or insert 64 bytes at offset 64. With a 256 KiB target the
overwrite retained 8,126,464 bytes for fixed cuts, 8,307,087 for Gear and
8,201,528 for Rabin. Inserting instead retained zero for fixed cuts and
the same amounts for Gear and Rabin. Compare `delta.retained_bytes` with
the aligned `suffix` and the actual `publication_scan_bytes`, not just
`fresh_scan_bytes`. New inline content is separate from metadata.

## Reusing the measurements

Pair by `fixture_sha256`, seed, link profile, target index and phase.
The local `file_sizes.layouts[]` entries become `layouts[].control` in
the network report. `combined_inputs` maps each eligible versioned policy
to its zero-based `layout_index` and representable `checkpoint_indices`.
Use that layout's `control.checkpoints` for edits and `profiles.direct`
and `profiles.tor` for reads. Match supported inputs before comparing.
Keep failures in the denominator. A [history mismatch](./filesystem-corpus.md#comparing-histories)
with a fresh import or equivalent edit withholds the policy and all
timings and fails the command.

`summary` separates the prefix, aligned, spanning and seeded random
ranges. `costs` splits requests and replies by object role. Metadata
replies include inline content; `metadata_bytes` excludes it. Count
`inline_payload_bytes` and whole `leaf_payload_bytes` even on local hits,
once per checked object. `wire_overhead_bytes` is all traffic less the
verified `remote_body_bytes`. Only complete verified reads earn useful
bytes. Empty denominators give `null`.
