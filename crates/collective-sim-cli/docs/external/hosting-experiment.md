# What grows with the collection?

`hosting-experiment` (HE-09) measures the ordinary Stage 2 whole-graph
protocol on synthetic public data in memory. The 8 KiB smoke workload
includes costs that do not grow with every byte. Use these matched runs
to separate them, not to price a terabyte or choose a replication policy.
This is not a scorecard suite, a `compare` input or a live network test.

## Measured costs

**More objects cost space and traffic even at the same logical size.**
At 1 MiB, switching from 32 KiB to 1 KiB leaves increased the count
from 43 to 1,365 objects. Both networks used 443,106 more durable bytes
and 2,187,784 more interface bytes for placement. In contrast, growing
the corpus from 1 to 4 MiB at 43 objects reduced the storage ratio from
3.014 to 3.003 bytes per useful byte.

The [local estimates](#read-the-estimates) below are medians over five
paired seeds. Direct and simulated Tor gave the same medians separately
on the calibration rows. All costs are in bytes (B). The read slope
uses requested bytes, **not** total collection size.

| Cost | Reference | Residual F | B/byte | B/object | B/peer | B/extra hour |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mean durable | 6,305,771 | -200.57 | 3 | 337.57 | 0 | 0 |
| Initial transfer | 8,460,104 | -52,666.10 | 4 | 1,658.10 | 6,608 | 0 |
| Background | 3,276 | 2,412 | 0 | 0 | 108 | 3,276 |
| Four reads | 533,712 | 5,727.76 | 2 | 29.33 | 274.91 | 0 |

At the reference shape, three copies cost 14,315 B beyond the leaf
content: 14,280 B of framing and links plus 35 B of pin metadata.
Placing the two remote copies cost 71,496 B beyond their content on
both ends of the links. Adding eight peers cost **51,072 B more**
for placement at 85 objects than at 43. A single per-object charge
misses that interaction.

| Other measurements (medians) | Direct | Simulated Tor |
| --- | ---: | ---: |
| Reference placement time, virtual seconds | 9.24 | 100.27 |
| Background with no reads, B in one hour | 3,276 | 3,276 |
| Background at 32 peers, B in one hour | 5,868 | 5,216 |
| Background at eight peers, B in 24 hours | 78,624 | 78,078 |
| Five contributors, stored B/useful B at targets 2 / 3 / 5 | 4.918 / 4.980 / 5.011 | 4.949 / 5.011 / 5.011 |
| Total protocol state at 5 / 8 / 16 / 32 peers, B | 292 / 580 / 2,052 / 8,068 | 292 / 580 / 2,052 / 8,068 |

Each host knows every other peer. The maximum index size grew from
5 to 32 entries per host; community state grew roughly quadratically.
These are canonical protocol bytes, not heap sizes. Reconciliation
takes time, so not every network fits the same number of passes in
a day. A copy target is not a cap: concurrent pulls can overshoot it.
With 50% sharing, retirement reclaimed only 1,590 B instead of
199,332 B on each network. The other path still needed the old leaf.

The paired read slope ranged from 242.18 to 432 B per peer on each
network. The other calibration slopes did not vary across these seeds.
The retry pair verified all four reads and paid 576 B for 16 extra
requests on each network. Both reserved 3 MiB cases matched all four
predictions to the byte across all seeds on both networks. This supports
interpolation for these trees, not extrapolation to larger networks,
months of churn or different demand.

**Follow-up:** [HE-10](./scale-experiment.md#where-the-model-fails)
extends the reserved comparison to requests, placement time and uplink
queues. Matching byte counts did not predict how long frames waited.

## Reproduce

From the repository root, use a release build. The first command runs
one pair of networks. Omit `--seeds` for all five pairs (`1000..=1004`).

```sh
cargo run --release --locked -q -p collective-sim-cli -- \
  hosting-experiment --seeds 1000 --output "$TMPDIR/one.json"
cargo run --release --locked -q -p collective-sim-cli -- \
  hosting-experiment --output "$TMPDIR/hosting.json"
shasum -a 256 "$TMPDIR/hosting.json"
cargo test --release --locked -p collective-sim-cli \
  --bin collective-sim-cli --test sim_cli_e2e hosting -- --include-ignored
```

Each pair runs 27 cells on direct and simulated Tor links, each with
and without observation. A safety, replay, accounting or convergence
failure stops the run. Stderr reports local wall time and, on macOS and
Linux, CPU time and peak resident set size (RSS). These include the
replays and report writing, not compilation. They never enter the JSON.

The five-seed release run on macOS arm64, Rust 1.100.0, took 497.58 s
wall time and 497.14 s CPU, with peak RSS 72,843,264 B. The 1,212,972 B
report is reproducible, not a committed baseline. SHA-256 digests:

```text
plan    542636d81d2a503a3b9d4e872c308254fc821ae0a281d7b3e58b65bf1fd8b3b5
direct  f2574ac3d27e3ba23e05257770993d44f41cd4f70b9cec1fb7cc8cfa66a16c46
tor     b8a3115014ba11d38ec817964fbb34531ec72bb222aaa9b026783ff2c831b63b
report  3aa9ce63b838deeeccb7bcd60e2cb3fd7c2691f75a525715d0de5c7d243c1676
```

## Calibration set for HE-10

Read `plan` first. In `profiles.direct.runs` and `profiles.tor.runs`,
match `cells` by name within the same seed. `scenario_manifest_sha256`
covers the canonical pretty JSON of the embedded manifest.
`plan_sha256` covers the compact canonical plan. Each run also records
the simulator trace fingerprint. Keep the two networks separate.

The reference has 32 uncompressed 64 KiB leaves, 2 MiB in all. Branches
have up to four children. Count all distinct objects, including branches.
Slot 0 publishes and pins the only initial copy. Slots 0-2 contribute
8 MiB each to a target of three copies. The other five peers contribute
nothing. All use broadband, seeded peer order and no read cache. Allow
one retry per peer. After 70 minutes for placement, measure one hour
with discovery every ten minutes after a pass. Slot 3 requests leaves
0, 1, 0, 1 at minutes 1-4. The reference has no edits.

| Role | Matched changes |
| --- | --- |
| Calibration | 1, 2, 4 MiB at 43 objects; 22, 43, 85 objects at 2 MiB; 5, 8, 16 peers with the same three disks; 1 and 6 hours with the same four reads. |
| Sensitivity | 1 KiB leaves at 1 MiB (depth five instead of three), 1 MiB leaves at 2 MiB, 85 objects at 16 peers, 32 peers, 24 hours, zero reads and a mobile reader. |
| Retries | Replace one idle peer with a simulated peer that silently drops object requests. Try it first in configured order with a two-second timeout. Compare `retry` (one retry) only with `timeout` (none) to isolate the extra charge. |
| Placement | Add disks 4 and 5 at eight peers. Compare targets 2, 3 and 5 on these five disks. Count what actually flushed, not the target. |
| History | With and without 50% sharing, keep the original, edit leaf 0 at minute 15, or also retire the old root at minute 35. Collect unreferenced objects immediately. Remove old logical bytes after five more minutes. |
| Validation | Reserve `check_size` (32 x 96 KiB) and `check_shape` (48 x 64 KiB) before fitting. Both are 3 MiB, absent from all other runs. Neither uses protected scorecard Holdout. |

Sharing reuses four entire subtrees under a second parent in rotated
order. A reused leaf still counts at each logical position, but only
once per disk. `initial` gives the measured counts and raw object bytes
before replication. `retirement` separates reclamation from post-grace
storage and useful byte-time.

**Unsupported means unknown.** These rows have a reason, no manifest
and `null` results. Never substitute zero or apply a fitted rate.

- `infeasible`: five copies on three disks, or exactly 99% sharing in
  whole four-leaf subtrees across 32 positions.
- `resource_capped`: 32 MiB and 1 GiB exceed the trial's 4 MiB limit.
  At 1 MiB per leaf, 1 TiB needs 1,048,576 leaves (Stage 2 allows
  65,536). The 100, 1,000 and 10,000 peer cases exceed the 32-host
  storage observer. Each exact pass allows at most 1,024 leaves,
  65,536 attempts and one million simulator steps.
- `model_only`: 7, 30 and 90 days. The longest measurement is 24 hours.
  Recurring work and churn over months need separate evidence.

## Read the estimates

`costs` uses community bytes, not packets or money. Storage is
[durable byte-nanoseconds](./storage-experiment.md) divided by measured
nanoseconds. Include framing, links, pin metadata, history and
unreclaimed objects. For traffic, count honest TX plus RX, including
control, failed requests and retries. Use [cause](./traffic-experiment.md#which-work-pays)
to separate initial placement during warmup from measured maintenance
and requested reads. Warmup maintenance and measured edit traffic
remain separate in `traffic`. Do not add overlapping retry, failure
or control counters again. `reads` also shows caller-only charges and
verified useful bytes.

For each cost and paired seed, `analysis` estimates:

```text
F + b * bytes + o * physical_objects + p * peers + h * (hours - 1)
```

Use logical bytes except for reads, which use offered leaf bytes.
`b`, `o`, `p` and `h` are differences between the calibration endpoints
divided by the change in that factor. Subtract `b` times the change in
offered bytes before computing `o`: at the same corpus size more leaves
mean smaller requests. `F` is the residual at the reference, not a
zero-host bill. It can be negative when peer and object effects overlap.
`reference_overhead_bytes` keeps the reference shape and subtracts only
the proportional charge.

Each summary gives values in `seeds` order, their nearest-rank median
and observed range, not a confidence interval for other workloads.
Sensitivity deltas subtract `paired_with`. The interaction subtracts
the cost of adding eight peers at 43 objects from the same change at
85 objects. Neither feeds the fit. `validation_passed` requires both
reserved predictions within 5% of measured cost on **every** seed for
that metric and network. This interpolation check is not a scorecard floor.
