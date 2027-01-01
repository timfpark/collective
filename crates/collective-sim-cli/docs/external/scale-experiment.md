# Can a cost estimate replace the simulation?

`scale-experiment` (HE-10) checks a cost-only model on small trees where
we can also run the real hosts. It separately measures **selected reads**
at larger scales. Neither result is a scorecard input. All data and
links are synthetic. No live network, user files or disk stores.

## Where the model fails

**Earlier result:** [HE-09](./hosting-experiment.md#measured-costs)
found that the cost of placing objects depends on peer count as well as
size. HE-10 extends its two reserved 3 MiB tests. Matching storage and
traffic does not mean the model predicts queues.

**Do not use the model to project whole-graph costs.** Across seeds
1000 through 1004, the model missed the wait limit in 10 of 10 direct
observations and 4 of 10 simulated Tor observations. It changed the
ordering of the two trees by wait time on four seeds on each network.
Even the direction of the difference was uncertain. On direct seed
1001 it predicted a negative wait. Keep that failed prediction visible;
zero would imply an idle queue.

| Largest absolute error on either reserved tree | Direct | Simulated Tor |
| --- | ---: | ---: |
| Mean durable bytes | 0 | 0 |
| Total interface bytes | 0 | 0 |
| Requests | 0 | 0 |
| Initial placement, ns | 599,322,857 | 264,498,522 |
| Uplink queue wait, ns | 1,082,773,607 | 116,322,077 |

Placement timing stayed inside its limit. The reserved runs agreed on
pulls and failures and replayed exactly. Outside that pair the retry
case changed both decisions and failures on every seed. More peers
also changed the failure counts. Do not use a good byte estimate to
infer which requests will succeed.

## Reproduce

On macOS or Linux, from the repository root:

```sh
dir=$(mktemp -d "$TMPDIR/he10.XXXXXX")
cargo run --release --locked -q -p collective-sim-cli -- \
  scale-experiment --run-dir "$dir" --seeds 1000
cargo run --release --locked -q -p collective-sim-cli -- \
  scale-experiment --run-dir "$dir" --check
```

Omit `--seeds` on a new run for all five pairs (`1000..=1004`).
Each seed runs 14 whole-graph cases and three sparse cases separately
on direct and simulated Tor links. Each case runs twice. To compare one
pair with a separate HE-09 invocation and exercise resume:

```sh
cargo test --release --locked -p collective-sim-cli \
  --bin collective-sim-cli --test sim_cli_e2e scale -- --include-ignored
```

`manifest.json` freezes the v1 recipe, seeds, profile and scenario hashes,
resource limits and error rules before measurement. To replay from scratch,
copy **only** this file into a fresh directory and pass that directory to
`--run-dir`. With the same executable, compare `report.json` byte for byte.

Stop with Ctrl+C. Rerun with the same directory to finish missing cells,
not to restart a host halfway through a transfer. A `.partial` file is
never evidence. Each completed cell binds the executable, manifest, seed,
profile, case and result by SHA-256. Keep those files. `--check` verifies
the complete set and recomputes the report without running simulations.
Missing cells under a finished report, incompatible inputs, extra files,
truncation or a replay mismatch are errors. Hashes check consistency, not
authorship. A valid **unsupported** finding is not a command failure.

## Read the calibration

Under each profile, `exact_runs[].he09` uses the [HE-09 inputs](./hosting-experiment.md#calibration-set-for-he-10),
including `check_size` (32 x 96 KiB) and `check_shape` (48 x 64 KiB).
`he09_row_sha256` covers the original compact, sorted JSON row. The
observed run must match the ordinary replay exactly, including its trace.
Storage and traffic must reconcile to the byte. No tolerance applies to
these checks.

`calibration` fits [paired differences](./hosting-experiment.md#read-the-estimates)
on the eight calibration rows only, per seed and network. Use logical
bytes for the size term. For traffic add half the requested payload:
two remote placements and one read each pay at both ends. Round the
prediction to the nearest unit. Test each reserved case independently.

| Output | Measurement | Allowed absolute error |
| --- | --- | ---: |
| Storage | Mean community durable bytes in the measurement hour | 1% |
| Traffic | Honest sent plus received bytes, including warmup | 5% |
| Requests | All honest attempts, including failures and retries | 5% |
| Timing | Nanoseconds until initial placement converges | 10% |
| Queueing | Sum of frame waits for honest sender uplinks, including warmup | Greater of 10% and 1 ms |

Compare the error with the percentage of the **measured** value. The
reported uncertainty around a prediction uses `abs(prediction) * r / (1-r)`
for fractional tolerance `r`, rounded up, never below the absolute
allowance or an observed miss. Differences at or below the sum of both
uncertainties are inconclusive. These are not confidence intervals.

Flag a different ordering, including a tie, even for an inconclusive
difference. Check the assumptions that only slots 1 and 2 each pull
every object, no budget stop or retry occurs, all four reads complete
and failure counts match the reference. Any disagreement or missed
limit on either reserved case on any seed rejects the model for that
profile. The peer/object interaction, 32 peers, 24 hours and retry
cases are diagnostic only, never a basis for extrapolation. No model
chooses a candidate or establishes permission, integrity, independent
replicas or durability.

## What actually ran at scale

`exact_runs[].sparse_reads` uses a single source and uncached requests
for known public leaf identifiers. Each request crosses the simulated
link with real bytes. The client verifies the content identifier (CID)
and envelope; the driver compares the reply with the generated bytes.

| Independent case | Offered work |
| --- | --- |
| `tib_reads` | Address 1,048,576 leaves of 1 MiB each by position. Generate only the first, last and one seeded interior leaf in each half. Read one every 15 minutes. |
| `population_reads` | One source and 9,999 distinct readers. Each reads one 64 KiB leaf. Start nine at a time in 1,111 evenly spaced groups over one hour. |
| `quarter_reads` | One reader requests the same 64 KiB leaf hourly for 90 days. Jump over idle time. |

Only the sampled objects and their pins count toward `sample_storage_bytes`.
`sum_wave_duration_ns` sums time from each group start to its last reply,
not idle gaps. Uplink waits exclude serialization, propagation and Tor
circuit setup. `whole_graph_projection` is always `null`. The trial does
not verify a 1 TiB root, run all-to-all discovery, model months of repair
or combine the three scales.

Run one simulation at a time. Keep at most four generated leaves, an
8 MiB source budget, zero reader storage and nine concurrent requests.
The [whole-graph limits](./hosting-experiment.md#calibration-set-for-he-10)
still apply. Each pass allows one million simulator steps. Before saving
each pair, reject more than 60 CPU seconds for that pair or process peak
resident memory above 384 MiB. These are observation limits, not OS
allocation caps. Stderr reports process costs outside replay.

| Measured per sparse pass, five seeds | Verified requests | Sent bytes on either profile | Max steps, direct | Max steps, Tor |
| --- | ---: | ---: | ---: | ---: |
| 1 TiB logical | 4 | 4,194,592 | 84 | 124 |
| 10,000 peers | 9,999 | 656,014,392 | 193,317 | 293,156 |
| 90 days | 2,160 | 141,713,280 | 43,201 | 64,801 |

Received bytes matched sent bytes on each profile. The four sampled
archive leaves and their pins used 4,194,588 B. The five-seed release
run (macOS arm64, Rust 1.100.0) completed 170 replayed cells in 359.87 s
wall time, 358.62 s CPU, with 162,070,528 B peak resident memory. The
6,033 B manifest's compact sorted JSON SHA-256 is
`eda56bd68b5a6c931afa760338b55b83ac2470cecb600f0ad2485ab039142010`.

**Follow-up:** [HE-11](./personal-web-experiment.md#what-ran)
extends the four-position read to each of Sam's decimal collection sizes
and to mixed links. It does not extend the calibration or predict a
monthly network bill.
