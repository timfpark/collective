# Which hosts paid for the uploads?

Replay the synthetic [Stage 2 smoke workload](../../../../scenarios/smoke/stage2-edits-and-departures.json)
on direct and simulated Tor links:

```sh
cargo run --locked -q -p collective-sim-cli -- fairness-experiment \
  --seeds 1000 --output "$TMPDIR/fairness.json"
```

Omit `--seeds` for all five smoke seeds or `--output` for the host table
alone. Each run must match a fresh unobserved run, including the trace,
protocol state, traffic, scores and safety checks. This supplies inputs
for [Dimension 5](../../../../docs/adrs/0034-qualifying-scorecard-dimensions.md#d5-fairness).
It does not score fairness, set a floor or change Stage 2 `compare`.

## Join the sender bills

In `fairness_experiment` JSON (schema 1), read `runs[].measurement.per_host`.
Match the scenario and link profile hashes, seed, trace fingerprint,
`t_warm_ns`, `t_end_ns` and numeric `host` with the
[traffic report](./traffic-experiment.md). Keep profiles separate.
The slot lasts across restarts. Each of the 20 slots has a row, even if
it never sent anything or its disk was lost.

- `egress_bytes` equals `traffic.per_host[].measurement.total.tx_bytes`.
  Count a request at its caller and a reply at its responder. Control,
  repair, retries and bytes sent before a drop all count once. The sum is
  `sender_only_bytes`. Never add `ingress_bytes` or the traffic categories.
- `online_ns` counts time running, including for outbound-only readers.
  For serving shares, `eligible_online_ns` keeps that time only for honest
  replication participants with inbound access, positive `budget_bytes`
  and a finite positive `uplink_bps`. Keep idle contributors. The store
  budget alone does not mean a reader participates. Use actual inbound
  eligibility, not the cohort name: the same home can accept connections
  on simulated Tor but not on direct links.
- `peak_live_bytes` and `peak_durable_bytes` include the opening state
  and all changes through the cutoff, even unflushed writes lost in a crash.
  `pinned_count` and `pinned_evictions` use the final check or the check
  just before departure. Losing the disk is not an eviction.

## Recover a rolling minute

Use integer nanoseconds. Choose **any** start `a` with `t_warm_ns <= a`
and `b = a + 60,000,000,000 <= t_end_ns`. Sum the overlaps of `[a,b)`
with the disjoint `[start,end)` pairs in `online_intervals_ns`. Keep the
window for peak utilization only if the sum is at least 30,000,000,000 ns.
Use all honest hosts for utilization, not just eligible contributors.

Each `upload_spans` pair is `[start_ns, bytes]` at the host's uplink
rate. The first span can start before warmup. For a finite rate, its
cumulative charge at `t` is:

```text
F(t) = min(bytes, floor(max(0, t - start_ns) * uplink_bps / 8000000000))
```

Sum `F(b) - F(a)` across spans. Do not round the window duration to
seconds or charge an entire transfer at completion. Available bytes are
`uplink_bps * online_ns / 8000000000`; keep the product exact as in the
full-window `capacity_bps_ns`. A zero rate denotes an unlimited test
link: capacity is `null`, and sends are instantaneous in `[a,b)`, also
including `b` at the final cutoff.

No eligible window, no traffic or an empty denominator is not a fairness
score of zero. Missing observations, mismatched counters or more than
4,096 combined online intervals and upload spans per host fail collection.
See the [worked burst across a minute boundary](../../src/stage2/observer/fairness/tests.rs).

## Score fairness by cohort

For verified file reads, [compare the burden across two homes](./personal-web-experiment.md#verify-file-access-across-two-homes).
That case uses the same scorer on its own physical disks and transfers.

Can the same traffic bill hide an overloaded home? Collect the separate
[advisory report](./reports.md#opt-in-product-evidence) from the repository root:

```sh
dir=$(mktemp -d "$TMPDIR/fairness.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- product-evidence collect \
  --case fairness-v1 --suite pr_smoke --output "$dir/load.json"
cargo run --locked -q -p collective-sim-cli -- product-evidence validate \
  --case fairness-v1 --suite pr_smoke --candidate "$dir/load.json"
```

`pr_smoke` offers 16 reads, 15 of the same leaf, to ten simulated hosts.
The burst crosses the first minute boundary. Five ordered seeds run on
`direct` and simulated `tor` separately. For the larger case, use
`--release` after `cargo run`, `--suite nightly` and a fresh file. It
offers 48 reads in three waves to 20 hosts, with initial announcements
and shuffled peers. It uses the public Full seeds `10000..=10019` and
adds a separate `dual` profile. Both use generated data and the ordinary
host. Neither runs Holdout, changes allocation or sets a fairness floor.

Read `capacity_share_p10`, `capacity_share_p50`, `capacity_share_p90` and
`busiest_capacity_adjusted_share` as multiples of proportional service.
A host with 25% of the available upload capacity sending 40% of the
bytes scores 1.6x. Rank hosts within
each cohort **after** calculating their shares across all eligible hosts.
Idle contributors count as zero when others sent bytes. For sustained
and rolling peak utilization, check **all** honest uplinks, including
readers and outbound-only hosts.

| Cohort | Direct inbound | Tor inbound | Dual inbound |
| --- | --- | --- | --- |
| `fiber`, `broadband` | Yes | Yes | Yes |
| `mobile` (lossy) | No | Yes | Yes |
| `nat_broadband` | No | Yes | No |
| `tor_only` | No route | Yes | Yes |

In the `honest_egress_bytes` row, each observation's `fairness` holds
the source `run`, `diagnostics` and `read_results`. Check `run.measurement`
against `run.stage2_wire` by slot. `diagnostics` lists serving exclusions,
idle counts, per-host peak minutes and remaining live and durable space.
Zero budget or no participation means read-only. `zero_capacity` denotes
an unmetered link, not an idle one. Within each class, serve/consume
percentiles exclude zero receipts and storage percentiles use peak durable
bytes over positive budgets.

Other rows reference that run by digest. `sample` counts hosts, not read
attempts. Missing capacity, traffic or qualifying minutes leave `value`
null with `fairness.unavailable_reason`. Check failed reads and censored
latency alongside load: failing to deliver a page can save bytes too.
Replay never adds a sample. Bad bytes accepted, lost pins, budget excess,
accounting gaps or replay drift fail collection.
