# Did the same readers get their pages?

`resilience-experiment` pairs clean and degraded service on a generated
public collection. It collects [Dimension 6 inputs](../../../../docs/adrs/0034-qualifying-scorecard-dimensions.md#d6-resilience-under-adverse-conditions-attack_survival).
To measure the differences, [score the pairs](#score-the-pairs) instead.
To see just the inputs, run from the repository root:

```sh
dir=$(mktemp -d "$TMPDIR/service.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- resilience-experiment smoke \
  --output "$dir/pairs.json"
```

Use a new output file. `smoke` runs five ordered seeds (`1000..=1004`)
on `direct` and simulated `tor`. Replace `smoke` with `full` for 20
(`10000..=10019`) and an additional mixed `dual` profile. No Holdout,
live connections or user data. Neither command changes Stage 2. Keep
these reports out of `compare`, `record` and `history`.

## What changes in each arm?

In `profiles[].draws[]`, compare each `paired` entry with `clean` from
the same draw. Every arm starts empty, publishes the same two-leaf
graph, edits it at 65 seconds and loses the publisher at 115 seconds.
Five readers each make six cold reads, including two close together
during the interruption. The [five connection classes](./fairness-experiment.md#score-fairness-by-cohort)
stay fixed. On `direct`, the Tor-only reader has no compatible route.
Its attempts remain visible and unsuccessful.

| Paired entry | Difference from clean |
| --- | --- |
| `no_fault` | None. Every observation and trace fingerprint must match. |
| `interruption` | The outbound-only home reader loses all routes from 30 to 46 seconds. It stays online. |
| `invalid_and_silent_replies` | Two additional simulated peers return damaged initial objects or fail to reply. Neither counts toward honest service, capacity or durability. |
| `correlated_provider_loss` | Both initial providers lose service to the rest of the group from 30 to 135 seconds. They can still reach each other until the publisher leaves. |

`workloads` follows `seeds` order. `inputs` identifies the workload and
derived [link settings](../../../../scenarios/profiles/README.md).
Instead of drawing delays in call order, fix one round-trip delay per
access class and one simulated Tor setup and round-trip delay per seed.
Use the mobile loss probability to select one-second intervals when calls
involving mobile hosts lose their replies. This synthetic approximation
keeps a retry from changing the next reader's link draws.

## Read one observation

`observations` contains absolute counts, bytes, nanoseconds and exact
`[numerator, denominator]` pairs. The measurement spans seconds 15 to
160. `replay_sha256` covers the matched observations, not a second sample.

- `opening_speed.outcomes[].seq` indexes `workload.requests`. A verified
  read after the two-second service target but within the nine-second
  read limit is `late_verified`. A deadline miss fails. Failed calls,
  retries and transmissions with no reply count separately from logical
  reads. Censored percentiles are null; individual elapsed times remain.
- `durability` counts verified objects flushed to distinct simulated
  stores, not peer names or independent physical replicas. Stores 0 and
  1 share a failure domain. A late repair cannot clear the 130-second
  deadline. `edit_cost` keeps the separate 90-second edit deadline.
- `hosting_cost` charges honest sends and receipts. `fairness` uses the
  [sender bill](./fairness-experiment.md#join-the-sender-bills) and
  explains unavailable ranks. Never add the two measures.
- `connectivity` records online intervals without a route to any other
  honest peer, not timeouts or observed bans. `occupancy` tracks outbound
  request slots, including unfinished work at the cutoff.

See `unsupported_adr_0012` for gaps against the [Stage 3 contract](../../../../docs/adrs/0012-threat-model-and-privacy-goals.md#stage-3-scorecard-inputs-for-adr-0008).
In particular, Full does not model the standard 20% mix, shared-storage
identities, streaming, censorship resistance or private collections.

## Score the pairs

Run the [advisory report](./reports.md#opt-in-product-evidence) from the
repository root. It generates the same inputs itself:

```sh
dir=$(mktemp -d "$TMPDIR/resilience.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- product-evidence collect \
  --case resilience-v1 --suite pr_smoke --output "$dir/service.json"
cargo run --locked -q -p collective-sim-cli -- product-evidence validate \
  --case resilience-v1 --suite pr_smoke --candidate "$dir/service.json"
```

For the 20 public Full seeds and mixed links use `--suite nightly` in
both commands with a fresh file. This runs no workflow or Holdout.
In `interruption`, the outbound-only reader completes four of six
requests instead of six. The overall loss is 6.67 percentage points
(pp), but `worst_cohort_read_success_delta` is **-33.33 pp**.

| Example | Verified, clean to interrupted | Isolated, clean to interrupted |
| --- | --- | --- |
| `direct`, 1000 | 24/30 to 22/30 | 2/12 to 3/12 |
| simulated `tor`, 1000 | 30/30 to 28/30 | 0/12 to 1/12 |
| `dual`, 10000 | 30/30 to 28/30 | 0/12 to 1/12 |

Find the `attack_survival` rows by `measure.profile`, `arm` and `metric`.
On each `read_success_rate` row, `observations[].resilience` shows the
community and all five cohorts. The `clean` row also holds the workload,
the [observations](#read-one-observation) in `run` and `unsupported_adr_0012`.
Other rows refer to that draw by hash. `no_fault` references the identical
clean observations. Replays check every arm, never add samples.

- Count each online honest host once for `honest_peer_isolation_rate`.
  Isolation takes **more than five continuous seconds** without a route
  to another honest host. Do not add short gaps or count sleep. A host
  that departs counts only for its time online. On direct links both
  Tor-only hosts start without a route. No eligible hosts means `null`.
- `longest_slot_occupation_ms` measures one outbound request, not a
  whole read. `censored_at_end` counts unfinished holds, measured only
  through cutoff. `peak_slot_use` is the largest simultaneous count on
  **one** host, not the sum of peaks at different times.
- For Dimensions 1–5, check `resilience.clean` and `degraded` together.
  `value` gives degraded divided by clean for times and costs, or the
  change in pp for rates and utilization. A zero cost control gives
  `resilience.difference` in the original unit, not a multiplier.
  Censored latency, missed recovery and unavailable observations prevent
  a summary over just the surviving seeds. Look for `FAILED` and
  `lower_traffic_with_fewer_reads` before interpreting lower costs.

Corrupt acceptance, storage over budget, lost pins and replay drift
fail the command. There is no performance floor or real-world verdict.
