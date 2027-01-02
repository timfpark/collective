# Stage 2 lifecycle and measurement

[`config/stage2`](../../src/config/stage2.rs) validates schedules, including
quiet edit windows. [`runner/lifecycle`](../../src/runner/lifecycle.rs)
registers temporary outages, permanent departures, edits, and retirements.
The [runner](../../src/runner/mod.rs) snapshots before events at `t_warm`
and drains events **through** each repair deadline before scoring that wave.

## Replay a synthetic calendar

The [calendar generator](../../src/runner/lifecycle/calendar/schedule.rs)
expands half-open windows on isolated `calendar-v1` streams. At a tie,
disk loss wins over everything, crash over reboot, and absence over an
awake window. Restart into the current power state. Merge network cuts
per link independently of sleep. Register actions in `Action` order, then
by host slot, before sampling at the same instant.

Only the [driver](../../src/runner/lifecycle/calendar/mod.rs) knows the
schedule. Rebind the read-only handler after boot. Pass only `Observation`
to the sampler, never a cause or next return. Snapshot traffic before
each period boundary. The [evidence writer](../../src/runner/lifecycle/calendar/evidence.rs)
publishes a pair only after fresh runs agree. See the [reproduction
steps](../external/calendar-experiment.md) and run the separate process
test explicitly:

```sh
cargo test --locked -p collective-sim-cli --test sim_cli_e2e calendar \
  -- --ignored
```

For [blog catch-up](../external/catch-up-experiment.md), `during_absence`
expands one away window through the return instant. Include the wake
at day 90 without extending the ordinary calendar's scoring period.

## Compare correlated availability

The [population recipe](../../src/runner/lifecycle/calendar/population/fixture.rs)
uses the same half-open windows and link cuts. Keep the clock, contact
order and profile-specific aliases on separate random streams. The
[driver](../../src/runner/lifecycle/calendar/population/mod.rs) hashes the
offered order before filtering contacts. Resolve aliases below the reader
to one simulated disk. Close a period before applying actions at its end;
apply all actions before probing at that minute.

Only [the scorer](../../src/runner/lifecycle/calendar/population/score.rs)
joins actual power, both directions of each route, headroom and shared
failure domains. [History](../../src/runner/lifecycle/calendar/population/history.rs)
gets only the calendar's `Observation`, never a missing sample, outage
cause, group or next transition. See the [paired cases and replay](../external/population-experiment.md)
and run the [microcases](../../src/runner/lifecycle/calendar/population/tests.rs)
and [process tests](../../tests/sim_cli_e2e/calendar.rs) together:

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  --test sim_cli_e2e calendar -- --include-ignored
```

## Count storage and surviving data

- [`SamplingLocalStore`](../../src/stage2/observer.rs) wraps `SimLocalStore`
  and notifies the observer through a weak reference after successful flushes.
  Flush and lifecycle callbacks update the
  [durable storage timeline](../../src/stage2/mod.rs) without adding timers
  that would change the trace.
- Keep logical corpus bytes (`U_corpus`) separate from stored bytes. A
  [shared DAG](../../src/config/dag.rs) can have multiple logical positions
  for one physical content identifier (CID). Unchanged positions count once
  across retained editions. Retirement can change the corpus after a grace
  period without reclaiming any physical bytes.
- [`survival`](../../src/stage2/survival.rs) verifies each occurrence's own
  root-to-leaf path in the union of flushed, CID-verified objects on surviving
  honest hosts. Another path to the same leaf cannot replace a lost parent.
  [`placement`](../../src/stage2/placement.rs) bounds the repair target by
  surviving capacity and mandatory pins.

## Observe the whole-DAG control

[`storage-experiment`](../external/storage-experiment.md) keeps the
[last charges per disk](../../src/stage2/observer/storage.rs), not object
histories. Charge the preceding interval before replacing a snapshot.
Use the driver's uncompressed leaf lengths and exact edition paths,
not a payload parser on the blind host. Physical retirement and logical
grace are separate. Refresh volunteer annotations after the editor
tracks the new root and after retirement drops tracking, even without
another flush. The [report](../../src/stage2/observer/storage/report.rs)
reconciles both windows with [hosting cost](../../src/scorecard/hosting_cost.rs).
See the [draw, lifecycle and retirement tests](../../src/stage2/observer/storage/tests.rs).

[`replica-experiment`](../external/replica-experiment.md) uses the locked
smoke DAG, not shard placement. [`Timeline`](../../src/stage2/observer/replicas.rs)
samples existing storage boundaries plus sleep, wake and retirement.
Only the last state at one instant earns time. Keep the original verified
length even at zero copies. A retirement ends the requirement immediately,
independent of corpus grace or physical reclamation.

Only the scorer knows the disk and site map. The [wire tap](../../src/runner/wire.rs)
checks replies to the named observer's existing object requests without
issuing probes. Keep this evidence separate from the actual inventories.
The [report](../../src/stage2/observer/replicas/report.rs) requires identical
`SeedRunResult`s with observation off and on. See the [boundary tests](../../src/stage2/observer/replicas/tests.rs)
and [cross-process audit](../../tests/sim_cli_e2e/stage2_dag.rs).

## Attribute traffic

[`AttemptScopedTransport`](../../src/runner/wire.rs) wraps `SimPeerTransport`
and uses the counter active while polling a read. Hosting cost counts all
honest traffic, separating payload transfers (`OP_GET_OBJECT` and
`OP_GET_SHARD_OBJECTS`, plus the experimental `OP_GET_RECOVERY_FRAGMENT`
via [`is_control_plane_op`](../../src/stage2/mod.rs))
from control traffic and counting overlapping repair intervals only once.
Edit windows use unscoped traffic so normal replication and control bytes
count, but unrelated reader requests and replies do not.

For [`traffic-experiment`](../external/traffic-experiment.md), carry the
read sequence, edit or initial announcement only while polling that work.
The [probe](../../src/traffic/mod.rs) matches background requests to the
observer's exact publication targets at issue time. Keep a retry with
its first cause even if the goal closes in flight. Never infer the cause
from a repair window.

Cut the [request meters](../../../collective-sim/src/network/telemetry.rs)
at the same events as warmup, departure, propagation and deadline
snapshots. Freeze before teardown. The [report](../../src/traffic/report.rs)
checks per-host operations, eligible readers, edit windows, individual
waves and their union before writing. See the [overlap and failure cases](../../src/traffic/tests.rs)
and [attempt join test](../../tests/sim_cli_e2e/stage2_dag.rs).

## Separate scale effects

The [hosting plan](../../src/hosting/plan.rs) labels exact, infeasible,
resource-capped and model-only rows before constructing a scenario.
Only exact rows enter the [driver](../../src/hosting/mod.rs). Run the
ordinary whole-DAG host twice, once with both observers and once without.
Reconcile storage in both windows and traffic by cause, not just operation.
Keep process timing and peak memory outside the deterministic report.

The [estimator](../../src/hosting/analysis.rs) pairs by profile and seed.
Use the observed physical count, not the leaf count. Adjust whole-leaf
reads for offered bytes before taking the object difference. Never use
validation cells to fit terms. See the [input and isolation tests](../../src/hosting/tests.rs)
and [release replay command](../external/hosting-experiment.md#reproduce).

## Check a cost model

The [HE-10 driver](../../src/hosting/scale/mod.rs) freezes the recipe
and tolerances before running a cell. Check every existing cell against
its build, recipe and slot before publishing new ones. The [evidence
helpers](../../src/evidence.rs) publish complete files without replacing
earlier observations. [Process limits](../../src/filesystem/corpus/benchmark/measure.rs)
gate publication but never enter the replay digest as measurements.

For [calibration](../../src/hosting/scale/calibration.rs), derive object
counts from the input tree. Compare with the actual distinct count and
use only HE-09 fit rows for slopes. Sum the simulator's [uplink waits](../../../collective-sim/src/network/queue.rs)
at the closing cut, including warmup. They participate in replay, not
ordinary scores. See the [negative tests](../../src/hosting/scale/calibration/tests.rs).

The [sparse reader](../../src/hosting/scale/reads.rs) instead requests
known leaf CIDs from one source. Stream totals and a schedule digest;
never synthesize a root or hand a size to a host as an object. Check
both interfaces against encoded requests and real replies. See the
[reproduction and resume instructions](../external/scale-experiment.md#reproduce).

## Account for two homes

For HE-20 and HE-21, start at [`hosting::personal_web`](../../src/hosting/personal_web/mod.rs).
Use [Workload](../../src/hosting/personal_web/workload.rs) for the same
daily offers, payloads and input hash. [Window::intervals and Workload::month](../../src/hosting/personal_web/month.rs)
reuse population hours, not future information available to a host.
Reserve all five collections together. Keep the post-loss feasibility
answer separate from the surviving inventory.

The [small trial](../../src/hosting/personal_web/bounded.rs) closes both
interfaces after each serial operation. [Accounting](../../src/hosting/personal_web/accounting.rs)
integrates the preceding state before changing a holding. Reconcile each
axis before export. Do not combine `Service::Unsupported` with measured
charges. [Coverage](../../src/hosting/personal_web/coverage.rs) tracks
both objectives even with an open deficit at the cutoff. See the
[JSON keys and units](../external/personal-web-experiment.md#json-contract-for-he-20-and-he-21).

The [W2 path driver](../../src/filesystem/corpus/homes/network.rs) shares
the bounded roster and blind pull, not the monthly accounting. Apply
[sparse replica changes](../../src/stage2/observer/replicas.rs) by physical
store and use HE-11 homes, not adjacent slots. Only the driver knows
the expected holdings. Give the reader a citation and static contacts,
never a provider for a particular object. See [product scoring](./scoring.md#register-product-evidence).

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  --test sim_cli_e2e -- --include-ignored hosting::personal_web \
  stage2_dag::personal_web_experiment
```

## Join repair decisions to costs

[`repair-experiment`](../external/repair-experiment.md) enables the
traffic, replica and storage observers together. The [local log](../../src/traffic/repair/mod.rs)
joins unscoped calls to the [host's decisions](../../../collective-host/docs/internal/replication.md)
within each serialized reconciliation pass. Order inventory boundaries
against events on the same tick without adding timers. Capture at most
65,536 events, 512 boundaries and 4,096 sparse replica records. Fail on
overflow rather than sampling or changing a host result.

Only the [scorer](../../src/traffic/repair/score.rs) joins actual holdings,
adjacent-slot failure domains and later wakes. Open clocks from losses,
not requests. Bill a residence from its first verified durable appearance,
not receipt, and reassign surplus when a copy disappears. The
[report](../../src/traffic/repair/report.rs) keeps overlapping labels out
of the totals. See the [fault and missing-charge tests](../../src/traffic/repair/tests.rs)
and [independent report join](../../tests/sim_cli_e2e/stage2_dag.rs).

## Check the hosting breakdown

[`hosting-breakdown`](../../../../scorecard/records/he-06/README.md#run-the-comparison)
freezes the [whole matrix](../../src/traffic/repair/breakdown/fixture.rs)
before any replay. In the [repair scorer](../../src/traffic/repair/score.rs),
close a retiring object's residence without opening a loss clock. Keep
its physical cost in storage. The [join](../../src/traffic/repair/breakdown/charges.rs)
checks each bill before the [screen](../../src/traffic/repair/breakdown/report.rs)
pairs seeds. Keep failures and zeroes in the series. See the
[retirement and overlap tests](../../src/traffic/repair/breakdown/tests.rs).

## Price inventory checks

The [fixture](../../src/traffic/repair/inventory/fixture.rs) keeps one
active tree for reads and edits. Publish the others with disjoint leaf
positions. Register them together before checking convergence or starting
replication. The [driver](../../src/traffic/repair/inventory/mod.rs)
finishes the HE-06 screen on A before wiring any alternative.

Keep the [page adapter](../../src/traffic/repair/inventory/batch.rs)
above the request meter. The repair log records consumed answers, not
extra requests. [Join](../../src/traffic/repair/inventory/report.rs)
them to one charged page by caller, peer and receipt time. Only the
scorer knows the actual missing copies. Keep [processor counters](../../src/traffic/repair/inventory/cpu.rs)
out of [the decision](../../src/traffic/repair/inventory/comparison.rs)
and replay hashes. See [tests](../../src/traffic/repair/inventory/tests.rs)
and [results](../external/inventory-experiment.md#development-result).

## Trace competing repairs

The [fixture](../../src/traffic/repair/coordination/fixture.rs) projects
the office calendar into the ordinary runner. Only the [wire adapter](../../src/traffic/repair/coordination/wire.rs)
knows the fault script. Give each [policy](../../src/traffic/repair/coordination/policy.rs)
its own contacts, clock, jitter stream and one expiring slot. Never read
another slot directly. Scope rechecks to `Origin::Coordination` so they
pay for real calls without joining the reconciler's original pull.

The [report](../../src/traffic/repair/coordination/report.rs) joins
restoration to the exact inventory boundary, not just the timestamp.
Only overlap in A selects the primary pairs. See the [results and limits](../external/coordination-experiment.md)
and the [cross-process checks](../../tests/sim_cli_e2e/coordination.rs).

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  --test sim_cli_e2e coordination
```

## Separate sleep from loss

Keep A and all deployable trials on the ordinary host path. The
[driver](../../src/traffic/repair/absence/mod.rs) alone constructs a
[diagnostic](../../src/traffic/repair/absence/diagnostic.rs) for the
reference. The scorer projects only current absence causes by peer.
Keep its disk map, inventories, schedules and deadlines out of that view.
Never use the output-only repair log to make a choice. Compare each
metered run with a fresh unmetered run, including the same network cut.

The [protection scorer](../../src/traffic/repair/absence/protection.rs)
counts independent sites with an entire edition, not replies or partial
copies. Start the access clock even when there is no durable deficit.
Keep the first loss clock through cancelled work. See the
[paired cases and reproduction steps](../external/absence-experiment.md).
For [HE-13](../external/absence-experiment.md#he-13-keep-a-as-the-reference)
and [HE-14](../external/absence-experiment.md#he-14-no-go-for-predicting-return-times),
compare `maintenance_bytes` across arms, not just control traffic. Check
`protection.below_two_accessible_independent_ns` per pair even when
`below_two_independent_ns` is zero.

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  --test sim_cli_e2e absence
```

## Isolate link and timer effects

The [sensitivity driver](../../src/traffic/repair/sensitivity/mod.rs)
derives [four cases](../../src/traffic/repair/sensitivity/inputs.rs)
from the locked smoke inputs. Freeze the existing `workload-schedule`
stream in request sequence order before any arm runs. Use the same
[observed and ordinary replays](../../src/traffic/repair/mod.rs) as
`repair-experiment`. Never count replay as a second seed.

[Attribution](../../src/traffic/repair/sensitivity/attribution.rs)
matches each object's first, second and subsequent copy slots over time,
not disk IDs across arms. Keep same-tick event order for matching a
decision to a flush. Ignore zero-duration states for billing. Reconcile
the signed differences against both the object and total storage bills
before [publishing](../external/sensitivity-experiment.md).

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  --test sim_cli_e2e sensitivity
```

## Measure capacity and upload time

For [`fairness-experiment`](../external/fairness-experiment.md), register
the [roster](../../src/stage2/observer/fairness.rs) after seeding, before
any host sleeps. Keep the ordinary pre-departure pin check. Start the
[activity capture](../../../collective-sim/src/activity.rs) at the warm
snapshot and take it before shutdown. Reconcile every sender with its
transport delta and the honest subset with Stage 2. Never sum receives
into a sender bill or use a repair interval to infer purpose.

`Window::measure` subtracts integer progress at arbitrary cuts. See the
[boundary and failure tests](../../src/stage2/observer/fairness/tests.rs)
and [traffic report join](../../tests/sim_cli_e2e/stage2_dag.rs).

The [advisory scorer](../external/fairness-experiment.md#score-fairness-by-cohort)
uses the same observation path on [generated inputs](../../src/compare/product/fairness/fixture.rs).
Keep the [rolling search](../../src/compare/product/fairness/rolling.rs)
outside simulation. Split at changes on either window edge, clip to
30 online seconds and check fractional byte progress, not just events.
See [product registration](./scoring.md#register-product-evidence).

## Pair clean and degraded service

The [D6 input driver](../../src/traffic/resilience/mod.rs) freezes each
[draw](../../src/traffic/resilience/fixture.rs) before the first run.
Keep the link draws independent of call order. Only the simulator gets
the [loss schedule and partitions](../../src/traffic/resilience/service.rs).
Sample compatible routes at each topology change after applying the
ordinary lifecycle. Never infer isolation from a missed reply.

Join [verified read receipts](../../src/runner/workload.rs) to the
traffic ledger by sequence, not completion order. The [measurements](../../src/traffic/resilience/measure.rs)
check charges against Stage 2, remaining slots against live permits and
online time against the sender bill before projecting the same D5 ranks.
The standalone command replays each arm. The [product registration](./scoring.md#register-product-evidence)
replays the entire draw instead, including the no-fault control. Compare
observations and trace fingerprints before scoring. Run the [command checks](../external/resilience-experiment.md)
and negative controls explicitly:

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  --test sim_cli_e2e resilience -- --include-ignored
```
