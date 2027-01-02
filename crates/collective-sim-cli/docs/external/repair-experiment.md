# Did a missing peer mean a missing copy?

From the repository root, replay the [Stage 2 smoke workload](../../../../scenarios/smoke/stage2-edits-and-departures.json):

```sh
cargo run --locked -q -p collective-sim-cli -- repair-experiment \
  --seeds 1000 --output "$TMPDIR/repairs.json"
```

Omit `--seeds` for `1000..=1004` or `--output` for the summary alone.
Direct and simulated Tor runs stay separate. This uses synthetic data
in memory, not a live network. It changes neither repair nor the scorecard.
An unsafe run, replay difference or missing charge fails the command.

## Follow a decision

In `repair_experiment` JSON (schema 1), read `runs[].repair.pulls` in
decision order. Each pull is one host's choice for one object. `object`
and `root` index `object_raw_bytes` in canonical binary identifier order.
Use `call_columns` for the probe and transfer rows. Match `attempt_id` to
the [traffic report](./traffic-experiment.md) with the same input hashes,
seed and trace. The intended peer slot is known even when dialing fails.

- `observation` records what peers reported before `decision_ns`.
  Presence and a complete subtree are different claims. A volunteer
  or a host fixing local damage can pull without a probe (`null`).
- Only the scorer sees `at_decision`. A **true deficit** has fewer than
  the target number of verified, flushed copies. An **apparent deficit**
  has enough, even though the probes found too few. `unseen_holders`
  describes the discrepancy, not who was at fault. A sleeping disk
  still counts. `later_returns` is hindsight, not evidence for the choice.
- Follow retries through verification and staging to `flushed_ns`.
  A verified download alone earns no copy. Departure can cancel a staged
  write. A missing timestamp is not a success or a zero-duration sample.
- `opportunity` indexes the original shortfall, not a fresh timer on each
  retry. Publication and edit deadlines stay distinct from a departure's
  inclusive repair deadline. Even a late start or no start leaves a row.
  There is no deadline for a merely apparent shortage.

`opportunities` checks for an awake, reachable source and a participating
destination with enough free bytes at an observed boundary. This does not
guarantee delivery. `delayed` measures waiting before a successful repair,
not proof that the wait was avoidable. `missed` means a possible transfer
but no restoration by the deadline. A lost last source or insufficient
evidence is reported separately. `in_flight_at_start` is not a response to
the loss.

## Read the bill

`warmup` and `measurement` split honest interface bytes (sent plus
received) into control probes and payload calls. `*_tx_bytes` counts
senders only. `pull_wire` plus `other_wire` equals `wire`. Other work
includes reads, discovery and probes without a pull. `by_class` and
`by_first_transfer_cause` each partition `all_pulls`. **Do not add**
`overlapping_tags`, distinct object counts or `wasted_wire` to that bill.

`extra_launch` marks another pull when enough repairs were already
pending for the deficit. `overlap` includes the earlier contenders too.
`excess_completion` means the flush put the object above target.
Waste counts rejected corrupt transfers, transfers lost to cancellation
and a subset of excess completions, not the probes. Count a redundant
transfer only for an automatic copy that overlapped or already had enough
accessible copies at decision time. Exclude pins, voluntary copies,
unresolved cases, filling an accessible slot and protecting a last
independent path. As in the replica report, adjacent slots share a
hypothetical failure domain.

Compare `surplus_byte_ns` with [actual replica exposure](./replica-experiment.md)
and `durable_byte_ns` with [all storage](./storage-experiment.md).
Surplus byte-hours charge each extra copy only while above target.
Surplus is not permission to delete. To isolate the effect of a slower
link or a different timeout, run the [matched sensitivity trials](./sensitivity-experiment.md).
To measure the effect of knowing why a peer went away without changing
placement, run the [absence experiment](./absence-experiment.md).
For the small fault and timing fixtures, run:

```sh
cargo test --locked -p collective-sim-cli --bin collective-sim-cli \
  --test sim_cli_e2e repair
```

**Follow-up:** [HE-06](../../../../scorecard/records/he-06/README.md#what-counts)
extends the pull and residence accounting through retirement and separates
the bytes spent on races from those needed to restore an actual loss.

**Follow-up:** [HE-18](./coordination-experiment.md#why-test-this-race)
extends the one-slot race to two office computers. It charges rechecks
and measures what happens when the first repair never finishes.
