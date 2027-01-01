# What sent these bytes?

From the repository root, replay the synthetic [Stage 2 smoke workload](../../../../scenarios/smoke/stage2-edits-and-departures.json)
on direct and simulated Tor links:

```sh
cargo run --locked -q -p collective-sim-cli -- traffic-experiment \
  --seeds 1000 --output "$TMPDIR/traffic.json"
```

Omit `--seeds` for all five seeds (`1000..=1004`), or `--output` for
the table alone. Each run must match a fresh unobserved run, including
trace, scores and safety. This measures the ordinary whole-graph request
protocol, not a shard trial, a live network or a new scorecard. Do not
pass the report to `compare`.

Use the [repair experiment](./repair-experiment.md) to see which calls
belong to one decision and whether the new copy survived a flush.

## Two ways to count

In `traffic_experiment` JSON (schema 1), read `runs[].traffic` separately
for each profile and seed. `whole` equals `warmup` plus `measurement`.
`measurement` equals `repair_window` (the union of departure windows after
warmup) plus `steady_state`. A read during repair is still a read.

- `sender_only_bytes` counts each transmission once, including replies.
  `network_rx_bytes` counts actual arrivals. A dropped request can cost
  the sender bytes and the receiver nothing.
- [ADR 0008](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md#3-hosting-cost)
  charges each honest interface: `honest_egress_bytes` (TX) plus
  `honest_ingress_bytes` (RX) equals `honest_interface_bytes`. A byte
  delivered between two honest hosts costs one at each end. `per_host`
  includes idle and departed slots and identifies the honest ones.

## Which work pays?

`by_category` is a partition. Apply these rules in order to **both**
directions of a request:

1. Listing or announcing roots is `discovery_announcement`. Checking
   object presence is `inventory`. All three operations are control.
2. Object fetches, including their requests, are payload. Explicit reads
   are `user_read`, including warmup and late reads. Preparing an edit
   remotely is `incremental_edit`, even before the local commit.
3. Background fetches for the initial publication or the exact new
   objects of an edit are `initial_placement` or `incremental_edit` while
   that copy target is open. The goal closes at convergence or its
   deadline. Later work on known objects is `maintenance_repair`.
   Unknown work goes to `unattributed`, never automatically to repair.

`by_cause` preserves the initiating work even for control calls. For
example, announcing an edit counts as discovery with an edit cause.
Periodic root searches are maintenance. `by_operation`, `by_plane` and
`by_outcome` are other views of the same bytes. Do not add these views
or the overlapping `retry`, `duplicate` and `failed` subsets to the bill.
`eligible_reader_bytes` counts just eligible caller interfaces.
`bytes_sent_per_edit` counts honest transmissions in the propagation
window, including control chatter but excluding unrelated reads.

## Joining attempts to charges

Use `attempt_columns` and `charge_columns` to read the compact rows.
Within one scenario hash, profile hash and seed, `attempt_id` indexes
`attempts` in first-poll order. `call_id` matches the simulator call;
it and the responder are null on preflight failure. `read_id` is the
scheduled read sequence. `edit_id` identifies the originating edit.
The [observer](../../src/traffic/mod.rs) exports simulated slots, not
names, peer addresses, object identifiers, keys or bodies. More than
65,536 attempts per run fails the experiment rather than truncating it.

- `retry_of` links a same-peer retry of the same object in one task
  after timeout, overload or a dropped future. Trying a different peer
  is not a same-peer retry. `duplicate_of` links any later fetch by that
  caller for the same object to its first attempt, even across purposes.
  Repetition does not imply wasted bytes.
- `attempt_counts` includes zero-byte failures. `failed` covers transport
  errors (including `not_found` and cancellation) and corrupt replies.
  `absent` is a valid negative inventory reply. `in_flight` has no end
  time at the cutoff.
- Join `intervals[].charges` by `attempt_id`. Each row holds **increments**
  on both interfaces, not a fresh copy of the call total. Sum all rows
  for an attempt, or filter by `warmup`, `repair_waves` or `edit_window`.
  A row in two waves still counts only once in the union.
