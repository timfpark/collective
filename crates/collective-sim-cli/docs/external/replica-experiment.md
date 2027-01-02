# Measuring whole-DAG replicas

A target of three copies is not a limit. From the repository root, run
the [Stage 2 smoke workload](../../../../scenarios/smoke/stage2-edits-and-departures.json)
with the ordinary replication loop:

```sh
cargo run --locked -q -p collective-sim-cli -- replica-experiment \
  --seeds 1000 --diagnostics --output "$TMPDIR/replicas.json"
```

Omit `--seeds` for all five smoke seeds. Each seed runs with observation
off and on, separately on direct and simulated Tor links. A safety failure
or a difference in traffic, scores, telemetry or trace fails the command.
This is a synthetic, in-memory diagnostic, not a scorecard or a new policy.

## Reading a run

`timeline` starts at publication. `warmup` and `measurement` integrate
adjacent samples separately. Count each required content identifier (CID)
once across active editions, including parents. Weight it by its encoded
length, not its number of paths or its number of copies.

- `actual` counts distinct disks holding verified, flushed bytes. Sleep
  preserves a copy. Departure removes it.
- `reachable` counts those disks available to `second-fiber-contributor`,
  including local bytes. Both ends must be awake and the link must allow
  the call. This measures a possible route, not delivery despite packet
  loss. Check `observer_running` before interpreting zero.
- `independent_domains` counts each adjacent pair of disk slots as one
  hypothetical shared site. This tests correlated loss exposure without
  changing the simulated outages or telling hosts about the grouping.

Divide each `data_byte_ns` bin by `required_byte_ns` for the share of
byte-time at that copy count. `deficit_byte_hours` and `surplus_byte_hours`
count **each** missing or extra copy relative to `configured_k`. Four
copies of a 1 KiB object for two hours cost 2 KiB-hours extra, not two
extra disks. The `*_byte_ns` counters preserve exact integer totals.
`feasible_k` separately bounds placement by surviving disk budgets,
metadata and mandatory pins, not by current success or reachability.
Charge target slots to pins and their descendants first, then ordinary
copies, then unpinned volunteers. Surplus is not permission to delete.

`complete_root_copies` requires a whole edition on one disk.
`roots_in_union` and `paths_in_union` can combine disks, but a shared
leaf never substitutes for a missing parent on another path.
`recent_verified_peer_cids` counts distinct peer/CID pairs that returned
verified bytes to the observer within one reconciliation interval. A
claim alone does not count. This is evidence of recent access, not flush
or independence. `host_local_estimate` and `in_flight_reservations` are
`null` (unknown) in this report. Use the [repair experiment](./repair-experiment.md)
to match the reconciler's own probes and pulls to these inventories.

## Joining the synthetic diagnostics

Only `--diagnostics` includes raw slots and CIDs. Within each `run_id`,
use `hosts` for disk and site assignments and `requirements` for CID
lengths and membership changes. Apply `holder_changes` by `at_ns` for
each `(host, cid)`, initially absent, until the next change or run end.
Join `verified_gets` on the same source host and CID at receipt time;
use `evidence_ttl_ns` for expiry. Keep the file temporary. A run fails
rather than truncating at 512 boundaries or 4,096 combined requirement,
holder and receipt records.

**Follow-up:** [HE-19](./inventory-experiment.md#workloads) extends this
check to 16 simultaneous trees. It times detection from a real lost copy,
not from a missed reply.
