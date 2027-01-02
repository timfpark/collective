# Replicating and repairing tracked roots

Stage 2 [replication](../../src/replication/mod.rs) follows visible links
and pulls missing or corrupt objects one at a time. Enable the loop with
[`HostConfig::with_replication`](../../src/host/types.rs) and `Host::start`.
[`ReplicationConfig`](../../src/replication/types.rs) sets the target number of
durable copies (`k_target`, default 3), discovery, and scheduling.

- [`track_root`](../../src/host/control.rs) makes a root discoverable.
  `announce_root` also sends hints to known peers. `volunteer_root` asks
  this host to keep a copy within budget even if peers meet the target.
- Run `reconcile_once` for one pass. Check the per-root reports for bytes
  pulled, budget exhaustion, and missing or unknown children. Use
  `root_completeness` to check the local durable copy independently.
- For longer runs, `replication_stats` reports cumulative work and
  `last_replication_error` exposes failures. `protocol_state_diagnostics`
  reports canonical state bytes and index entries for
  [hosting cost](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md).
- Before starting the loop, `observe_replication` can attach a synchronous
  [local event sink](../../src/replication/mod.rs). It reports probe claims,
  pull intent, verification and staging, not actual remote holdings or
  durability. The [repair experiment](../../../collective-sim-cli/docs/external/repair-experiment.md)
  checks those separately.
- Only the simulator requests the non-default `replication-trial` feature.
  Its [absence diagnostic](../../../collective-sim-cli/docs/external/absence-experiment.md)
  can defer one automatic pull on an empty disk. Alternatively,
  `set_repair_trial` can install a [contested repair check](../../../collective-sim-cli/docs/external/coordination-experiment.md)
  before startup. Neither reports possession or authorizes deletion.
  Ordinary hosts install neither.

Whole-DAG replication remains the Stage 2 default. For opt-in full-copy shard
replication, see [shard admission and replication](./shard.md).
