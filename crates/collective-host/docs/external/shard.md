# Holding a shard

A [shard](../../../../docs/adrs/0014-shards-as-unit-of-replication.md) names
an inventory of objects. Holding it does not imply holding the whole edition.

1. Give [`Host::admit_shard`](../../src/shard/admission.rs) a `ShardId` and
   a [`ShardFetchSource`](../../src/shard/fetch.rs). Use
   `peer_object_fetch_source` with caller-supplied metadata,
   `peer_shard_fetch_source` / `pull_shard_from_peers` for streaming
   bare-`ShardId` peer pulls, or `admit_built_shard` to seed a local
   `BuiltShard` with zero network traffic. `repair_shard` uses the same
   pipeline.
2. Check [reserved and accepted storage](../../src/shard/config.rs)
   separately from wire traffic. Intact objects cost no additional space;
   in-place repair charges only net growth.
3. Before claiming a complete replica, use
   [`is_shard_durably_retained`](../../src/shard/quarantine.rs) or inspect
   `verify_retained_shard`. A `retained_shards` listing alone is not proof.
4. [`release_shards`](../../src/shard/release.rs) reclaims only unshared
   metadata and unprotected objects in the released inventories, never
   objects beyond their stop boundaries. Objects needed by [tracked
   replicas](./replication.md) survive release even without a pin, including
   partial copies. By default (`untrack_shards = true`),
   deliberate release also untracks the shard and suppresses automatic
   re-admission until explicit local opt-in.

Check [`ShardAdmissionError::fault_attribution`](../../src/shard/error.rs)
on failure. Only proven publisher faults quarantine a shard ID. Unfamiliar
envelopes yield `UnknownChildren`, not quarantine or a complete replica.

## Two-provider experiment

The [transfer simulation](../../../collective-sim-cli/docs/external/transfer-experiment.md)
opts in through `ShardFetchSource::object_pipeline`. Supply a fresh
[`ShardFetchPipeline`](../../src/shard/pipeline.rs) with two fixed peers,
each serving only its assigned CIDs. Both share one admission, not two
storage reservations. Report discarded intake with `ShardFetchError::with_received_bytes`.
Ordinary peer pulls still use one stream.

On interruption the host rechecks retained bytes before continuing. A
local change invalidates the plan: start a new admission to recalculate
missing and repair costs. For orderly rollback, cancel and await
`admit_shard_with_cancel`. Dropping the future releases the streams and
reservation but can leave verified, unflushed objects, not a replica.

## Opt-in shard replication

Enable full-copy shard discovery, replication to `k_target`, and
post-departure repair with
[`HostConfig::with_shard_replication`](../../src/host/types.rs) and
[`ShardReplicationConfig`](../../src/shard_replication/config.rs). Whole-DAG
replication stays untouched when this is `None`.

- Use [`track_shard`, `volunteer_shard`, and `announce_shard`](../../src/shard_replication/engine.rs)
  to manage tracked cuts and send advisory hints.
- Call `reconcile_shards_once` for a manual pass, and inspect
  `shard_replication_stats`, `last_shard_replication_error`, and
  `shard_protocol_state_diagnostics` for cumulative work and protocol state.
