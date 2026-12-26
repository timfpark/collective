# Holding a shard

A [shard](../../../../docs/adrs/0014-shards-as-unit-of-replication.md) names
an inventory of objects. Holding it does not imply holding the whole edition.

1. Give [`Host::admit_shard`](../../src/shard/admission.rs) a `ShardId` and
   a [`ShardFetchSource`](../../src/shard/fetch.rs). `peer_object_fetch_source`
   takes caller-supplied descriptors and manifest pages and fetches missing
   or corrupt objects from peers. `repair_shard` uses the same pipeline.
2. Check [reserved and accepted storage](../../src/shard/config.rs)
   separately from wire traffic. Intact objects cost no additional space;
   in-place repair charges only net growth.
3. Before claiming a complete replica, use
   [`is_shard_durably_retained`](../../src/shard/quarantine.rs) or inspect
   `verify_retained_shard`. A `retained_shards` listing alone is not proof.
4. [`release_shards`](../../src/shard/release.rs) reclaims only unshared
   metadata and unprotected objects in the released inventories, never
   objects beyond their stop boundaries.

Check [`ShardAdmissionError::fault_attribution`](../../src/shard/error.rs)
on failure. Only proven publisher faults quarantine a shard ID. Unfamiliar
envelopes yield `UnknownChildren`, not quarantine or a complete replica.
