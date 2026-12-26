# Shard inventories

A [`ShardDescriptor`](../../src/shard/types.rs) names a
[paged manifest](../../src/shard/page.rs) of bare object CIDs and byte
lengths. These records live outside the edition
([ADR 0014](../../../../docs/adrs/0014-shards-as-unit-of-replication.md)).

Use [`build_shard`](../../src/shard/manifest.rs) to build the descriptor
and manifest together. To check a shard received from a peer:

1. Use [`verify_and_decode_shard_descriptor`](../../src/shard/wire.rs) with
   the expected `ShardId` before trusting any descriptor fields.
2. Supply raw pages through `ManifestPageLookup` to `verify_manifest`.
   `Incomplete` identifies missing pages, not a fault.
3. Check each listed object's bytes separately with
   `verify_manifest_entry_bytes`. A complete manifest alone does not prove
   that the host holds those objects.

Use [`ShardFaultAttribution`](../../src/shard/error.rs) to distinguish a
serving peer's bad bytes from a publisher's invalid inventory or an
unsupported format.
