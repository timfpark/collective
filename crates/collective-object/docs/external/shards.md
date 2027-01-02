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

## Local layout comparisons

The ordinary builders and verifiers use the fixed
[draft layout](../../../../spec/formats/draft-shard-v0.md#6-canonical-tree-layout-draft-shard-v1).
For simulator experiments, pass the same [`ShardLayout`](../../src/shard/types.rs)
to `build_shard_with_layout`, `verify_manifest_with_layout` and the
[storage audits](../../../collective-storage/docs/external/README.md#compare-local-partitions).
The layout is not encoded. A different layout is not another valid `0x81`
wire format; keep those candidates out of host admission and peer traffic.

## Optional shard recovery

For [draft recovery](../../../../spec/formats/draft-recovery-v0.md), use
[`RecoveryInventory::verify`](../../src/recovery/mod.rs) with the expected
`ShardId`, descriptor bytes and manifest pages. `encode` takes explicit
source and parity counts and looks up opaque object bytes by CID. Keep the
resulting record CID, record bytes and indexed fragments **outside** the
shard. Changing redundancy never changes `ShardId`.

Use [`verify_and_decode_recovery_record`](../../src/recovery/record.rs)
before reading fragments. `RecoveryInventory::check_record` binds it to
the inventory. `verify_fragment` checks one source or parity position;
`read_source_symbol` borrows one verified source without decoding.
To accept objects, pass at least `k` distinct
indexed fragments to `RecoveryInventory::reconstruct`. It checks every
object's CID and length, not its links or retention status.

Erasure coding provides durability, not confidentiality. It needs no read
keys and does not replace encryption or change default full-copy behavior.
