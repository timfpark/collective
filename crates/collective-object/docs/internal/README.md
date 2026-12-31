# Working on `collective-object`

The [crate root](../../src/lib.rs) declares `#![no_std]` with `alloc` and
re-exports the public API. Keep I/O, clocks, and ambient randomness outside
the library. Callers supply bytes, timestamps, keys, and nonces explicitly.

## Shared framing and identifiers

- Reuse [`wire.rs`](../../src/wire.rs) for minimal unsigned LEB128
  (`encode_uvarint` and `decode_uvarint`) and envelope prefixes.
  [`Cid::decode_prefix`](../../src/cid.rs) consumes one self-delimiting
  child CID even when its hash is unfamiliar. Standalone records must reject
  trailing bytes.
- [`entity.rs`](../../src/entity.rs) owns shared prefix framing and the
  distinct draft and durable core UUIDs, not a schema registry.
  [Head targets](../../src/commit/format.rs) check serialization at
  step 3 and the complete identity at step 6. Reuse the access and commit
  field decoders. Namespaced envelopes, archive pages and policies use the same
  keyless reference framing. The [commit codec](../../src/commit/wire.rs)
  shares the prefix and field writer with signing.
- For [draft policies](../../src/collection/wire.rs), the verified serialization
  frames both the record and its next pin. Never select the pin layout by
  its scheduled codec. Check syntax now and support before reading the
  successor. [Chain and proof verification](../../src/collection/verify.rs)
  share the same pre-classification checks.
- Keep [format policy](../../src/id.rs) separate from framing. `DurableOnly`
  rejects simulation IDs (`0x80..=0xFE`). Never promote them in place.
  Durable IDs (`0x01..=0x7F`) require the
  [ADR 0004](../../../../docs/adrs/0004-implementation-language-and-stored-formats.md)
  publication and independent verification checks.
- The [frozen core](../../../../spec/formats/README.md#durable-registry)
  uses the same pipeline, not a test codec. Keep the [example schemas](../../tests/public_v1/example.rs)
  in tests. [Public history](../../src/commit/format.rs) checks the
  actual schema, fields and links before the requested role. Bare parents
  add no links; an archive page requires every entry and its predecessor.
- [Public collections](../../src/public_collection/mod.rs) share object
  and history decoders, not draft authority layouts. Check the expected
  ID before parsing genesis, the authenticated pin before a successor
  and [strict Ed25519](../../src/public_collection/ed25519.rs) before
  retaining votes. Bind signatures and hashes to the original head body.
  Keep the signed floor separate from contiguous public ancestry.
  Retain the checked data root with its proof step so a refresh reuses
  it and a late conflict invalidates both together.

## Object verification order

Preserve the [pipeline](../../src/pipeline.rs) order from
[ADR 0009](../../../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md):

1. Check CID version and hash support, enforce the raw size limit, then
   verify the exact received bytes against the expected CID.
2. Parse the [envelope](../../src/envelope.rs) and reject unsorted or
   duplicate links. Hosts stop here; unknown versions mean unknown children.
3. Validate the [codec header](../../src/codec.rs) before checking keys.
   Serialization is `0x01` for public v1 and `0x82` for drafts.
   Never retry a failed decode with another schema or infer a layout
   from the first payload byte.
4. Check that the [`ObjectRef`](../../src/access.rs) agrees with the codec.
   Reject keyed references to plaintext. For encrypted payloads, require a
   key and authenticate before releasing plaintext.
5. Enforce the decompressed size bound even for uncompressed data.
6. Deserialize the entity and compare its required children with the links.

[`ObjectError::fault_attribution`](../../src/error.rs) assigns `Peer` only
to oversized raw input or a CID mismatch. Unsupported CIDs are `Unverifiable`.
Failures in steps 2 through 6 are `PostCid`, never the serving peer's fault.

## Format changes and conformance tests

Keep the [byte specs](../../../../spec/formats/README.md) and
[vectors](../../../../spec/vectors/README.md) in sync. The vector tests load
each suite's `manifest.json` and `.bin` fixtures to check exact bytes,
boundary cases, and errors with fault attribution.

| Vector suite | Implementation | Conformance test |
| --- | --- | --- |
| [Public objects](../../../../spec/vectors/public-object-v1/README.md) | [Object pipeline](../../src/pipeline.rs) | [Wire and reader conformance](../../tests/public_v1/main.rs) |
| [Public history](../../../../spec/vectors/public-history-v1/README.md) | [Commits and pages](../../src/commit/wire.rs) | [Exact vectors and retention walks](../../tests/public_v1/history.rs) |
| [Public collections](../../../../spec/vectors/public-collection-v1/README.md) | [Framing](../../src/public_collection/wire.rs) and [authority checks](../../src/public_collection/verify.rs) | [Exact bytes and isolation](../../tests/public_collection_v1.rs); [proof traces and signatures](../../../collective-parity/tests/public_collection_v1.rs) |
| [Objects](../../../../spec/vectors/draft-object-v0/README.md) | [Wire framing](../../src/wire.rs) and [codec stages](../../src/pipeline.rs) | [Object vectors](../../tests/draft_object_v0_vectors.rs) |
| [Namespaced envelopes](../../../../spec/vectors/draft-namespaced-access-envelope-v0/README.md) | [Access invariants](../../src/access.rs), [fields](../../src/wire.rs) and [verified reader](../../src/pipeline.rs) | [Access and target vectors](../../tests/commit/namespaced.rs) |
| [Namespaced commits](../../../../spec/vectors/draft-namespaced-commit-v0/README.md) and [pages](../../../../spec/vectors/draft-namespaced-history-index-v0/README.md) | [Schema identities](../../src/commit/format.rs) and [wire codecs](../../src/commit/wire.rs) | [Citations and transcript vectors](../../tests/commit/namespaced.rs) |
| [Collections](../../../../spec/vectors/draft-collection-v0/README.md) | [Policy records](../../src/collection/policy.rs), [signing transcripts](../../src/collection/wire.rs), and [chain verification](../../src/collection/verify.rs) | [Collection vectors](../../tests/draft_collection_v0_vectors.rs) |
| [Namespaced policies](../../../../spec/vectors/draft-namespaced-policy-record-v0/README.md) | [Schema pins](../../src/collection/id.rs) and [faults](../../src/collection/error.rs) | [Epoch, signature and failure vectors](../../tests/collection/namespaced.rs) |
| [Conflicts](../../../../spec/vectors/draft-collection-conflict-v0/README.md) | [Classification](../../src/collection/conflict/classify.rs) and [signature evidence selection](../../src/collection/conflict/evidence.rs) | [Conflict vectors](../../tests/draft_collection_conflict_v0_vectors.rs) |
| [Shards](../../../../spec/vectors/draft-shard-v0/README.md) | [Tree layout](../../src/shard/types.rs) and [bounded traversal](../../src/shard/manifest.rs) | [Shard vectors](../../tests/draft_shard_v0_vectors.rs) |
| [Recovery](../../../../spec/vectors/draft-recovery-v0/README.md) | [External record](../../src/recovery/record.rs), [framing](../../src/recovery/frame.rs) and [systematic interpolation](../../src/recovery/reed_solomon.rs) | [Recovery vectors](../../tests/recovery/vectors.rs) |

For shards, `CanonicalTreePlan` drives both construction and verification.
Use its ranges and per-page minima for simulator layouts too: greedy splits
reserve two children per remaining internal page, and count fields can have
different widths within a level. Keep the [layout tests](../../src/shard/tests.rs)
separate from the fixed shard descriptor v1 vectors.

[`RecoveryInventory`](../../src/recovery/mod.rs) binds the verified pages
to their descriptor and shard ID. Keep the coding primitive private:
fragment verification precedes interpolation, and object verification
precedes release. The [host](../../../collective-host/docs/external/recovery.md)
also checks individual positions before retaining symbols. A post-recovery
hash failure is not a serving-peer fault.

Run `cargo test --locked -p collective-object` for these suites, unit tests,
and [conflict evidence regressions](../../tests/conflict_evidence_selection.rs).
