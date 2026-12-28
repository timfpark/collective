# Using `collective-object`

Start at the [crate root](../../src/lib.rs) for re-exports. Follow the Rust
`//!` and `///` comments for API contracts and the
[format specifications](../../../../spec/formats/README.md) for exact bytes.
The public API supports only non-durable drafts. Use
[`FormatPolicy::AllowDraft`](../../src/id.rs) only for simulation, tests or
the [disposable public preview](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md#a-narrow-draft-exception).
The [public object](../../../../spec/formats/candidate-public-object-v1.md)
and [history](../../../../spec/formats/candidate-public-history-v1.md)
candidates compile only into offline tests. Neither format policy enables them.

## Stored objects and access

- **Host:** Use [`verify_and_decode_envelope`](../../src/pipeline.rs) to
  check the raw bytes against a [content identifier (`Cid`)](../../src/cid.rs)
  before reading the [visible links](../../src/envelope.rs). The lower-level
  [wire decoders](../../src/wire.rs) parse
  [draft-object-v0](../../../../spec/formats/draft-object-v0.md) framing
  without verifying the object's CID.
- **Reader:** Pass a public or keyed [`ObjectRef`](../../src/access.rs) to
  [`decode_object_for_ref`](../../src/pipeline.rs). Deserialize the entity,
  then call `DecodedObject::verify_required_refs` or `verify_required_links`.
- **Access envelopes:** `AccessEnvelope::new` and the free-standing
  `decode_access_envelope_object` keep the original draft. For the
  [namespaced draft](../../../../spec/formats/draft-namespaced-access-envelope-v0.md),
  pass `CoreFormat::NamespacedV1` to `AccessEnvelope::new_with_format`.
  `encode_access_envelope_object` preserves the selected layout. Call
  `decode_access_envelope_object` on that format to read both layouts,
  including depth and exact link checks. Opening the target still needs
  a matching keyed grant.
- **Writer:** Derive sorted, unique links with
  [`canonical_links_from_refs`](../../src/envelope.rs). Pass them and the
  serialized entity to [`encode_object`](../../src/pipeline.rs). The
  [codec header](../../src/codec.rs) names the stages, not keys or schemas.
- **Serialization:** The original generic readers require `draft-canonical-v1`.
  For [namespaced entities](../../../../spec/formats/draft-entity-v0.md),
  use `encode_object_with_serialization` and `decode_object_with_serialization`
  with `DRAFT_NAMESPACED_V1`. A reader supporting both layouts can pass
  its list to `decode_object_with_serializations` and dispatch on the
  checked header. [`Schema`](../../src/entity.rs) reads and writes the
  prefix. Match the full identity or return `schema.unsupported(cid)`
  without inspecting the fields.
- **Errors:** Use [`ObjectError::fault_attribution`](../../src/error.rs) to
  distinguish invalid peer bytes from an unverifiable CID or a failure after
  verification, such as a missing key.

## History, collections, and replication

| Task | Rust module | Byte specification |
| --- | --- | --- |
| [Trace edition history](./history.md#commits) | [`commit`](../../src/commit/mod.rs) | [Original](../../../../spec/formats/draft-commit-v0.md), [namespaced commits](../../../../spec/formats/draft-namespaced-commit-v0.md) and [index pages](../../../../spec/formats/draft-namespaced-history-index-v0.md) |
| [Follow a living collection](./history.md#signed-heads) | [`collection`](../../src/collection/mod.rs) | [Original policies and detached messages](../../../../spec/formats/draft-collection-v0.md) and [namespaced policies](../../../../spec/formats/draft-namespaced-policy-record-v0.md) |
| [Check conflicting records](./history.md#conflicts) | [`collection::conflict`](../../src/collection/conflict/mod.rs) | [draft-collection-conflict-v0](../../../../spec/formats/draft-collection-conflict-v0.md) |
| [Build or verify a shard inventory](./shards.md) | [`shard`](../../src/shard/mod.rs) | [draft-shard-v0](../../../../spec/formats/draft-shard-v0.md) |
| [Encode or recover a shard](./shards.md#optional-shard-recovery) | [`recovery`](../../src/recovery/mod.rs) | [draft-recovery-v0](../../../../spec/formats/draft-recovery-v0.md) |
