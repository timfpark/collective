# Using `collective-object`

Start at the [crate root](../../src/lib.rs) for re-exports. Follow the Rust
`//!` and `///` comments for API contracts and the
[format specifications](../../../../spec/formats/README.md) for exact bytes.
Select a [format policy](../../src/id.rs) before decoding or writing.
`DurableOnly` selects [public object v1](../../../../spec/formats/public-object-v1.md),
[public history v1](../../../../spec/formats/public-history-v1.md) and
[public collection v1](../../../../spec/formats/public-collection-v1.md).
Use `ObjectBounds::PUBLIC_V1` and `CommitBounds::PUBLIC_V1`. Local
budgets can tighten but never relax the frozen limits. `AllowDraft`
is for simulation, tests and the [disposable public preview](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md#a-narrow-draft-exception).
Neither mode falls back to the other.

## Stored objects and access

- **Host:** Use [`verify_and_decode_envelope`](../../src/pipeline.rs) to
  check the raw bytes against a [content identifier (`Cid`)](../../src/cid.rs)
  before reading the [visible links](../../src/envelope.rs). The lower-level
  [wire decoders](../../src/wire.rs) only frame bytes. Use
  `Cid::from_text_with_policy` or `Cid::from_canonical_bytes_with_policy`
  to frame an expected CID. It can have an unfamiliar version or hash.
  Check support with `Cid::check_verifiable` before traversal.
- **Reader:** Pass a public or keyed [`ObjectRef`](../../src/access.rs) to
  [`decode_object_for_ref`](../../src/pipeline.rs). Deserialize the entity,
  then call `DecodedObject::verify_required_refs` or `verify_required_links`.
- **Draft access envelopes:** Build the [namespaced envelope](../../../../spec/formats/draft-namespaced-access-envelope-v0.md)
  with `AccessEnvelope::new` and `encode_access_envelope_object`.
  `decode_access_envelope_object` checks depth and exact links.
  Opening the target still needs a matching keyed grant.
- **Writer:** Derive sorted, unique links with
  [`canonical_links_from_refs`](../../src/envelope.rs). Pass them and the
  serialized entity to [`encode_object`](../../src/pipeline.rs). The
  [codec header](../../src/codec.rs) names the stages, not keys or schemas.
- **Serialization:** Supply a [`Schema`](../../src/entity.rs) prefix and
  canonical fields. Public v1 (`NAMESPACED_V1`) requires a UUIDv4 and
  no compression or encryption. Use `decode_public_ref_prefix` for
  children and `Cid::decode_public_prefix` for mentions. Check
  `ObjectRef::validate_public` before writing a child. Match the full
  identity or return `schema.unsupported(cid)` before reading fields.
  [Draft serialization](../../../../spec/formats/draft-entity-v0.md)
  (`0x82`) and retired `0x81` are not public v1.
- **Errors:** Use [`ObjectError::fault_attribution`](../../src/error.rs) to
  distinguish invalid peer bytes from an unverifiable CID or a failure after
  verification, such as a missing key.

## History, collections, and replication

| Task | Rust module | Byte specification |
| --- | --- | --- |
| [Trace edition history](./history.md#commits) | [`commit`](../../src/commit/mod.rs) | [Public history](../../../../spec/formats/public-history-v1.md), [draft commits](../../../../spec/formats/draft-namespaced-commit-v0.md) and [draft index pages](../../../../spec/formats/draft-namespaced-history-index-v0.md) |
| [Verify a public release](./history.md#public-collection-v1) | [`public_collection`](../../src/public_collection/mod.rs) | [Public collection v1](../../../../spec/formats/public-collection-v1.md) |
| [Check a draft head](./history.md#signed-heads) | [`collection`](../../src/collection/mod.rs) | [Collection IDs and detached messages](../../../../spec/formats/draft-collection-v0.md) and [namespaced policies](../../../../spec/formats/draft-namespaced-policy-record-v0.md) |
| [Check conflicting records](./history.md#conflicts) | [`collection::conflict`](../../src/collection/conflict/mod.rs) | [draft-collection-conflict-v0](../../../../spec/formats/draft-collection-conflict-v0.md) |
| [Build or verify a shard inventory](./shards.md) | [`shard`](../../src/shard/mod.rs) | [draft-shard-v0](../../../../spec/formats/draft-shard-v0.md) |
| [Encode or recover a shard](./shards.md#optional-shard-recovery) | [`recovery`](../../src/recovery/mod.rs) | [draft-recovery-v0](../../../../spec/formats/draft-recovery-v0.md) |
