# `draft-entity-v0` test vectors

The [manifest](./manifest.json) pairs each binary `file` with its exact
stored bytes (`raw_hex`), draft SHA-256 `cid`, visible `links` and decoded
`entity_hex`. Hex is lowercase. All objects use
[namespaced serialization](../../formats/draft-entity-v0.md) without
compression. The namespace UUIDs below are test inputs, **not** filesystem
types or a central registry.

## Test entity

The two applications both use the local name `address`:

- A (`5e6b60ed-ed0c-434d-bce7-8e81add6932d`) version 1: minimal unsigned
  LEB128 child count (0 to 3) followed by that many tagged `ObjectRef`
  values in order. A's boundary types use the same body.
- A version 128 and B (`d830ed34-ae9a-47fd-809e-8a3581d11425`) version 1:
  one required byte `2a` before the count.

Every child is required. `required_refs` preserves repeats. The public
examples refer to [draft object fixtures](../draft-object-v0/README.md).
For encrypted examples, `nonce_byte` repeated 16 times is the nonce.
All keys are 32 zero bytes, public test inputs for the simulation codec
only. The encrypted parent refers to the encrypted leaf.

An A version 1 reader must report `UnsupportedSchema` on both B's `address`
and A's version 128, even though it can verify the envelopes. The expanded
reader reopens the original objects unchanged. `malformed` vectors have
**valid CIDs** and fail at step 6 with `error` and `fault`. A link mismatch
reports both sorted differences.

Run the [conformance tests](../../../crates/collective-fs/tests/draft_entity_v0_vectors.rs)
with `cargo test --locked -p collective-fs`.
