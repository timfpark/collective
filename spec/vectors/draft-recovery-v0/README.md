# `draft-recovery-v0` test vectors

These non-durable fixtures exercise the
[draft recovery specification](../../formats/draft-recovery-v0.md).
The [manifest](./manifest.json) pairs each record `file` with its exact
`raw_hex` and expected `record_cid`. All hex is lowercase. A missing
`policy` means `allow_draft`.

For each named shard, build a canonical
[draft shard](../../formats/draft-shard-v0.md) from `entries` using **all**
listed CIDs as entry roots and no stop boundaries. `raw_hex` in an entry
is the opaque object, not the item length prefix. The mixed and wide
inputs carry `0x82` serialization headers; recovery treats their test
payloads as opaque. Check `shard_id` before
using the record. Where present, `frame_hex` excludes padding. Split
`symbols_file` (also `symbols_hex`) every `symbol_len` bytes in index order
to obtain all source and parity fragments. Their commitments are in `file`.
Reference parity was calculated independently by solving a Vandermonde
system and evaluating the resulting polynomials.

- `valid/` encodes one mixed SHA-256/SHA-512 inventory under two policies.
  The frame and shard ID agree; record IDs and symbol boundaries differ.
- `boundary/` covers the minimum one-byte inventory, repeated commitments,
  a 128-byte object, multi-byte counts, whole-symbol padding and all 255
  evaluation points. The one-byte object has an unknown envelope version;
  recovering its bytes makes no claim about its children.
- `malformed/` includes policy, integrity, domain, tag, CID, integer, bound
  and exact-count failures. Rows with `survivors` instead have valid
  records and fragment commitments. Recover from just those indices and
  check `error` and `fault`. In `recovered-length`, the manifest swaps two
  lengths while preserving the aggregate size and both object hashes.

The [Rust conformance tests](../../../crates/collective-object/tests/recovery/vectors.rs)
run with `cargo test --locked -p collective-object recovery`.
