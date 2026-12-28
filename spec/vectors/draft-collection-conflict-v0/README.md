# `draft-collection-conflict-v0` test vectors

> **Status: Unstable / Non-durable draft fixtures.**
> These fixtures lock the exact byte layout, canonical ordering, bounds
> enforcement, pre-classification `PolicyFormatSpec` validation, direct proof
> verification, and order-independent conflict classification rules of
> [`spec/formats/draft-collection-conflict-v0.md`](../../formats/draft-collection-conflict-v0.md)
> for Stage 2 ADR 0013 simulation conformance testing. They do not represent a
> frozen durable stored format
> ([ADR 0004](../../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
> [ADR 0013](../../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).

## Layout

All supported policies use [namespaced `policy-record` v1](../../formats/draft-namespaced-policy-record-v0.md).
`governance-fork-retired-serialization` supplies a CID-valid competitor
with serialization `0x81`. Both verification and classification must
report `UnsupportedFormat` (`Unknown`), not a fork or peer fault.

- `manifest.json` — structured language-neutral metadata pairing every binary
  fixture with its lowercase hexadecimal bytes, logical context, expected
  `CollectionId` / `Cid` / `HeadHash`, offending key counts, and exact error
  variants and fault attributions.
- `fixtures/` — shared immutable `PolicyRecord` and `PolicyEndorsement`
  context objects referenced by valid, boundary, and malformed conflict
  vectors (`2-of-3`, default `1-of-2`/`1-of-3`, `2-of-4` two-epoch
  `SHA-256 -> SHA-512` migration, `1-of-3`/`1-of-4`, unrecognized scheduled
  hash `0x82`, and 256-byte max-key boundary contexts).
- `valid/` — valid `EquivocationProof` (`2-of-3` and escalated `2-of-4`),
  `ConcurrentHeadConflict` (`2-of-4` and 3-candidate `1-of-3` preserving full
  canonical head bodies including metadata-only variants),
  `PolicyEquivocationProof` (`2-of-3` and epoch-2 `SHA-256 -> SHA-512`
  migration), and `GovernanceForkConflict` (default `1-of-2` and `2-of-4`
  `SHA-512` migration).
- `boundary/` — metadata-only `EquivocationProof` sharing an identical
  `target_cid`, 4-candidate `ConcurrentHeadConflict` at `seq == u64::MAX`
  exercising every optional head field combination, 3-candidate `1-of-3`
  `GovernanceForkConflict`, late-arriving epoch-1 `PolicyEquivocationProof`
  verified against an epoch-2 chain, epoch-2 `SHA-512` `EquivocationProof`,
  and exact 256-byte key / 512-byte signature `ConcurrentHeadConflict`.
- `malformed/` — negative fixtures covering bad magic, cross-record-kind
  confusion across all four decoders, reserved (`0x00`, `0xFF`) and unknown
  (`0x82`) `conflict_version`, trailing bytes, non-canonical `uvarint`,
  truncation, `FormatPolicy::DurableOnly` rejection across all four record
  types, identical/unsorted candidates, disjoint signers on equivocation
  proofs, overlapping signers on disjoint conflicts, single-candidate
  conflicts, candidate-count bounds, context mismatches (`collection_id`,
  `policy_seq`, `policy_cid`, `seq`, `prev_policy_cid`, self-parent cycle),
  pre-classification `NonCanonicalFormat` (wrong hash, compressed policy,
  wrong `prev_head_hash` hash) vs. `UnsupportedFormat` (`PolicyGap` on
  unrecognized scheduled hash `0x82`), Step 1 `Peer` `CidMismatch` bitflip,
  bad/unauthorized signatures, insufficient quorum, and `UnknownPolicyEpoch`.

## Deterministic fixture signature convention

Conformance fixtures reuse the deterministic role-separated stand-in from
[`draft-collection-v0`](../draft-collection-v0/README.md) with zero permissive
fallback:

- Governance: `SHA-256("fixture-gov-sig-v1\0" || public_key || transcript)`
- Publisher: `SHA-256("fixture-pub-sig-v1\0" || public_key || transcript)`
- Boundary 512-byte signature (`"sig_convention": "repeat16_sha256"`): 16×
  concatenation of the 32-byte publisher digest.
