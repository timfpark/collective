# `draft-collection-v0` test vectors

> **Status: Unstable / Non-durable draft fixtures.**
> These fixtures lock the exact byte layout, signing transcripts, format-spec
> rules, and pure clock-free verification rules of
> [`spec/formats/draft-collection-v0.md`](../../formats/draft-collection-v0.md)
> for Stage 2 ADR 0013 simulation conformance testing. They do not represent a
> frozen durable stored format
> ([ADR 0004](../../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
> [ADR 0013](../../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).

## Layout

Stored policies and `PolicyFormatSpec` use the
[namespaced layout](../../formats/draft-namespaced-policy-record-v0.md).
Read the five format identifiers and full schema, not six bytes.
`policy-genesis-retired-serialization` has a matching collection ID but
fails with `UnsupportedFormat` (`SerializationCodec`, `0x81`, `Unknown`).
Detached record kinds are unchanged.

- `manifest.json` — structured language-neutral metadata pairing every binary
  fixture with its lowercase hexadecimal bytes, logical fields, expected
  `CollectionId` / `Cid` / `HeadHash`, canonical signing transcript hex, soft
  freshness checks, and expected error/fault attribution.
- `valid/` — valid SHA-256 and SHA-512 `CollectionId`s (`col-` prefix, distinct
  from `Cid(P_0)`), `PolicyFormatSpec`s, `GenesisPolicy` (`P_0`), successor
  `PolicyRecord` (`P_1`) with two interchangeable 2-of-3 `PolicyEndorsement`
  subsets (`G1+G2` vs. `G1+G3`) proving subset-independent `policy_cid`,
  two-epoch `H1 -> H2` migrated `PolicyRecord(2)` (SHA-512 linking SHA-256
  `prev_policy_cid`) + rotated-quorum endorsement, and `SignedHead`s across
  epochs `0` and `2` with bare `Cid`s, epoch-pinned `prev_head_hash`, and soft
  freshness checks.
- `boundary/` — minimum 1-of-1 SHA-512 `GenesisPolicy`, `GenesisPolicy`
  scheduling unrecognized future hash `0x82` (accepted on un-upgraded hosts at
  epoch 0), `min_head_seq = 1000` with `seq == 1000` and `valid_until ==
  issued_at`, sequence-exhaustion `(0, u64::MAX)` head, `(1, 1)` recovery head
  superseding `(0, u64::MAX)`, and exact 256-byte key / 512-byte signature
  `PolicyEndorsement`.
- `malformed/` — negative fixtures covering `CollectionId` framing/prefix/case,
  `PolicyFormatSpec` sentinels/truncation, compressed/encrypted/linked/
  hash-mismatched/bitflipped `GenesisPolicy`, unsorted/duplicate keys and
  signers, invalid thresholds, `min_head_seq == 0`, non-canonical `uvarint`,
  trailing bytes, cross-record-kind confusion, skipped `policy_seq`,
  `NonCanonicalFormat` vs. `UnsupportedFormat`, bad/unauthorized signatures,
  insufficient quorum, `CidMismatch` peer faults before parsing, `PolicyRollback`,
  timestamp consistency, `HeadSeqBelowPolicyMin`, wrong `prev_head_hash`
  algorithm, same-epoch and cross-epoch `HeadRollback`, and
  `FormatPolicy::DurableOnly` rejection across every record type.

## Deterministic fixture signature convention

`draft-collection-v0` does not lock in a production signature algorithm.
Conformance fixtures marked `"fixture_sig_convention":
"sha256_role_pk_transcript"` use strict, deterministic, role-separated
non-cryptographic stand-ins with no permissive fallback:

- Governance: `SHA-256("fixture-gov-sig-v1\0" || public_key || transcript)`
- Publisher: `SHA-256("fixture-pub-sig-v1\0" || public_key || transcript)`
