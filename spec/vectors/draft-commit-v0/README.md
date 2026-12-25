# `draft-commit-v0` test vectors

> **Status: Unstable / Non-durable draft fixtures.**
> These fixtures lock the exact byte layout and validation rules of
> [`spec/formats/draft-commit-v0.md`](../../formats/draft-commit-v0.md) for
> Stage 2 ADR 0013 simulation conformance testing. They do not represent a
> frozen durable stored format
> ([ADR 0004](../../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
> [ADR 0013](../../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).

## Layout

- `manifest.json` — structured language-neutral metadata pairing every binary
  fixture with its lowercase hexadecimal bytes, logical fields, expected
  content identifier (CID), canonical `CommitAuthor::Signed` transcript hex
  where applicable, and expected error/fault attribution.
- `valid/` — valid `CommitParentRef` (`Bare`, `Keyed`), genesis, linear,
  same-data-root metadata-edit, multi-parent writer-ordered merge, encrypted
  bare-parent, and encrypted keyed-parent `Commit` fixtures (with `None`,
  `AdvisoryLabel`, and `Signed` authorship), plus rolling-window and paged
  `HistoryIndex` fixtures.
- `boundary/` — exact-limit fixtures (empty message with `committed_at = 0`,
  multi-byte UTF-8 message and advisory label with `committed_at = u64::MAX`,
  exact `max_commit_parents` = 16, exact `max_commit_message_bytes` = 4,096,
  exact `max_author_public_key_bytes` = 256 and `max_author_signature_bytes` =
  512, max 255-byte `CommitParentRef::Keyed` key, minimum 1-entry
  `HistoryIndex`, and 128-entry paged `HistoryIndex`).
- `malformed/` — negative fixtures covering unknown tags, empty/oversize keys,
  trailing bytes, wrong entity type or schema version, non-canonical
  `uvarint`s, duplicate parents (both `Bare`/`Bare` and mixed `Bare`/`Keyed`),
  a parent CID aliasing `data_root.cid()`,
  parent/message/label/pubkey/signature/entry bound overflows, invalid UTF-8,
  bad presence flags, truncation, smuggled parent CIDs in `Commit` visible
  `links`, missing `data_root` links, hard key-in-plaintext rejection for both
  `ObjectRef::Keyed` `data_root` and `CommitParentRef::Keyed` parents,
  `CommitParentRef::Keyed` confidentiality downgrade, bad/tampered author
  signatures, empty/duplicate/`prev_index`-overlapping `HistoryIndex` entries,
  outer-encrypted `HistoryIndex`, `HistoryIndex` link mismatch, and
  `FormatPolicy::DurableOnly` rejection.

## Fixture signature convention for `CommitAuthor::Signed`

`draft-commit-v0` does not lock in a production signature algorithm (Step 3
cryptography is decided separately). Each `CommitAuthor::Signed` fixture records
its exact normative `expected_transcript_hex`, and fixtures marked
`"fixture_sig_convention": "sha256_pk_transcript"` set
`signature = SHA-256(public_key || commit_author_transcript)` **solely as a
deterministic, non-cryptographic conformance-test stand-in** so independent
verifiers can test callback verification and transcript field binding without
hardcoding a production cipher.
