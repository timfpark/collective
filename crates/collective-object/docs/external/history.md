# Commit history and living collections

A commit identifies a fixed edition. A collection can advance to a new
edition without changing its identity
([ADR 0013](../../../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).

## Commits

- [`decode_commit_object`](../../src/commit/wire.rs) checks that only the
  data root is linked. Parents stay in the payload, so retaining the latest
  commit does not require its history.
- See [`Commit` and `HistoryIndex`](../../src/commit/mod.rs) for separate
  author signature verification and opt-in archival links for blind hosts.

For [public history](../../../../spec/vectors/public-history-v1/README.md)
use `Commit::new` or `HistoryIndex::new` with `CommitBounds::PUBLIC_V1`.
Pass `DurableOnly` to `encode_commit_object` or `encode_history_index_object`
and the matching object decoders. Use only public targets, bare parents
and absent time and author fields. No signing transcript. A valid page
opened as a commit is `WrongEntityType`; `UnsupportedSchema` reports the
CID and full unknown identity without inspecting fields.

The standalone `encode_commit` and `encode_history_index` payload writers
remain [draft-only](../../src/commit/format.rs). Only draft commits can
carry an author signature. Check `verify_author_signature` separately
after object verification.

## Public collection v1

Use [`public_collection`](../../src/public_collection/mod.rs) with
`FormatPolicy::DurableOnly`. Decode the expected `col-` identifier
with `decode_collection_text` or its binary form with `decode_collection_id`.
Get it independently of the bytes to check. The genesis policy's CID
is not the collection identifier.

1. Start a [`Reader`](../../src/public_collection/verify.rs) with that ID,
   the raw genesis policy and a byte budget for the entire walk.
2. Pass each next policy and its detached endorsement to `Reader::policy`.
   Check `Policy::check_schedule` before requesting a successor. Keep
   the same reader across pages, gaps and retries.
3. Pass signed heads and public commits to `Reader::head`. Supply the
   time and any minimum live position in `Request`. Use `historical`
   for missing steps below the signed floor, not for live updates.

`floor()` can advance even if the commit is missing. `proven()` and
`proven_root()` report contiguous public ancestry and the commit's bare
root, not a verified directory or an instruction to switch readers.
Check the outcome, including stale and conflicting
records. `Failure` identifies the first check and its fault attribution.
See the [proof examples](../../../../spec/vectors/public-collection-v1/README.md#checking-a-trace).

The [wire codecs](../../src/public_collection/wire.rs) encode `Policy`,
`Endorsement` and `Head` separately. Use `transcript` for exact signing
inputs and `Head::hash` for a predecessor. Encoding or decoding fields
alone does not verify authority. No signing keys or publication service
are part of this library.

## Signed heads

The interfaces below are **draft-only**. A draft head has no signed
publication number. Never retry it as a public head or vice versa.

- Start with the [`CollectionId`](../../src/collection/id.rs) derived from
  the initial policy. Use [`verify_policy_chain`](../../src/collection/verify.rs)
  to check governance endorsements before `verify_signed_head` checks the
  publishers' signatures against that chain. For paged input, start with
  genesis and call `VerifiedPolicyChain::verify_and_append` for each next
  record with the same bounds, format policy and governance verifier.
- Check [head freshness](../../src/collection/head.rs) separately with
  `evaluate_head_freshness`. A stale head warrants a warning, not rejection.

For [namespaced policies](../../../../spec/formats/draft-namespaced-policy-record-v0.md),
set `PolicyRecordParams.policy_schema` to `PolicySchema::V1`
and start with `PolicyFormatSpec::NAMESPACED_V1_SHA256` or
`NAMESPACED_V1_SHA512` for the next epoch.
A valid future [schema pin](../../src/collection/id.rs) affects
only the next epoch: `UnsupportedSchema` means the reader needs a decoder;
`NonCanonicalSchema` means the successor violated a supported pin.
Endorsements and heads remain separate messages.

## Conflicts

- [`decode_head_target_object`](../../src/commit/format.rs) verifies a
  public commit or access envelope without a key. Match the exact core
  identity before reading either body. An envelope proves a binding,
  not permission or availability of the wrapped commit.
- [Format errors](../../src/collection/error.rs) distinguish unsupported
  formats from encodings that violate the policy. Neither proves a fork.
- The [classifiers](../../src/collection/conflict/classify.rs) merge verified
  signatures on identical bodies. A signer backing distinct bodies at the
  same position proves equivocation; disjoint signer sets indicate a conflict.
- For a received proof, use the [proof codecs](../../src/collection/conflict/wire.rs)
  and the direct verifiers in `classify.rs` against the relevant policy epoch.
