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

Use `Commit::new` or `HistoryIndex::new` for the
[namespaced drafts](../../src/commit/format.rs). The author transcript
binds the full commit prefix. Check `verify_author_signature` after
object verification. When decoding an already verified entity, supply
that object's CID: `ObjectError::UnsupportedSchema` reports the CID and
the full unrecognized identity.

The separate [public history examples](../../../../spec/vectors/candidate-public-history-v1/README.md)
are offline tests, not a runtime format option. They have no timestamp,
author or signing transcript. The commit links just the data root;
only an optional archive page requires its listed commits.

## Signed heads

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
