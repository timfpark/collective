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

The original constructors and free-standing readers keep the one-byte
draft. For the [namespaced draft](../../src/commit/format.rs), pass
`HistoryFormat::NamespacedV1` to `Commit::new_with_format` **before**
`sign_author`, or to `HistoryIndex::new_with_format`. The object writers
use the selected format. Call `decode_commit_object` or
`decode_history_index_object` **on that format** to read both layouts.
Each decoded value retains its own format. `verify_author_signature` uses
only that commit's transcript. Do not reuse an assertion across layouts.

A well-formed but unrecognized triple yields `ObjectError::UnsupportedSchema`
with the CID and full identity. Neither draft is durable.

The separate [public history examples](../../../../spec/vectors/candidate-public-history-v1/README.md)
are offline tests, not a `HistoryFormat` option. They have no timestamp,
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
set `PolicyRecordParams.policy_version` to `PolicyVersion::NAMESPACED_V1`
and start with `PolicyFormatSpec::NAMESPACED_V1_SHA256` or
`NAMESPACED_V1_SHA512` for the next epoch. Use
`CoreFormat::NamespacedV1.verify_policy_chain` to read either chain.
The free function remains legacy-only. Never switch layouts within a
chain. A valid future [schema pin](../../src/collection/id.rs) affects
only the next epoch: `UnsupportedSchema` means the reader needs a decoder;
`NonCanonicalSchema` means the successor violated a supported pin.
Endorsements and heads remain separate messages.

## Conflicts

- [`decode_head_target_object`](../../src/commit/format.rs) verifies a
  public commit or access envelope without a key. Select supported
  layouts independently for history and access. `HistoryFormat` is
  the history API's name for `CoreFormat`. An envelope proves a binding,
  not permission or availability of the wrapped commit.
- [Format errors](../../src/collection/error.rs) distinguish unsupported
  formats from encodings that violate the policy. Neither proves a fork.
- The [classifiers](../../src/collection/conflict/classify.rs) merge verified
  signatures on identical bodies. A signer backing distinct bodies at the
  same position proves equivocation; disjoint signer sets indicate a conflict.
- For a received proof, use the [proof codecs](../../src/collection/conflict/wire.rs)
  and the direct verifiers in `classify.rs` against the relevant policy epoch.
