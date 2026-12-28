# Stored-format test vectors

This directory holds language-neutral **test vectors** — valid, boundary, and
malformed inputs paired with exact expected bytes and **content identifiers
(CIDs)** (cryptographic hashes naming stored objects). Both Collective's Rust
crates and independent decoders verify against these vectors
([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md)).

## Vector suites

| Suite | Specification | Coverage |
| --- | --- | --- |
| [`candidate-public-object-v1/`](./candidate-public-object-v1/README.md) | [`candidate-public-object-v1.md`](../formats/candidate-public-object-v1.md) | Isolated test bindings, exact public bytes, blind relay, mixed schemas, limits and ordered failures; not durable or preview data |
| [`candidate-public-history-v1/`](./candidate-public-history-v1/README.md) | [`candidate-public-history-v1.md`](../formats/candidate-public-history-v1.md) | Offline public commits and archive pages, shared directory bytes, history gaps, bounds and first failures |
| [`draft-object-v0/`](./draft-object-v0/README.md) | [`draft-object-v0.md`](../formats/draft-object-v0.md) | Valid, boundary, and malformed `.bin` fixtures plus structured `manifest.json` metadata for CIDs, envelopes, codecs, `ObjectRef`, and `AccessEnvelope` |
| [`draft-entity-v0/`](./draft-entity-v0/README.md) | [`draft-entity-v0.md`](../formats/draft-entity-v0.md) | Namespaced entity bytes, schema compatibility, canonical prefixes and required links |
| [`draft-namespaced-library-v0/`](./draft-namespaced-library-v0/README.md) | [`draft-namespaced-library-v0.md`](../formats/draft-namespaced-library-v0.md) | Public, keyed and mixed library paths, one-byte controls, repeated pages, mentions and exact dispatch errors |
| [`draft-file-v0/`](./draft-file-v0/README.md) | [`draft-file-v0.md`](../formats/draft-file-v0.md) | Inline and referenced files, repeated data, size limits, malformed fields and link mismatches |
| [`draft-file-cutoffs-v0/`](./draft-file-cutoffs-v0/README.md) | [`draft-file-cutoffs-v0.md`](../formats/draft-file-cutoffs-v0.md) | Experimental form transitions, invalid lengths and missing links |
| [`draft-file-index-v0/`](./draft-file-index-v0/README.md) | [`draft-file-index-v0.md`](../formats/draft-file-index-v0.md) | Experimental file tree heights, cuts, repetitions, malformed nodes and parent disagreements |
| [`draft-directory-v0/`](./draft-directory-v0/README.md) | [`draft-directory-v0.md`](../formats/draft-directory-v0.md) | Canonical directory listings, shared children, name and count limits, invalid fields, link differences and unsupported schemas |
| [`draft-ordered-directory-v0/`](./draft-ordered-directory-v0/README.md) | [`draft-ordered-directory-v0.md`](../formats/draft-ordered-directory-v0.md) | Ordered leaf and index bytes, height and range proofs, cross-page collisions and conflicting aliases |
| [`draft-prefix-directory-v0/`](./draft-prefix-directory-v0/README.md) | [`draft-prefix-directory-v0.md`](../formats/draft-prefix-directory-v0.md) | Sparse slots, routing collisions, terminal capacity, malformed proofs and cross-bucket conflicts |
| [`draft-commit-v0/`](./draft-commit-v0/README.md) | [`draft-commit-v0.md`](../formats/draft-commit-v0.md) | Valid, boundary, and malformed `.bin` fixtures plus structured `manifest.json` metadata for ADR 0013 `Commit`, `CommitParentRef`, `CommitAuthor` transcripts, and `HistoryIndex` |
| [`draft-namespaced-commit-v0/`](./draft-namespaced-commit-v0/README.md) | [`draft-namespaced-commit-v0.md`](../formats/draft-namespaced-commit-v0.md) | Core commit identity, author transcripts, private parents, link differences and legacy replay |
| [`draft-namespaced-history-index-v0/`](./draft-namespaced-history-index-v0/README.md) | [`draft-namespaced-history-index-v0.md`](../formats/draft-namespaced-history-index-v0.md) | Core archive pages, mixed citations, tagged references and exact links |
| [`draft-namespaced-access-envelope-v0/`](./draft-namespaced-access-envelope-v0/README.md) | [`draft-namespaced-access-envelope-v0.md`](../formats/draft-namespaced-access-envelope-v0.md) | Core envelopes, tag-shaped UUIDs, grants, depth and link differences |
| [`draft-namespaced-dag-node-v0/`](./draft-namespaced-dag-node-v0/README.md) | [`draft-namespaced-dag-node-v0.md`](../formats/draft-namespaced-dag-node-v0.md) | Generic leaves, ordered keys, repeated public and keyed children, mixed citations and reader errors |
| [`draft-collection-v0/`](./draft-collection-v0/README.md) | [`draft-collection-v0.md`](../formats/draft-collection-v0.md) | Valid, boundary, and malformed `.bin` fixtures plus structured `manifest.json` metadata for ADR 0013 `CollectionId`, `PolicyFormatSpec`, `PolicyRecord`, `PolicyEndorsement`, `SignedHead`, two-epoch migrations, and rollback/recovery |
| [`draft-namespaced-policy-record-v0/`](./draft-namespaced-policy-record-v0/README.md) | [`draft-namespaced-policy-record-v0.md`](../formats/draft-namespaced-policy-record-v0.md) | Full schema pins, migrations, detached signing inputs and pre-classification errors |
| [`draft-collection-conflict-v0/`](./draft-collection-conflict-v0/README.md) | [`draft-collection-conflict-v0.md`](../formats/draft-collection-conflict-v0.md) | Valid, boundary, and malformed `.bin` fixtures plus structured `manifest.json` metadata for ADR 0013 `EquivocationProof`, `ConcurrentHeadConflict`, `PolicyEquivocationProof`, `GovernanceForkConflict`, pre-classification `PolicyFormatSpec`, and order-independent escalation |
| [`draft-shard-v0/`](./draft-shard-v0/README.md) | [`draft-shard-v0.md`](../formats/draft-shard-v0.md) | Valid, boundary, and malformed shard descriptor and paged Merkle manifest `.bin` fixtures plus `manifest.json` metadata |
| [`draft-recovery-v0/`](./draft-recovery-v0/README.md) | [`draft-recovery-v0.md`](../formats/draft-recovery-v0.md) | Recovery records, exact source and parity bytes, bounds, policy and post-reconstruction failures |

## Status

Run `./tools/check-spec-conformance` from the repository root to check both
public candidates with Node.js 24. [Run the Rust suite](../README.md#check-the-public-candidates)
against the same examples whenever the bytes or bindings change.

`draft-object-v0`, `draft-entity-v0`, `draft-namespaced-library-v0`,
`draft-file-v0`, `draft-file-cutoffs-v0`,
`draft-file-index-v0`, `draft-directory-v0`, `draft-ordered-directory-v0`,
`draft-prefix-directory-v0`, `draft-commit-v0`,
`draft-namespaced-commit-v0`, `draft-namespaced-history-index-v0`,
`draft-namespaced-access-envelope-v0`, `draft-namespaced-dag-node-v0`,
`draft-collection-v0`, `draft-namespaced-policy-record-v0`, `draft-collection-conflict-v0`,
`draft-shard-v0`, and `draft-recovery-v0` simulation test vectors are committed
and verified in CI. No frozen durable format vectors are committed yet.
