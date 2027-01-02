# Format test vectors

This directory holds language-neutral **test vectors** — valid, boundary, and
malformed inputs paired with exact expected bytes and **content identifiers
(CIDs)** (cryptographic hashes naming stored objects). Both Collective's Rust
crates and independent decoders verify against these vectors
([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md)).

## Vector suites

| Suite | Specification | Coverage |
| --- | --- | --- |
| [`candidate-loopback-v1/`](./candidate-loopback-v1/README.md) | [`candidate-loopback-v1.md`](../formats/candidate-loopback-v1.md) | Unqualified: signed contacts, certificates, four setup frames, history, substitution, replay and first refusals |
| [`public-object-read-v1/`](./public-object-read-v1/README.md) | [`public-object-read-v1.md`](../formats/public-object-read-v1.md) | Peer request framing, exact replies from the frozen object suite, profile isolation and fault attribution |
| [`public-collection-read-v1/`](./public-collection-read-v1/README.md) | [`public-collection-read-v1.md`](../formats/public-collection-read-v1.md) | Approved policy and head pages, exact commit calls, catch-up, gaps, replay, stale heads, conflicts and denials |
| [`public-object-v1/`](./public-object-v1/README.md) | [`public-object-v1.md`](../formats/public-object-v1.md) | Frozen public bytes, blind relay, mixed schemas, limits, retired identifiers and ordered failures |
| [`public-history-v1/`](./public-history-v1/README.md) | [`public-history-v1.md`](../formats/public-history-v1.md) | Frozen public commits and archive pages, shared directory bytes, history gaps, bounds, wrong roles and namespaces |
| [`public-collection-v1/`](./public-collection-v1/README.md) | [`public-collection-v1.md`](../formats/public-collection-v1.md) | Frozen policies, endorsements, heads, Ed25519 inputs, public succession, rotation, gaps, rollback, freshness, conflicts and retired bindings |
| [`public-filesystem-v1/`](./public-filesystem-v1/README.md) | [`public-filesystem-v1.md`](../formats/public-filesystem-v1.md) | Public filesystem objects, shifted index boundaries, partial and failed proofs, exact edit histories, offline commits, mixed versions and retired schemas |
| [`draft-object-v0/`](./draft-object-v0/README.md) | [`draft-object-v0.md`](../formats/draft-object-v0.md) | CIDs, envelopes, codecs, tagged references, opaque test payloads and retired serialization rejection |
| [`draft-entity-v0/`](./draft-entity-v0/README.md) | [`draft-entity-v0.md`](../formats/draft-entity-v0.md) | Namespaced entity bytes, schema compatibility, canonical prefixes and required links |
| [`draft-namespaced-library-v0/`](./draft-namespaced-library-v0/README.md) | [`draft-namespaced-library-v0.md`](../formats/draft-namespaced-library-v0.md) | Public and keyed library paths, repeated pages, mentions and exact dispatch errors |
| [`draft-file-v0/`](./draft-file-v0/README.md) | [`draft-file-v0.md`](../formats/draft-file-v0.md) | Inline and referenced files, repeated data, size limits, malformed fields and link mismatches |
| [`draft-file-cutoffs-v0/`](./draft-file-cutoffs-v0/README.md) | [`draft-file-cutoffs-v0.md`](../formats/draft-file-cutoffs-v0.md) | Experimental form transitions, invalid lengths and missing links |
| [`draft-file-index-v0/`](./draft-file-index-v0/README.md) | [`draft-file-index-v0.md`](../formats/draft-file-index-v0.md) | Experimental file tree heights, cuts, repetitions, malformed nodes and parent disagreements |
| [`draft-directory-v0/`](./draft-directory-v0/README.md) | [`draft-directory-v0.md`](../formats/draft-directory-v0.md) | Canonical directory listings, shared children, name and count limits, invalid fields, link differences and unsupported schemas |
| [`draft-ordered-directory-v0/`](./draft-ordered-directory-v0/README.md) | [`draft-ordered-directory-v0.md`](../formats/draft-ordered-directory-v0.md) | Ordered leaf and index bytes, height and range proofs, cross-page collisions and conflicting aliases |
| [`draft-prefix-directory-v0/`](./draft-prefix-directory-v0/README.md) | [`draft-prefix-directory-v0.md`](../formats/draft-prefix-directory-v0.md) | Sparse slots, routing collisions, terminal capacity, malformed proofs and cross-bucket conflicts |
| [`draft-namespaced-commit-v0/`](./draft-namespaced-commit-v0/README.md) | [`draft-namespaced-commit-v0.md`](../formats/draft-namespaced-commit-v0.md) | Core commit identity, parent references, author transcripts, bounds, link differences and invalid signatures |
| [`draft-namespaced-history-index-v0/`](./draft-namespaced-history-index-v0/README.md) | [`draft-namespaced-history-index-v0.md`](../formats/draft-namespaced-history-index-v0.md) | Rolling and paged archives, tagged references and exact links |
| [`draft-namespaced-access-envelope-v0/`](./draft-namespaced-access-envelope-v0/README.md) | [`draft-namespaced-access-envelope-v0.md`](../formats/draft-namespaced-access-envelope-v0.md) | Core envelopes, tag-shaped UUIDs, grants, depth and link differences |
| [`draft-namespaced-dag-node-v0/`](./draft-namespaced-dag-node-v0/README.md) | [`draft-namespaced-dag-node-v0.md`](../formats/draft-namespaced-dag-node-v0.md) | Generic leaves, ordered keys, repeated public and keyed children and reader errors |
| [`draft-collection-v0/`](./draft-collection-v0/README.md) | [`draft-collection-v0.md`](../formats/draft-collection-v0.md) | Valid, boundary, and malformed `.bin` fixtures plus structured `manifest.json` metadata for ADR 0013 `CollectionId`, `PolicyFormatSpec`, `PolicyRecord`, `PolicyEndorsement`, `SignedHead`, two-epoch migrations, and rollback/recovery |
| [`draft-namespaced-policy-record-v0/`](./draft-namespaced-policy-record-v0/README.md) | [`draft-namespaced-policy-record-v0.md`](../formats/draft-namespaced-policy-record-v0.md) | Full schema pins, migrations, detached signing inputs and pre-classification errors |
| [`draft-collection-conflict-v0/`](./draft-collection-conflict-v0/README.md) | [`draft-collection-conflict-v0.md`](../formats/draft-collection-conflict-v0.md) | Valid, boundary, and malformed `.bin` fixtures plus structured `manifest.json` metadata for ADR 0013 `EquivocationProof`, `ConcurrentHeadConflict`, `PolicyEquivocationProof`, `GovernanceForkConflict`, pre-classification `PolicyFormatSpec`, and order-independent escalation |
| [`draft-shard-v0/`](./draft-shard-v0/README.md) | [`draft-shard-v0.md`](../formats/draft-shard-v0.md) | Valid, boundary, and malformed shard descriptor and paged Merkle manifest `.bin` fixtures plus `manifest.json` metadata |
| [`draft-recovery-v0/`](./draft-recovery-v0/README.md) | [`draft-recovery-v0.md`](../formats/draft-recovery-v0.md) | Recovery records, exact source and parity bytes, bounds, policy and post-reconstruction failures |

## Status

Run [both conformance suites](../README.md#check-the-frozen-public-formats)
against the same frozen examples. The Node.js verifier and the Rust
library check the bindings, each manifest and every listed binary.
Add new versions alongside the frozen suites, never in their place.

The [public collection checks](../README.md#check-public-collection-v1)
pin the durable assignments. Node.js and Rust check the same records,
signature inputs, update traces and policy chain limit offline.

The [filesystem v1 checks](../README.md#check-public-filesystem-v1)
use a fresh UUID, not the candidate's. The [independent Node.js suite](../verifiers/filesystem.test.mjs)
and Rust check the same objects, Gear cuts, builds and partial reads.
The [edition tests](../verifiers/filesystem-history.test.mjs) compare
every reachable byte after each edit and reopen two cited commits offline.
Keep the [fixture tests](../verifiers/public-filesystem.test.mjs)
separate: their builders and proof helpers are not an independent reader.
[Human review and a collision check](../README.md#public-filesystem-v1-qualification-record)
are required before the exact profile can freeze.

`draft-object-v0`, `draft-entity-v0`, `draft-namespaced-library-v0`,
`draft-file-v0`, `draft-file-cutoffs-v0`,
`draft-file-index-v0`, `draft-directory-v0`, `draft-ordered-directory-v0`,
`draft-prefix-directory-v0`,
`draft-namespaced-commit-v0`, `draft-namespaced-history-index-v0`,
`draft-namespaced-access-envelope-v0`, `draft-namespaced-dag-node-v0`,
`draft-collection-v0`, `draft-namespaced-policy-record-v0`, `draft-collection-conflict-v0`,
`draft-shard-v0`, and `draft-recovery-v0` simulation test vectors are committed
and verified in CI. None is a durable citation.
