# `collective-object`

Pure `#![no_std]` + `alloc` stored-object and access-reference contract for
Collective.

## Classification

- **Kind:** `contract`
- **Runtime:** `no_std`
- **Workspace dependencies:** None

## Responsibility

`collective-object` owns the core immutable-edition data model and invariants
shared by hosts and application readers, without depending on I/O, clocks,
randomness, async runtimes, or application entity schemas:

- **Self-describing content identifiers (`Cid`):** Versioned, self-delimiting
  content identifiers binding a hash algorithm and canonical digest over raw
  object bytes, with total unsigned-byte lexicographic ordering
  ([ADR 0002](../../docs/adrs/0002-immutable-content-addressed-merkle-dags.md),
  [ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
- **Host-readable object envelopes (`ObjectEnvelope`):** Envelope version,
  canonically sorted duplicate-free visible `links`, and an opaque payload
  section that hosts never interpret
  ([ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md)).
- **Composable payload codec headers (`PayloadCodecHeader`):** Versioned
  three-stage reader codec descriptors (`serialization`, `compression`,
  `encryption`) with a separate unstable/draft identifier namespace for Stage 1
  simulation and strict separation from writer-only settings, entity schemas,
  and keys
  ([ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
- **Access-control reference types (`ObjectKey`, `ObjectRef`,
  `AccessEnvelope`):** Redacted, zeroize-on-drop symmetric keys, tagged
  `ObjectRef::Public` / `ObjectRef::Keyed` payload references exposing only
  explicit `.cid() -> &Cid`, and recipient-anonymous access envelopes with
  bounded nesting depth
  ([ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)).
- **Immutable commit history and blind archival indexes (`commit`):**
  Schema-agnostic `Commit`, `CommitParentRef` (`Bare` / redacted `Keyed`),
  `CommitAuthor` (`AdvisoryLabel` / callback-verified `Signed` over a canonical
  domain-separated transcript), opt-in unencrypted `HistoryIndex` (rolling
  window or paged archival chain), normative `CommitBounds`, and pure
  validators (`verify_commit_links`, `verify_commit_codec`,
  `verify_history_index_links`, `verify_history_index_codec`) implementing
  [`spec/formats/draft-commit-v0.md`](../../spec/formats/draft-commit-v0.md)
  and locked by
  [`spec/vectors/draft-commit-v0/`](../../spec/vectors/draft-commit-v0/README.md)
  ([ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).
- **Living collection identity, policy chains, and signed heads
  (`collection`):** Self-certifying `CollectionId` (`col-` text prefix,
  domain-separated raw-byte genesis hash), authenticated `GenesisCidFormat` and
  `PolicyFormatSpec` supporting two-epoch `H1 -> H2` hash migrations
  (`draft-sha256` `0x81` to `draft-sha512` `0x84`) and distinguishing
  `NonCanonicalFormat` from `UnsupportedFormat`, signature-free immutable
  `PolicyRecord`, detached `PolicyEndorsement`, bare-CID `SignedHead` with
  epoch-pinned `HeadHash` and lexicographic `(policy_seq, seq)` ordering, pure
  clock-free verifiers (`verify_policy_chain`, `verify_signed_head`) with
  key-role-separated callbacks (`GovernancePublicKey` vs.
  `PublisherPublicKey`), and separate injected-timestamp
  `evaluate_head_freshness` surfacing soft `STALE HEAD WARNING`, implementing
  [`spec/formats/draft-collection-v0.md`](../../spec/formats/draft-collection-v0.md)
  and locked by
  [`spec/vectors/draft-collection-v0/`](../../spec/vectors/draft-collection-v0/README.md)
  ([ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).
- **Conflict/equivocation proof codecs and order-independent classifiers
  (`collection::conflict`):** Pure `#![no_std]` types, bounded canonical draft
  codecs (`0x83..=0x86`), direct clock-free proof verifiers (including
  late-arriving historical proofs), and delivery-order-independent batch and
  incremental classifiers (`classify_policy_conflict`,
  `classify_policy_conflict_incremental`, `classify_head_conflict`,
  `classify_head_conflict_incremental`) for `EquivocationProof`,
  `ConcurrentHeadConflict`, `PolicyEquivocationProof`, and
  `GovernanceForkConflict` — enforcing pre-classification `PolicyFormatSpec`
  validation (`NonCanonicalFormat` vs. `UnsupportedFormat`), idempotent
  equivalent-body signer-union merges preserving complete accumulated
  `(key, signature)` evidence separately from bounded wire representations,
  deterministic size-aware quorum subset selection under tight wire limits,
  order-independent overlap escalation, and full canonical head-body retention
  across 3+ concurrent candidates, implementing
  [`spec/formats/draft-collection-conflict-v0.md`](../../spec/formats/draft-collection-conflict-v0.md)
  and locked by
  [`spec/vectors/draft-collection-conflict-v0/`](../../spec/vectors/draft-collection-conflict-v0/README.md)
  ([ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).
- **Typed fault attribution (`ObjectError`):** Separates Step 1 raw-byte peer
  faults (`CidMismatch`, `RawObjectTooLarge`) and unverifiable CIDs from
  post-CID writer, codec, permission, key-in-plaintext, signature, and link
  faults
  ([ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
  [ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).
- **Explicit canonical wire codec and six-step pipeline (`wire`, `pipeline`):**
  Hand-written canonical binary encoder/decoder and ADR 0009 six-step
  verification/decoding pipeline implementing
  [`spec/formats/draft-object-v0.md`](../../spec/formats/draft-object-v0.md)
  (including self-delimiting child CID traversal, ADR 0010 reference/codec
  agreement, bounded decompression, and the Stage 1 draft key-committing AEAD
  stand-in), locked by language-neutral fixtures under
  [`spec/vectors/draft-object-v0/`](../../spec/vectors/draft-object-v0/README.md)
  ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md)).
- **Bare-CID shard descriptors and canonical paged Merkle manifests
  (`shard`):** Domain-separated host-layer `ShardDescriptor`, `ShardId`,
  `ManifestPage` (`Leaf` and `Internal`), deterministic builder, bounded pure
  verifier (single-leaf fast path, version-fixed balanced layout, pre-descent
  depth/page/metadata-byte checks), and typed peer-vs-publisher-vs-policy fault
  attribution (`ShardError`, `ShardFaultAttribution`) implementing
  [`spec/formats/draft-shard-v0.md`](../../spec/formats/draft-shard-v0.md),
  locked by language-neutral fixtures under
  [`spec/vectors/draft-shard-v0/`](../../spec/vectors/draft-shard-v0/README.md)
  ([ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)).

## Boundary

Host, storage, and transport crates accept only bare `Cid` values and never
receive, store, or inspect `ObjectKey`, `ObjectRef`, or application entity
payloads
([ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)).
