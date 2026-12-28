# Draft Collection Conflict and Equivocation Proof Format v0 (`draft-collection-conflict-v0`)

> **Status: Unstable / Non-durable draft.**
> This specification defines Collective's Stage 2 simulation wire format,
> direct verification rules, and delivery-order-independent classification
> rules for ADR 0013 publisher and governance conflict records:
> `EquivocationProof`, `ConcurrentHeadConflict`, `PolicyEquivocationProof`, and
> `GovernanceForkConflict`. Every assigned identifier lives in the unstable
> draft namespace (`0x80..=0xFE`), **must be rejected by durable readers**
> (`FormatPolicy::DurableOnly`), is **never** promised for long-term retention,
> and will **never** be promoted in place to a durable identifier
> ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
> [ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).
> This specification does not lock in a production signature scheme; callers
> supply explicit key-role-separated verification callbacks.

## 1. Purpose and scope

This document is the sole byte-level source of truth for the conflict-proof and
classification half of ADR 0013's pure format contract. It composes directly
over the `CollectionId`, `PolicyFormatSpec`, `PolicyRecord`,
`PolicyEndorsement`, `SignedHead`, `HeadHash`, and signing-transcript rules in
[`draft-collection-v0.md`](./draft-collection-v0.md) and the `Cid` and
primitive rules in [`draft-object-v0.md`](./draft-object-v0.md).

Governing architecture decisions:

- Immutable content-addressed Merkle DAGs
  ([ADR 0002](../../docs/adrs/0002-immutable-content-addressed-merkle-dags.md)).
- Blind-host, schema-agnostic storage objects
  ([ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md)).
- Language-independent stored formats and test vectors
  ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md)).
- Self-describing CIDs and identifier namespaces
  ([ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
- Bare-CID host boundary (zero `ObjectKey` or `ObjectRef` bytes)
  ([ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)).
- Threat model and privacy scope
  ([ADR 0012](../../docs/adrs/0012-threat-model-and-privacy-goals.md)).
- Commit history, edition chaining, and mutable collection heads
  ([ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).

Language-neutral binary fixtures and structured metadata locking every rule in
this document live in
[`spec/vectors/draft-collection-conflict-v0/`](../vectors/draft-collection-conflict-v0/README.md).

## 2. Shared primitives and draft identifier registry

This specification reuses `u8`, `u64_be`, canonical minimal unsigned LEB128
(`uvarint`), `cid_bytes`, `collection_id_bytes`, `head_hash_bytes`,
`key_sig_bytes`, `signed_head_body`, and `COLLECTION_RECORD_DOMAIN_MAGIC`
(`0x00 || ASCII "COLCOLL"`, hex `00434f4c434f4c4c`) verbatim from
[`draft-object-v0.md`](./draft-object-v0.md) and
[`draft-collection-v0.md`](./draft-collection-v0.md).

### Assigned `draft-collection-conflict-v0` identifiers

| Registry | Name | Byte | Status |
| --- | --- | --- | --- |
| Collection record kind (`record_kind`) | `draft-equivocation-proof` | `0x83` | Unstable draft |
| Collection record kind (`record_kind`) | `draft-concurrent-head-conflict` | `0x84` | Unstable draft |
| Collection record kind (`record_kind`) | `draft-policy-equivocation-proof` | `0x85` | Unstable draft |
| Collection record kind (`record_kind`) | `draft-governance-fork-conflict` | `0x86` | Unstable draft |
| Conflict record version (`conflict_version`) | `draft-conflict-v1` | `0x81` | Unstable draft |

Record kinds `0x81` (`PolicyEndorsement`) and `0x82` (`SignedHead`) are defined
in [`draft-collection-v0.md`](./draft-collection-v0.md). Every standalone record
begins with the 10-byte domain-separated header:

```text
conflict_record_header := COLLECTION_RECORD_DOMAIN_MAGIC (8 octets)
                       || record_kind (u8, 0x83..=0x86)
                       || conflict_version (u8 = 0x81)
```

Normative header rules:

1. `bytes[0..8]` must equal `00 43 4f 4c 43 4f 4c 4c` (`MalformedEncoding`).
2. `record_kind` must match the expected record type; another recognized
   collection `record_kind` (`0x81..=0x86`) yields `UnexpectedRecordKind`, and
   an unrecognized byte yields `MalformedEncoding`.
3. `conflict_version` must not be `0x00` or `0xFF` (`MalformedEncoding`), must
   be supported (`UnsupportedFormat::Unknown`), and must be allowed under the
   active `FormatPolicy` (`UnsupportedFormat::DraftNotAllowed` under
   `FormatPolicy::DurableOnly`).

## 3. Embedded self-delimiting candidate entries

Conflict records compose directly over the inner self-delimiting bodies of
`SignedHead` and `PolicyEndorsement` from
[`draft-collection-v0.md`](./draft-collection-v0.md) (omitting the outer 9-byte
`COLLECTION_RECORD_DOMAIN_MAGIC || record_kind` prefix):

```text
signed_head_entry := signed_head_body
                  || signature_count (uvarint, 1..=max_publisher_keys)
                  || publisher_signatures[0..signature_count] (key_sig_bytes)

policy_endorsement_entry := endorsement_version (u8 = 0x81)
                         || collection_id (collection_id_bytes)
                         || policy_seq (uvarint, >= 1)
                         || policy_cid (cid_bytes)
                         || signature_count (uvarint, 1..=max_governance_keys)
                         || governance_signatures[0..signature_count]
                            (key_sig_bytes)
```

Every embedded `signed_head_entry` must satisfy all `SignedHead` invariants
from `draft-collection-v0.md` Section 8 (including `9 + len(entry) <=
max_signed_head_bytes`, `seq >= 1`, timestamp consistency, and strictly
ascending duplicate-free `publisher_signatures`). Every embedded
`policy_endorsement_entry` must satisfy all `PolicyEndorsement` invariants from
`draft-collection-v0.md` Section 7 (including `9 + len(entry) <=
max_endorsement_bytes`, `policy_seq >= 1`, and strictly ascending
duplicate-free `governance_signatures`).

Keeping `signed_head_body` contiguous on the wire lets independent verifiers
compare candidate bodies directly (`body_a < body_b`), compute
`SIGNED_HEAD_SIGNING_DOMAIN || body`, and hash
`SIGNED_HEAD_HASH_DOMAIN || body` without re-encoding.

## 4. `EquivocationProof` (`record_kind = 0x83`)

Proves publisher same-key equivocation at `(policy_seq, seq)`, freezing
automatic head advancement within `policy_seq` and quarantining overlapping
publisher key(s) until stewards endorse `PolicyRecord(policy_seq + 1)`.

### 4.1 Binary encoding

```text
equivocation_proof_bytes := COLLECTION_RECORD_DOMAIN_MAGIC (8 octets)
                         || record_kind (u8 = 0x83)
                         || conflict_version (u8 = 0x81)
                         || head_a (signed_head_entry)
                         || head_b (signed_head_entry)
```

### 4.2 Structural invariants

1. `len(equivocation_proof_bytes) <= max_equivocation_proof_bytes` (checked
   before parsing; `BoundsExceeded(EquivocationProofBytes)`).
2. `head_a` and `head_b` are valid `SignedHead`s sharing exact identical:
   - `collection_id` (`CollectionIdMismatch`),
   - `policy_seq` (`PolicySequenceMismatch`),
   - `policy_cid` (`PolicyCidMismatch`), and
   - `seq` (`ConflictPositionMismatch`).
3. `signed_head_body(head_a) < signed_head_body(head_b)` in strict unsigned-byte
   lexicographic order (`==` -> `UnsortedOrDuplicateCandidates(Duplicate)`;
   `>` -> `UnsortedOrDuplicateCandidates(Unsorted)`). Because
   `signed_head_body` covers `target_cid`, `prev_head_hash`, `history_index`,
   `issued_at`, and `valid_until`, metadata-only equivocations over an
   identical `target_cid` are fully representable.
4. `signers(head_a) ∩ signers(head_b) != ∅` (`NoOverlappingSigners(Publisher)`
   if disjoint).
5. Zero trailing bytes (`MalformedEncoding`).

## 5. `ConcurrentHeadConflict` (`record_kind = 0x84`)

Records a pairwise-disjoint publisher quorum conflict at `(policy_seq, seq)`
(possible whenever `2 * publisher_threshold <= publisher_keys.len()`, including
`1-of-N` and `2-of-4`), retaining the complete verified candidate set
`H = {h_1, ..., h_k}` (`k >= 2`) with every candidate's full canonical head
body and accumulated verified signatures.

### 5.1 Binary encoding

```text
concurrent_head_conflict_bytes := COLLECTION_RECORD_DOMAIN_MAGIC (8 octets)
                               || record_kind (u8 = 0x84)
                               || conflict_version (u8 = 0x81)
                               || candidate_count
                                  (uvarint, 2..=max_head_candidates)
                               || candidates[0..candidate_count]
                                  (signed_head_entry)
```

### 5.2 Structural invariants

1. `len(concurrent_head_conflict_bytes) <= max_concurrent_head_conflict_bytes`
   (checked before parsing; `BoundsExceeded(ConcurrentHeadConflictBytes)`).
2. `candidate_count >= 2` (`InsufficientConflictCandidates`, minimum `2`) and
   `candidate_count <= max_head_candidates`
   (`BoundsExceeded(HeadConflictCandidates)`).
3. Every `candidates[i]` is a valid `SignedHead` matching `candidates[0]` on
   `(collection_id, policy_seq, policy_cid, seq)`.
4. `signed_head_body(candidates[i - 1]) < signed_head_body(candidates[i])` for
   all `i >= 1` (`UnsortedOrDuplicateCandidates`).
5. All candidates have **pairwise-disjoint** publisher signer sets
   (`S_i ∩ S_j == ∅` for all `i != j`; any overlap ->
   `OverlappingSigners { role: Publisher, candidate_index: i }`), and total
   distinct signers across `H` satisfy `<= max_publisher_keys`
   (`BoundsExceeded(PublisherKeys)`).
6. Zero trailing bytes (`MalformedEncoding`).

## 6. `PolicyEquivocationProof` (`record_kind = 0x85`)

Proves governance same-key equivocation at `policy_seq = d >= 1` descending
from shared canonical parent `prev_policy_cid = Cid(P_{d-1})`, hard-freezing
all automatic policy and head advancement until trusted out-of-band recovery.

### 6.1 Binary encoding

```text
policy_equivocation_proof_bytes := COLLECTION_RECORD_DOMAIN_MAGIC (8 octets)
                                || record_kind (u8 = 0x85)
                                || conflict_version (u8 = 0x81)
                                || prev_policy_cid (cid_bytes)
                                || endorsement_a (policy_endorsement_entry)
                                || endorsement_b (policy_endorsement_entry)
```

### 6.2 Structural invariants

1. `len(policy_equivocation_proof_bytes) <= max_policy_equivocation_proof_bytes`
   (checked before parsing; `BoundsExceeded(PolicyEquivocationProofBytes)`).
2. `prev_policy_cid` is a valid self-delimiting `Cid`.
3. `endorsement_a` and `endorsement_b` are valid `PolicyEndorsement`s
   (`policy_seq >= 1`) sharing identical `collection_id`
   (`CollectionIdMismatch`) and `policy_seq` (`PolicySequenceMismatch`).
4. Neither `endorsement_a.policy_cid` nor `endorsement_b.policy_cid` equals
   `prev_policy_cid` (`MalformedEncoding`).
5. `endorsement_a.policy_cid < endorsement_b.policy_cid` in strict unsigned-byte
   lexicographic order of canonical `cid_bytes` (`UnsortedOrDuplicateCandidates`).
6. `signers(endorsement_a) ∩ signers(endorsement_b) != ∅`
   (`NoOverlappingSigners(Governance)` if disjoint).
7. Zero trailing bytes (`MalformedEncoding`).

## 7. `GovernanceForkConflict` (`record_kind = 0x86`)

Records a pairwise-disjoint governance quorum fork at `policy_seq = d >= 1`
from shared canonical parent `prev_policy_cid = Cid(P_{d-1})` (including
default `1-of-2`, `1-of-3`, and `2-of-4` governance), hard-freezing all
automatic policy and head advancement until trusted out-of-band recovery.

### 7.1 Binary encoding

```text
governance_fork_conflict_bytes := COLLECTION_RECORD_DOMAIN_MAGIC (8 octets)
                               || record_kind (u8 = 0x86)
                               || conflict_version (u8 = 0x81)
                               || prev_policy_cid (cid_bytes)
                               || candidate_count
                                  (uvarint, 2..=max_policy_candidates)
                               || endorsements[0..candidate_count]
                                  (policy_endorsement_entry)
```

### 7.2 Structural invariants

1. `len(governance_fork_conflict_bytes) <= max_governance_fork_conflict_bytes`
   (checked before parsing; `BoundsExceeded(GovernanceForkConflictBytes)`).
2. `prev_policy_cid` is a valid self-delimiting `Cid`.
3. `candidate_count >= 2` (`InsufficientConflictCandidates`) and
   `candidate_count <= max_policy_candidates`
   (`BoundsExceeded(PolicyConflictCandidates)`).
4. Every `endorsements[i]` is a valid `PolicyEndorsement` (`policy_seq >= 1`)
   whose `policy_cid != prev_policy_cid` (`MalformedEncoding`), matching
   `endorsements[0]` on `(collection_id, policy_seq)`.
5. `endorsements[i - 1].policy_cid < endorsements[i].policy_cid` strictly for
   all `i >= 1` (`UnsortedOrDuplicateCandidates`).
6. All endorsements have **pairwise-disjoint** governance signer sets
   (`G_i ∩ G_j == ∅` for all `i != j`; any overlap ->
   `OverlappingSigners { role: Governance, candidate_index: i }`), and total
   distinct signers satisfy `<= max_governance_keys`
   (`BoundsExceeded(GovernanceKeys)`).
7. Zero trailing bytes (`MalformedEncoding`).

## 8. Ordered pure clock-free classification and verification rules

All classifiers and direct verifiers stay strictly pure and clock-free (zero
wall-clock access, zero ambient randomness, zero I/O, zero `ObjectKey` bytes).

### 8.1 Pre-classification `PolicyFormatSpec` enforcement (`classify_policy_conflict`)

Given `expected_policy_seq >= 1`, `candidates: [(raw_policy_bytes,
PolicyEndorsement)]`, `VerifiedPolicyChain`, bounds, `FormatPolicy`, and
`verify_governance`:

1. Validate bounds, `expected_policy_seq >= 1`, and `candidates.len() >= 1`,
   and look up verified parent `P_{d-1}` (`policy_seq == expected_policy_seq -
   1`, else `UnknownPolicyEpoch`).
2. **Validate `P_{d-1}.next_policy_format` support FIRST:** require all
   five identifiers and the [full schema pin](./draft-namespaced-policy-record-v0.md#verification-order)
   **before** inspecting any candidate bytes. `UnsupportedFormat` and
   `UnsupportedSchema` indicate `PolicyGap`, never a governance fork.
3. For every candidate step, run full successor verification
   (`draft-collection-v0.md` Section 9.1 Step 3):
   - Enforce exact mandated `(cid_version, hash_algorithm)` on
     `endorsement.policy_cid` (`NonCanonicalFormat`),
   - Verify raw-byte CID over `raw_policy_bytes` before parsing
     (`RawRecordTooLarge` / `CidMismatch`, `Peer` fault),
   - Reject an unsupported serialization, including retired `0x81`, as
     `UnsupportedFormat` (`Unknown`). Enforce the pinned outer format,
     no compression and no encryption (`NonCanonicalFormat`). Check the
     complete schema before the fields (`NonCanonicalSchema` on mismatch),
   - Decode `PolicyRecord`, verify `policy_seq == d`, `collection_id`,
     `prev_policy_cid == Cid(P_{d-1})`, and `links == [Cid(P_{d-1})]`,
   - Verify every governance signature in `endorsement` against
     `P_{d-1}.governance_keys` (`UnauthorizedSigner`, `InvalidSignature`) and
     quorum `>= P_{d-1}.governance_threshold` (`InsufficientQuorum`).
4. Group verified steps by canonical `policy_cid` (sorted ascending) and merge
   verified `(GovernancePublicKey, SignatureBytes)` pairs commutatively and
   associatively (retaining the shortest verified signature, breaking
   equal-length ties lexicographically, when the same key signs the same
   `policy_cid` multiple times). Accumulated verified
   `(key, signature)` evidence is maintained separately from the bounded wire
   `PolicyEndorsement` representation so incremental classifications never drop
   verified signatures when a merged union exceeds `max_endorsement_bytes` or a
   combined conflict/proof byte limit:
   - `1` distinct `policy_cid` -> `Equivalent` (idempotent signer-union merge;
     never a false governance fork). The emitted wire `PolicyEndorsement`
     carries the full union if it fits `max_endorsement_bytes` and
     `max_governance_keys`, or otherwise the canonical minimal
     `governance_threshold`-signature subset minimizing total encoded
     `key_sig_bytes` length (tie-breaking by ascending public key).
   - `>= 2` distinct `policy_cid`s and any pair overlaps (`G_i ∩ G_j != ∅`) ->
     `Equivocation` emitting canonical `PolicyEquivocationProof` (using the
     canonical size-aware selection rule in Section 8.2.1 below) and the
     complete `offending_keys` union across all overlapping pairs, while
     preserving every candidate's complete accumulated verified
     `(key, signature)` map.
   - `>= 2` distinct `policy_cid`s and all pairs pairwise disjoint ->
     `GovernanceFork` emitting canonical `GovernanceForkConflict` (using full
     unions where individual and combined bounds fit, falling back per
     candidate or across all candidates to canonical minimal
     `governance_threshold`-signature subsets ordered by ascending
     `(encoded_key_sig_len, public_key)` if individual or combined byte/key
     bounds are tight) while preserving every candidate's complete accumulated
     verified `(key, signature)` map.

### 8.2 Delivery-order-independent head classification (`classify_head_conflict`)

Given `candidates: [SignedHead]` (plus any previously retained verified head
candidates during incremental classification), `VerifiedPolicyChain`, bounds,
`FormatPolicy`, and `verify_publisher`:

1. Validate bounds and require at least one candidate.
2. For every candidate head (and every retained candidate's accumulated
   verified signatures), look up `VerifiedPolicyChain.entry_at(head.policy_seq)`
   (`UnknownPolicyEpoch` if absent), verify canonical `policy_cid` format and
   value (`NonCanonicalFormat` before `PolicyCidMismatch`), verify
   `prev_head_hash` algorithm matches `epoch_hash_algorithm`
   (`NonCanonicalFormat`), verify `seq >= min_head_seq`, verify every publisher
   signature and quorum `>= publisher_threshold`, compute epoch-pinned
   `head_hash`, and verify all candidates share the same `(policy_seq, seq)`
   (`ConflictPositionMismatch`).
3. Group verified heads by canonical `signed_head_body` bytes (sorted
   ascending) and merge verified `(PublisherPublicKey, SignatureBytes)` pairs
   commutatively and associatively (retaining the shortest verified signature
   per key, breaking equal-length ties lexicographically, and keeping complete
   verified `(key, signature)` evidence independently of
   `max_signed_head_bytes`):
   - `1` distinct body -> `Equivalent` (idempotent signer-union merge; never a
     false conflict; bounded wire `SignedHead` uses full union when it fits, or
     canonical minimal `publisher_threshold` subset ordered by ascending
     `(encoded_key_sig_len, public_key)` otherwise).
   - `>= 2` distinct bodies and any pair overlaps (`S_i ∩ S_j != ∅`, including
     overlap revealed when a later duplicate body introduces a new verified
     signer) -> `Equivocation` emitting canonical `EquivocationProof` (using
     Section 8.2.1), all `offending_keys` across all overlapping pairs, and the
     full retained verified candidate set `H` with complete accumulated
     `(key, signature)` evidence.
   - `>= 2` distinct bodies and all pairs pairwise disjoint -> `Concurrent`
     emitting canonical `ConcurrentHeadConflict` (falling back to canonical
     minimal `publisher_threshold` subsets when individual `max_signed_head_bytes`
     or combined `max_concurrent_head_conflict_bytes` limits are tight) while
     retaining the complete verified candidate set `H = {h_1, ..., h_k}` and
     complete accumulated `(key, signature)` evidence.

#### 8.2.1 Canonical size-aware bounded subset selection rule

Both `classify_head_conflict` (`classify_head_conflict_incremental`) and
`classify_policy_conflict` (`classify_policy_conflict_incremental`) construct
bounded wire records deterministically from the canonical accumulated
`(key, signature)` maps (so output is 100% delivery-order independent across
batch and incremental arrivals):

1. **Per-key canonical signature merge:** When multiple verified signatures are
   observed for the same `(canonical_body, key)`, retain the signature
   minimizing `(len(s), s)` (shortest verified signature first, breaking
   equal-length ties by ascending raw unsigned bytes). Because `uvarint` length
   is monotonically non-decreasing in `len(s)`, each retained key carries its
   minimum-size verified encoding independently of arrival order.
2. **Per-signature encoded weight:** Define
   `w(k, s) = len(uvarint(len(k))) + len(k) + len(uvarint(len(s))) + len(s)`
   (the exact canonical `key_sig_bytes` wire length).
3. **Single-record minimal subset (no required shared key):** When a full
   signature union exceeds its single-record byte/key bound (or a combined
   disjoint-conflict byte/key bound), select the first `threshold` entries
   sorted strictly ascending by `(w(k, s), k)`.
4. **Equivocation proof selection (preserving a shared signer):** Scan
   overlapping candidate pairs `(i, j)` in ascending canonical candidate order
   (`i < j`) and emit the proof for the first pair that admits a fitting proof:
   - **Full-union fast path:** If both full signature unions satisfy individual
     record bounds (`max_signed_head_bytes` / `max_endorsement_bytes` and
     `max_publisher_keys` / `max_governance_keys`) **and** the combined proof
     limit (`max_equivocation_proof_bytes` /
     `max_policy_equivocation_proof_bytes`), emit the full-union proof.
   - **Size-aware minimal shared-signer fallback:** Otherwise, for each shared
     key `k_shared ∈ overlap(i, j)`, construct `sub_a` (and `sub_b`) as
     `{k_shared}` plus the first `threshold - 1` remaining entries from side
     `a` (resp. `b`) sorted strictly ascending by `(w(k, s), k)`. Filter to
     shared keys whose `(sub_a, sub_b)` satisfy **both** individual record
     bounds and the combined proof byte bound, and select the fitting pair
     minimizing `(combined_proof_len, k_shared)`. Because every key retains its
     shortest verified signature and `sub_a` and `sub_b` independently minimize
     encoded entry length for any fixed `k_shared`, a fitting self-proving proof
     is guaranteed to be found whenever one exists.

### 8.3 Direct verification of gossiped conflict proofs

`verify_equivocation_proof`, `verify_concurrent_head_conflict`,
`verify_policy_equivocation_proof`, and `verify_governance_fork_conflict`
verify incoming conflict records directly against their referenced historical
or active epoch in `VerifiedPolicyChain` (never applying `local_head_pos`
rollback suppression so late-arriving proofs still quarantine offending keys
and freeze compromised epochs or forked chains). Direct governance proof
verification always enforces `P_{d-1}.next_policy_format` support and
canonicality on every competing `PolicyRecord` before accepting the proof.

**Host integration (non-normative).** The [local conflict state
machine](../../crates/collective-host/docs/internal/collection.md#conflict-evidence-and-review)
retains complete signed candidates, not just the pair in a proof. Quarantine,
operator branch pins, `Superseded` status and reader acknowledgment are local
decisions, not additional wire fields. Resolution uses ordinary
[`Commit`](./draft-namespaced-commit-v0.md) and
[`HistoryIndex`](./draft-namespaced-history-index-v0.md) objects and one successor
`SignedHead`. Intermediate commits still link only their data roots. Reader
rosters remain opaque inside [`AccessEnvelope`](./draft-namespaced-access-envelope-v0.md);
neither roster identities nor read keys enter conflict records.
The [scoped peer exchange](../../crates/collective-host/src/collection/wire/mod.rs)
serves publisher proofs by position. Governance replies carry the canonical
proof or disjoint fork alongside the exact competing policy objects in
endorsement order. These objects are verified against the shared parent;
they are not new fields of the conflict record.

## 9. Normative `draft-collection-conflict-v0` bounds and fault attribution

| Bound | `draft-collection-conflict-v0` default | Minimum invariant | Error on violation |
| --- | --- | --- | --- |
| `max_head_candidates` | `64` | `2..=65,535` | `BoundsExceeded(HeadConflictCandidates)` |
| `max_policy_candidates` | `64` | `2..=65,535` | `BoundsExceeded(PolicyConflictCandidates)` |
| `max_equivocation_proof_bytes` | `131,072` (128 KiB) | `>= 10` | `BoundsExceeded(EquivocationProofBytes)` |
| `max_concurrent_head_conflict_bytes` | `262,144` (256 KiB) | `>= 10` | `BoundsExceeded(ConcurrentHeadConflictBytes)` |
| `max_policy_equivocation_proof_bytes` | `131,072` (128 KiB) | `>= 10` | `BoundsExceeded(PolicyEquivocationProofBytes)` |
| `max_governance_fork_conflict_bytes` | `262,144` (256 KiB) | `>= 10` | `BoundsExceeded(GovernanceForkConflictBytes)` |

Fault attribution extends `draft-collection-v0.md` Section 10:

- **`Peer`:** `RawRecordTooLarge`, `CidMismatch` (raw `PolicyRecord` bytes
  verified before parsing).
- **`PolicyGap`:** `UnsupportedFormat` or `UnsupportedSchema` (unrecognized
  `conflict_version`, serialization or schedule, or `FormatPolicy::DurableOnly`).
- **`Protocol`:** `NonCanonicalFormat`, `NonCanonicalSchema`,
  `MalformedEncoding`, `BoundsExceeded`,
  `UnexpectedRecordKind`, `ConflictPositionMismatch`,
  `InsufficientConflictCandidates`, `UnsortedOrDuplicateCandidates`,
  `NoOverlappingSigners`, `OverlappingSigners`, and all signature, quorum,
  link, and context mismatch errors.
