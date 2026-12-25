//! Pure, clock-free verifiers and delivery-order-independent classifiers for
//! ADR 0013 policy and head conflicts (`classify_policy_conflict`,
//! `classify_head_conflict`, and direct verification of gossiped conflict
//! proofs).
//!
//! Enforces:
//! - Mandated per-position `PolicyFormatSpec` validation strictly **before**
//!   any fork classification (`UnsupportedFormat` on un-upgraded hosts;
//!   `NonCanonicalFormat` on non-canonical hash/codec encodings — never
//!   misclassified as governance forks).
//! - Idempotent signer-union merging for equivalent canonical `PolicyRecord`
//!   and `SignedHead` bodies carrying different valid signature subsets (never
//!   producing false forks), immediately checking newly retained verified
//!   signers against every rival candidate so equivocation escalation is 100%
//!   delivery-order independent.
//! - Complete verified candidate-set retention `H = {h_1, ..., h_k}` (full
//!   canonical head bodies + accumulated verified signer sets) across 2, 3, or
//!   more concurrent disjoint-quorum candidates.
//! - Direct verification of late-arriving gossiped proofs against historical
//!   verified policy epochs without `local_head_pos` rollback suppression.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use crate::cid::{Cid, HashAlgorithm};
use crate::collection::conflict::evidence::{
    MergedHeadAcc, MergedPolicyAcc, build_bounded_endorsement, build_bounded_head,
    build_canonical_head_equivocation_proof, build_canonical_policy_equivocation_proof,
    build_merged_endorsement, build_merged_head, check_expected_head_position,
    insert_merged_policy_acc, lookup_head_policy_entry, lookup_parent_policy_entry,
    merge_signature, select_minimal_size_subset, verify_prev_policy_cid_matches,
    verify_retained_signatures,
};
use crate::collection::conflict::types::{
    ConcurrentHeadConflict, ConflictBounds, ConflictVersion, EquivocationProof,
    GovernanceForkConflict, PolicyEquivocationProof,
};
use crate::collection::error::{
    CollectionBoundKind, CollectionBounds, CollectionError, ThresholdRole,
};
use crate::collection::head::{HeadHash, HeadPosition, SignedHead};
use crate::collection::id::CollectionId;
use crate::collection::policy::{
    GovernancePublicKey, PolicyEndorsement, PolicyRecord, PublisherPublicKey, SignatureBytes,
};
use crate::collection::verify::{
    PolicyChainStep, VerifiedPolicyChain, VerifiedPolicyEntry, verify_signed_head_against_entry,
    verify_successor_step,
};
use crate::collection::wire::{
    encode_signed_head_body, policy_endorsement_signing_transcript, signed_head_signing_transcript,
};
use crate::error::ObjectBounds;
use crate::id::FormatPolicy;

/// One merged, verified [`SignedHead`] candidate retaining its full canonical
/// head body (`target_cid`, `prev_head_hash`, `history_index`, `issued_at`,
/// `valid_until`), epoch-pinned `head_hash`, bounded wire representation
/// (`head`), and complete accumulated verified publisher `(key, signature)`
/// evidence (`verified_signers` and `verified_signatures`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedHeadCandidate {
    /// Bounded canonical wire `SignedHead` representation (carries all
    /// accumulated verified signatures when they fit individual and combined
    /// wire bounds, or a canonical minimal `>= publisher_threshold` subset
    /// otherwise).
    pub head: SignedHead,
    pub head_hash: HeadHash,
    pub verified_signers: BTreeSet<PublisherPublicKey>,
    /// Complete accumulated verified `(key, signature)` evidence retained
    /// across equivalent-body merges regardless of single-record wire limits.
    pub verified_signatures: BTreeMap<PublisherPublicKey, SignatureBytes>,
}

/// One merged, verified successor [`PolicyRecord`] candidate at
/// `policy_seq = d >= 1` retaining its canonical `policy_cid`, epoch hash
/// algorithm, bounded wire [`PolicyEndorsement`], and complete accumulated
/// verified governance `(key, signature)` evidence (`verified_signers` and
/// `verified_signatures`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedPolicyCandidate {
    pub record: PolicyRecord,
    pub policy_cid: Cid,
    pub epoch_hash_algorithm: HashAlgorithm,
    /// Bounded canonical wire `PolicyEndorsement` representation (carries all
    /// accumulated verified signatures when they fit individual and combined
    /// wire bounds, or a canonical minimal `>= governance_threshold` subset
    /// otherwise).
    pub endorsement: PolicyEndorsement,
    pub verified_signers: BTreeSet<GovernancePublicKey>,
    /// Complete accumulated verified `(key, signature)` evidence retained
    /// across equivalent-body merges regardless of single-record wire limits.
    pub verified_signatures: BTreeMap<GovernancePublicKey, SignatureBytes>,
}

/// Previously retained verified policy candidate paired with its exact raw
/// canonical `PolicyRecord` bytes for incremental policy conflict
/// classification via [`classify_policy_conflict_incremental`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetainedPolicyCandidate<'a> {
    pub raw_policy_bytes: &'a [u8],
    pub candidate: &'a VerifiedPolicyCandidate,
}

/// Order-independent classification output of [`classify_head_conflict`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeadConflictClassification {
    /// All input heads carried the exact same canonical body; verified
    /// publisher signatures merged idempotently with zero conflict.
    Equivalent { candidate: VerifiedHeadCandidate },
    /// Two or more distinct canonical head bodies at `(policy_seq, seq)`
    /// carried pairwise-disjoint accumulated authorized publisher signer sets
    /// (`S_a ∩ S_b == ∅`). Retains the complete verified candidate set
    /// `H = {h_1, ..., h_k}`.
    Concurrent {
        conflict: ConcurrentHeadConflict,
        candidates: Vec<VerifiedHeadCandidate>,
    },
    /// Two or more distinct canonical head bodies at `(policy_seq, seq)`
    /// shared at least one accumulated verified publisher signer
    /// (`S_a ∩ S_b != ∅`), forming a self-proving [`EquivocationProof`] and
    /// quarantining all overlapping publisher keys across `H`.
    Equivocation {
        proof: EquivocationProof,
        offending_keys: BTreeSet<PublisherPublicKey>,
        candidates: Vec<VerifiedHeadCandidate>,
    },
}

impl HeadConflictClassification {
    /// Returns all retained verified head candidates in canonical ascending
    /// head-body order (length `1` for [`Self::Equivalent`], `>= 2` for
    /// [`Self::Concurrent`] and [`Self::Equivocation`]).
    #[must_use]
    pub fn candidates(&self) -> &[VerifiedHeadCandidate] {
        match self {
            Self::Equivalent { candidate } => core::slice::from_ref(candidate),
            Self::Concurrent { candidates, .. } | Self::Equivocation { candidates, .. } => {
                candidates
            }
        }
    }
}

/// Order-independent classification output of [`classify_policy_conflict`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PolicyConflictClassification {
    /// All input steps authenticated the exact same canonical `PolicyRecord`
    /// (`policy_cid`); verified governance signatures merged idempotently
    /// without a governance fork.
    Equivalent { candidate: VerifiedPolicyCandidate },
    /// Two or more genuinely distinct canonical `PolicyRecord` bodies at
    /// `policy_seq = d >= 1` from shared parent `P_{d-1}` carried
    /// pairwise-disjoint accumulated authorized governance signer sets
    /// (`G_a ∩ G_b == ∅`, e.g. default `1-of-2` or `2-of-4`).
    GovernanceFork {
        conflict: GovernanceForkConflict,
        candidates: Vec<VerifiedPolicyCandidate>,
    },
    /// Two or more genuinely distinct canonical `PolicyRecord` bodies at
    /// `policy_seq = d >= 1` from shared parent `P_{d-1}` shared at least one
    /// accumulated verified governance signer (`G_a ∩ G_b != ∅`), forming a
    /// self-proving [`PolicyEquivocationProof`] and quarantining all
    /// overlapping governance keys.
    Equivocation {
        proof: PolicyEquivocationProof,
        offending_keys: BTreeSet<GovernancePublicKey>,
        candidates: Vec<VerifiedPolicyCandidate>,
    },
}

impl PolicyConflictClassification {
    /// Returns all retained verified policy candidates in canonical ascending
    /// `policy_cid` order (length `1` for [`Self::Equivalent`], `>= 2` for
    /// [`Self::GovernanceFork`] and [`Self::Equivocation`]).
    #[must_use]
    pub fn candidates(&self) -> &[VerifiedPolicyCandidate] {
        match self {
            Self::Equivalent { candidate } => core::slice::from_ref(candidate),
            Self::GovernanceFork { candidates, .. } | Self::Equivocation { candidates, .. } => {
                candidates
            }
        }
    }
}

/// Direct verification output of [`verify_equivocation_proof`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedEquivocationProof {
    pub collection_id: CollectionId,
    pub position: HeadPosition,
    pub policy_cid: Cid,
    pub head_a_hash: HeadHash,
    pub head_b_hash: HeadHash,
    pub verified_signers_a: BTreeSet<PublisherPublicKey>,
    pub verified_signers_b: BTreeSet<PublisherPublicKey>,
    pub offending_keys: BTreeSet<PublisherPublicKey>,
}

/// Direct verification output of [`verify_concurrent_head_conflict`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedConcurrentHeadConflict {
    pub collection_id: CollectionId,
    pub position: HeadPosition,
    pub policy_cid: Cid,
    pub candidates: Vec<VerifiedHeadCandidate>,
}

/// Direct verification output of [`verify_policy_equivocation_proof`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedPolicyEquivocationProof {
    pub collection_id: CollectionId,
    pub policy_seq: u64,
    pub prev_policy_cid: Cid,
    pub candidate_a: VerifiedPolicyCandidate,
    pub candidate_b: VerifiedPolicyCandidate,
    pub offending_keys: BTreeSet<GovernancePublicKey>,
}

/// Direct verification output of [`verify_governance_fork_conflict`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedGovernanceForkConflict {
    pub collection_id: CollectionId,
    pub policy_seq: u64,
    pub prev_policy_cid: Cid,
    pub candidates: Vec<VerifiedPolicyCandidate>,
}

/// Pure, clock-free, delivery-order-independent classifier for [`SignedHead`]
/// observations at a single `(policy_seq, seq)` position (ADR 0013).
///
/// Enforces in exact order:
/// 1. Validates bounds and requires at least one candidate head.
/// 2. Verifies every head against its epoch entry in `verified_chain`
///    (enforcing canonical `policy_cid` format, epoch-pinned `prev_head_hash`
///    format, `min_head_seq`, and publisher signature quorum via
///    `verify_publisher`) and confirms all candidates target the exact same
///    `(policy_seq, seq)` position.
/// 3. Groups by canonical `signed_head_body` bytes and performs an idempotent,
///    commutative, associative signer-union merge across equivalent bodies
///    (never producing false forks).
/// 4. Immediately checks accumulated verified signer sets across every pair of
///    distinct bodies so escalation from [`ConcurrentHeadConflict`] to
///    [`EquivocationProof`] upon duplicate-body signature arrival is 100%
///    independent of delivery order.
/// 5. Preserves the complete verified candidate set `H = {h_1, ..., h_k}`
///    (full canonical head bodies + accumulated signatures) for 2, 3, or more
///    candidates.
///
/// # Errors
///
/// Returns the exact [`CollectionError`] on validation, format, signature,
/// quorum, position mismatch, or bound failures.
pub fn classify_head_conflict<F>(
    candidates: &[SignedHead],
    verified_chain: &VerifiedPolicyChain,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
    verify_publisher: F,
) -> Result<HeadConflictClassification, CollectionError>
where
    F: FnMut(&PublisherPublicKey, &[u8], &[u8]) -> bool,
{
    classify_head_conflict_incremental(
        &[],
        candidates,
        verified_chain,
        collection_bounds,
        conflict_bounds,
        policy,
        verify_publisher,
    )
}

/// Incremental counterpart to [`classify_head_conflict`] that re-verifies and
/// merges previously retained [`VerifiedHeadCandidate`] evidence (including all
/// accumulated `verified_signatures` beyond single-head wire limits) together
/// with newly arrived [`SignedHead`] observations.
///
/// Guarantees identical output regardless of whether observations arrive in one
/// batch or across arbitrary incremental deliveries, even under tight
/// `max_signed_head_bytes` or `max_equivocation_proof_bytes` limits.
///
/// # Errors
///
/// Returns the exact [`CollectionError`] on validation, format, signature,
/// quorum, position mismatch, retained-state consistency, or bound failures.
pub fn classify_head_conflict_incremental<F>(
    retained: &[VerifiedHeadCandidate],
    incoming: &[SignedHead],
    verified_chain: &VerifiedPolicyChain,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
    mut verify_publisher: F,
) -> Result<HeadConflictClassification, CollectionError>
where
    F: FnMut(&PublisherPublicKey, &[u8], &[u8]) -> bool,
{
    collection_bounds.validate()?;
    conflict_bounds.validate()?;
    if retained.is_empty() && incoming.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "head conflict classification requires at least one candidate",
        });
    }

    let mut expected_position: Option<HeadPosition> = None;
    let mut epoch_entry_ref: Option<&VerifiedPolicyEntry> = None;
    let mut merged: BTreeMap<Vec<u8>, MergedHeadAcc> = BTreeMap::new();

    for retained_cand in retained {
        let head = &retained_cand.head;
        let entry = lookup_head_policy_entry(verified_chain, head.policy_seq())?;
        let (head_hash, _) = verify_signed_head_against_entry(
            head,
            verified_chain.collection_id(),
            entry,
            collection_bounds,
            policy,
            &mut verify_publisher,
        )?;
        if head_hash != retained_cand.head_hash {
            return Err(CollectionError::MalformedEncoding {
                detail: "retained VerifiedHeadCandidate head_hash does not match head body",
            });
        }
        check_expected_head_position(
            &mut expected_position,
            &mut epoch_entry_ref,
            head.position(),
            entry,
        )?;
        verify_retained_signatures(
            &retained_cand.verified_signers,
            &retained_cand.verified_signatures,
            head.publisher_signatures()
                .iter()
                .map(|s| (&s.public_key, &s.signature)),
            entry.record.publisher_keys(),
            ThresholdRole::Publisher,
            collection_bounds,
            || signed_head_signing_transcript(head),
            &mut verify_publisher,
        )?;

        let body = encode_signed_head_body(head);
        let body_len = body.len();
        let acc = merged.entry(body).or_insert_with(|| MergedHeadAcc {
            template: head.clone(),
            body_len,
            head_hash,
            signatures: BTreeMap::new(),
        });
        for sig in head.publisher_signatures() {
            merge_signature(&mut acc.signatures, &sig.public_key, &sig.signature);
        }
        for (pk, sig) in &retained_cand.verified_signatures {
            merge_signature(&mut acc.signatures, pk, sig);
        }
    }

    for head in incoming {
        let entry = lookup_head_policy_entry(verified_chain, head.policy_seq())?;
        let (head_hash, _) = verify_signed_head_against_entry(
            head,
            verified_chain.collection_id(),
            entry,
            collection_bounds,
            policy,
            &mut verify_publisher,
        )?;
        check_expected_head_position(
            &mut expected_position,
            &mut epoch_entry_ref,
            head.position(),
            entry,
        )?;

        let body = encode_signed_head_body(head);
        let body_len = body.len();
        let acc = merged.entry(body).or_insert_with(|| MergedHeadAcc {
            template: head.clone(),
            body_len,
            head_hash,
            signatures: BTreeMap::new(),
        });
        for sig in head.publisher_signatures() {
            merge_signature(&mut acc.signatures, &sig.public_key, &sig.signature);
        }
    }

    let entry = epoch_entry_ref.expect("retained or incoming is non-empty");
    let threshold = usize::from(entry.record.publisher_threshold());
    let accs: Vec<MergedHeadAcc> = merged.into_values().collect();

    if accs.len() == 1 {
        let acc = accs.into_iter().next().expect("len == 1");
        let bounded_head = build_bounded_head(&acc, threshold, collection_bounds, policy)?;
        let verified_signers: BTreeSet<PublisherPublicKey> =
            acc.signatures.keys().cloned().collect();
        return Ok(HeadConflictClassification::Equivalent {
            candidate: VerifiedHeadCandidate {
                head: bounded_head,
                head_hash: acc.head_hash,
                verified_signers,
                verified_signatures: acc.signatures,
            },
        });
    }

    // Check pairwise signer overlap across canonical body-sorted candidates.
    let signer_sets: Vec<BTreeSet<PublisherPublicKey>> = accs
        .iter()
        .map(|acc| acc.signatures.keys().cloned().collect())
        .collect();
    let mut offending_keys = BTreeSet::new();
    let mut overlap_pairs: Vec<(usize, usize, BTreeSet<PublisherPublicKey>)> = Vec::new();
    for i in 0..signer_sets.len() {
        for j in (i + 1)..signer_sets.len() {
            let pair_overlap: BTreeSet<PublisherPublicKey> = signer_sets[i]
                .intersection(&signer_sets[j])
                .cloned()
                .collect();
            if !pair_overlap.is_empty() {
                offending_keys.extend(pair_overlap.iter().cloned());
                overlap_pairs.push((i, j, pair_overlap));
            }
        }
    }

    if !overlap_pairs.is_empty() {
        let mut chosen: Option<(usize, usize, EquivocationProof)> = None;
        let mut first_err: Option<CollectionError> = None;
        for (idx_a, idx_b, pair_overlap) in &overlap_pairs {
            match build_canonical_head_equivocation_proof(
                &accs[*idx_a],
                &accs[*idx_b],
                pair_overlap,
                threshold,
                collection_bounds,
                conflict_bounds,
                policy,
            ) {
                Ok(proof) => {
                    chosen = Some((*idx_a, *idx_b, proof));
                    break;
                }
                Err(err) => {
                    first_err.get_or_insert(err);
                }
            }
        }
        let (idx_a, idx_b, proof) = match chosen {
            Some(c) => c,
            None => return Err(first_err.expect("overlap_pairs is non-empty")),
        };

        let mut all_candidates = Vec::with_capacity(accs.len());
        for (idx, (acc, signers)) in accs.into_iter().zip(signer_sets).enumerate() {
            let head = if idx == idx_a {
                proof.head_a().clone()
            } else if idx == idx_b {
                proof.head_b().clone()
            } else {
                build_bounded_head(&acc, threshold, collection_bounds, policy)?
            };
            all_candidates.push(VerifiedHeadCandidate {
                head,
                head_hash: acc.head_hash,
                verified_signers: signers,
                verified_signatures: acc.signatures,
            });
        }
        return Ok(HeadConflictClassification::Equivocation {
            proof,
            offending_keys,
            candidates: all_candidates,
        });
    }

    if accs.len() > conflict_bounds.max_head_candidates {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::HeadConflictCandidates,
            actual: accs.len(),
            limit: conflict_bounds.max_head_candidates,
        });
    }

    let mut heads = Vec::with_capacity(accs.len());
    for acc in &accs {
        heads.push(build_bounded_head(
            acc,
            threshold,
            collection_bounds,
            policy,
        )?);
    }

    let conflict = match ConcurrentHeadConflict::new(
        ConflictVersion::DRAFT_V1,
        heads,
        collection_bounds,
        conflict_bounds,
        policy,
    ) {
        Ok(conflict) => conflict,
        Err(CollectionError::BoundsExceeded {
            kind:
                CollectionBoundKind::ConcurrentHeadConflictBytes | CollectionBoundKind::PublisherKeys,
            ..
        }) => {
            let mut minimal_heads = Vec::with_capacity(accs.len());
            for acc in &accs {
                let subset = select_minimal_size_subset(&acc.signatures, threshold);
                minimal_heads.push(build_merged_head(
                    &acc.template,
                    &subset,
                    collection_bounds,
                    policy,
                )?);
            }
            ConcurrentHeadConflict::new(
                ConflictVersion::DRAFT_V1,
                minimal_heads,
                collection_bounds,
                conflict_bounds,
                policy,
            )?
        }
        Err(err) => return Err(err),
    };

    let verified_candidates = accs
        .into_iter()
        .zip(signer_sets)
        .zip(conflict.candidates().iter().cloned())
        .map(|((acc, signers), head)| VerifiedHeadCandidate {
            head,
            head_hash: acc.head_hash,
            verified_signers: signers,
            verified_signatures: acc.signatures,
        })
        .collect();

    Ok(HeadConflictClassification::Concurrent {
        conflict,
        candidates: verified_candidates,
    })
}

/// Pure, clock-free, delivery-order-independent classifier for successor
/// `PolicyRecord` + `PolicyEndorsement` observations at `expected_policy_seq >= 1`
/// descending from shared parent `P_{expected_policy_seq - 1}` in
/// `verified_chain` (ADR 0013).
///
/// Enforces in exact order:
/// 1. Validates bounds, `expected_policy_seq >= 1`, non-empty `candidates`, and
///    looks up verified parent `P_{d-1}` in `verified_chain`.
/// 2. **Pre-classification `PolicyFormatSpec` check:** validates
///    `P_{d-1}.next_policy_format` is supported under `policy` **before**
///    inspecting any candidate bytes (`UnsupportedFormat` / `PolicyGap` on
///    un-upgraded hosts — never misclassified as `NonCanonicalFormat` or a
///    governance fork).
/// 3. Runs full successor validation (`verify_successor_step`) on every
///    candidate step — enforcing exact mandated `PolicyFormatSpec`
///    (`NonCanonicalFormat` on non-canonical hash, envelope, codec, compression,
///    encryption, or `policy_version`), Step 1 raw-byte CID check (`Peer`
///    fault), exact `links == [Cid(P_{d-1})]`, and detached governance quorum
///    signatures via `verify_governance`.
/// 4. Groups verified candidates by canonical `policy_cid` and performs an
///    idempotent, commutative, associative governance signer-union merge across
///    equivalent endorsements (`A+B` + `A+C` -> `{A, B, C}`, never a false
///    governance fork).
/// 5. Classifies distinct canonical `policy_cid`s into
///    [`PolicyEquivocationProof`] (`G_a ∩ G_b != ∅`, order-independent
///    escalation when a later duplicate endorsement adds an overlapping signer)
///    or [`GovernanceForkConflict`] (pairwise-disjoint quorums, including
///    default `1-of-2` and `2-of-4`).
///
/// # Errors
///
/// Returns the exact [`CollectionError`] and [`crate::CollectionFaultAttribution`].
#[allow(clippy::too_many_arguments)]
pub fn classify_policy_conflict<F>(
    expected_policy_seq: u64,
    candidates: &[PolicyChainStep<'_>],
    verified_chain: &VerifiedPolicyChain,
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
    verify_governance: F,
) -> Result<PolicyConflictClassification, CollectionError>
where
    F: FnMut(&GovernancePublicKey, &[u8], &[u8]) -> bool,
{
    classify_policy_conflict_incremental(
        expected_policy_seq,
        &[],
        candidates,
        verified_chain,
        object_bounds,
        collection_bounds,
        conflict_bounds,
        policy,
        verify_governance,
    )
}

/// Incremental counterpart to [`classify_policy_conflict`] that re-verifies and
/// merges previously retained [`RetainedPolicyCandidate`] evidence (including
/// all accumulated governance `verified_signatures` beyond single-endorsement
/// wire limits) together with newly arrived [`PolicyChainStep`] observations.
///
/// Guarantees identical output regardless of whether observations arrive in one
/// batch or across arbitrary incremental deliveries, even under tight
/// `max_endorsement_bytes` or `max_policy_equivocation_proof_bytes` limits.
///
/// # Errors
///
/// Returns the exact [`CollectionError`] and [`crate::CollectionFaultAttribution`].
#[allow(clippy::too_many_arguments)]
pub fn classify_policy_conflict_incremental<F>(
    expected_policy_seq: u64,
    retained: &[RetainedPolicyCandidate<'_>],
    incoming: &[PolicyChainStep<'_>],
    verified_chain: &VerifiedPolicyChain,
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
    mut verify_governance: F,
) -> Result<PolicyConflictClassification, CollectionError>
where
    F: FnMut(&GovernancePublicKey, &[u8], &[u8]) -> bool,
{
    collection_bounds.validate()?;
    conflict_bounds.validate()?;
    if expected_policy_seq == 0 {
        return Err(CollectionError::MalformedEncoding {
            detail: "policy conflict classification requires expected_policy_seq >= 1",
        });
    }
    if retained.is_empty() && incoming.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "policy conflict classification requires at least one candidate",
        });
    }

    let parent_entry = lookup_parent_policy_entry(verified_chain, expected_policy_seq)?;

    // Enforce mandated next_policy_format support strictly BEFORE inspecting
    // candidate bytes so un-upgraded hosts return UnsupportedFormat (PolicyGap)
    // and never misclassify a scheduled migration as NonCanonicalFormat or fork.
    parent_entry
        .record
        .next_policy_format()
        .validate_supported(policy)?;

    let mut merged: BTreeMap<Cid, MergedPolicyAcc> = BTreeMap::new();

    for item in retained {
        let endorsement = &item.candidate.endorsement;
        let verified = verify_successor_step(
            verified_chain.collection_id(),
            expected_policy_seq,
            parent_entry,
            PolicyChainStep {
                raw_policy_bytes: item.raw_policy_bytes,
                endorsement,
            },
            object_bounds,
            collection_bounds,
            policy,
            &mut verify_governance,
        )?;
        if verified.policy_cid != item.candidate.policy_cid
            || verified.record != item.candidate.record
            || verified.epoch_hash_algorithm != item.candidate.epoch_hash_algorithm
        {
            return Err(CollectionError::MalformedEncoding {
                detail: "retained VerifiedPolicyCandidate fields do not match verified raw PolicyRecord",
            });
        }
        verify_retained_signatures(
            &item.candidate.verified_signers,
            &item.candidate.verified_signatures,
            endorsement
                .governance_signatures()
                .iter()
                .map(|s| (&s.public_key, &s.signature)),
            parent_entry.record.governance_keys(),
            ThresholdRole::Governance,
            collection_bounds,
            || {
                policy_endorsement_signing_transcript(
                    verified_chain.collection_id(),
                    expected_policy_seq,
                    &verified.policy_cid,
                )
            },
            &mut verify_governance,
        )?;

        insert_merged_policy_acc(
            &mut merged,
            verified,
            endorsement,
            Some(&item.candidate.verified_signatures),
        )?;
    }

    for step in incoming {
        let verified = verify_successor_step(
            verified_chain.collection_id(),
            expected_policy_seq,
            parent_entry,
            *step,
            object_bounds,
            collection_bounds,
            policy,
            &mut verify_governance,
        )?;
        insert_merged_policy_acc(&mut merged, verified, step.endorsement, None)?;
    }

    let threshold = usize::from(parent_entry.record.governance_threshold());
    let accs: Vec<MergedPolicyAcc> = merged.into_values().collect();

    if accs.len() == 1 {
        let acc = accs.into_iter().next().expect("len == 1");
        let bounded_endorsement = build_bounded_endorsement(
            verified_chain.collection_id(),
            expected_policy_seq,
            &acc,
            threshold,
            collection_bounds,
            policy,
        )?;
        let verified_signers: BTreeSet<GovernancePublicKey> =
            acc.signatures.keys().cloned().collect();
        return Ok(PolicyConflictClassification::Equivalent {
            candidate: VerifiedPolicyCandidate {
                record: acc.record,
                policy_cid: acc.policy_cid,
                epoch_hash_algorithm: acc.epoch_hash_algorithm,
                endorsement: bounded_endorsement,
                verified_signers,
                verified_signatures: acc.signatures,
            },
        });
    }

    // Check pairwise governance signer overlap across canonical policy_cid order.
    let signer_sets: Vec<BTreeSet<GovernancePublicKey>> = accs
        .iter()
        .map(|acc| acc.signatures.keys().cloned().collect())
        .collect();
    let mut offending_keys = BTreeSet::new();
    let mut overlap_pairs: Vec<(usize, usize, BTreeSet<GovernancePublicKey>)> = Vec::new();
    for i in 0..signer_sets.len() {
        for j in (i + 1)..signer_sets.len() {
            let pair_overlap: BTreeSet<GovernancePublicKey> = signer_sets[i]
                .intersection(&signer_sets[j])
                .cloned()
                .collect();
            if !pair_overlap.is_empty() {
                offending_keys.extend(pair_overlap.iter().cloned());
                overlap_pairs.push((i, j, pair_overlap));
            }
        }
    }

    if !overlap_pairs.is_empty() {
        let mut chosen: Option<(usize, usize, PolicyEquivocationProof)> = None;
        let mut first_err: Option<CollectionError> = None;
        for (idx_a, idx_b, pair_overlap) in &overlap_pairs {
            match build_canonical_policy_equivocation_proof(
                &parent_entry.policy_cid,
                verified_chain.collection_id(),
                expected_policy_seq,
                &accs[*idx_a],
                &accs[*idx_b],
                pair_overlap,
                threshold,
                collection_bounds,
                conflict_bounds,
                policy,
            ) {
                Ok(proof) => {
                    chosen = Some((*idx_a, *idx_b, proof));
                    break;
                }
                Err(err) => {
                    first_err.get_or_insert(err);
                }
            }
        }
        let (idx_a, idx_b, proof) = match chosen {
            Some(c) => c,
            None => return Err(first_err.expect("overlap_pairs is non-empty")),
        };

        let mut all_candidates = Vec::with_capacity(accs.len());
        for (idx, (acc, signers)) in accs.into_iter().zip(signer_sets).enumerate() {
            let endorsement = if idx == idx_a {
                proof.endorsement_a().clone()
            } else if idx == idx_b {
                proof.endorsement_b().clone()
            } else {
                build_bounded_endorsement(
                    verified_chain.collection_id(),
                    expected_policy_seq,
                    &acc,
                    threshold,
                    collection_bounds,
                    policy,
                )?
            };
            all_candidates.push(VerifiedPolicyCandidate {
                record: acc.record,
                policy_cid: acc.policy_cid,
                epoch_hash_algorithm: acc.epoch_hash_algorithm,
                endorsement,
                verified_signers: signers,
                verified_signatures: acc.signatures,
            });
        }
        return Ok(PolicyConflictClassification::Equivocation {
            proof,
            offending_keys,
            candidates: all_candidates,
        });
    }

    if accs.len() > conflict_bounds.max_policy_candidates {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PolicyConflictCandidates,
            actual: accs.len(),
            limit: conflict_bounds.max_policy_candidates,
        });
    }

    let mut endorsements = Vec::with_capacity(accs.len());
    for acc in &accs {
        endorsements.push(build_bounded_endorsement(
            verified_chain.collection_id(),
            expected_policy_seq,
            acc,
            threshold,
            collection_bounds,
            policy,
        )?);
    }

    let conflict = match GovernanceForkConflict::new(
        ConflictVersion::DRAFT_V1,
        parent_entry.policy_cid.clone(),
        endorsements,
        collection_bounds,
        conflict_bounds,
        policy,
    ) {
        Ok(conflict) => conflict,
        Err(CollectionError::BoundsExceeded {
            kind:
                CollectionBoundKind::GovernanceForkConflictBytes | CollectionBoundKind::GovernanceKeys,
            ..
        }) => {
            let mut minimal_endorsements = Vec::with_capacity(accs.len());
            for acc in &accs {
                let subset = select_minimal_size_subset(&acc.signatures, threshold);
                minimal_endorsements.push(build_merged_endorsement(
                    acc.endorsement_version,
                    verified_chain.collection_id(),
                    expected_policy_seq,
                    &acc.policy_cid,
                    &subset,
                    collection_bounds,
                    policy,
                )?);
            }
            GovernanceForkConflict::new(
                ConflictVersion::DRAFT_V1,
                parent_entry.policy_cid.clone(),
                minimal_endorsements,
                collection_bounds,
                conflict_bounds,
                policy,
            )?
        }
        Err(err) => return Err(err),
    };

    let verified_candidates = accs
        .into_iter()
        .zip(signer_sets)
        .zip(conflict.endorsements().iter().cloned())
        .map(|((acc, signers), endorsement)| VerifiedPolicyCandidate {
            record: acc.record,
            policy_cid: acc.policy_cid,
            epoch_hash_algorithm: acc.epoch_hash_algorithm,
            endorsement,
            verified_signers: signers,
            verified_signatures: acc.signatures,
        })
        .collect();

    Ok(PolicyConflictClassification::GovernanceFork {
        conflict,
        candidates: verified_candidates,
    })
}

/// Directly verifies a gossiped [`EquivocationProof`] against its referenced
/// epoch in `verified_chain`, even if the host has already observed a higher
/// `seq` or `policy_seq` (ADR 0013 Validation Rule 3).
///
/// # Errors
///
/// Returns [`CollectionError`] on structural, epoch-lookup, format, signature,
/// quorum, or signer-overlap failures.
pub fn verify_equivocation_proof<F>(
    proof: &EquivocationProof,
    verified_chain: &VerifiedPolicyChain,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
    mut verify_publisher: F,
) -> Result<VerifiedEquivocationProof, CollectionError>
where
    F: FnMut(&PublisherPublicKey, &[u8], &[u8]) -> bool,
{
    proof.validate(collection_bounds, conflict_bounds, policy)?;
    let entry = lookup_head_policy_entry(verified_chain, proof.policy_seq())?;

    let (head_a_hash, verified_signers_a) = verify_signed_head_against_entry(
        proof.head_a(),
        verified_chain.collection_id(),
        entry,
        collection_bounds,
        policy,
        &mut verify_publisher,
    )?;
    let (head_b_hash, verified_signers_b) = verify_signed_head_against_entry(
        proof.head_b(),
        verified_chain.collection_id(),
        entry,
        collection_bounds,
        policy,
        &mut verify_publisher,
    )?;

    if head_a_hash == head_b_hash {
        return Err(CollectionError::MalformedEncoding {
            detail: "EquivocationProof candidates collided on identical head_hash",
        });
    }

    let offending_keys: BTreeSet<PublisherPublicKey> = verified_signers_a
        .intersection(&verified_signers_b)
        .cloned()
        .collect();
    if offending_keys.is_empty() {
        return Err(CollectionError::NoOverlappingSigners {
            role: ThresholdRole::Publisher,
        });
    }

    Ok(VerifiedEquivocationProof {
        collection_id: verified_chain.collection_id().clone(),
        position: proof.position(),
        policy_cid: entry.policy_cid.clone(),
        head_a_hash,
        head_b_hash,
        verified_signers_a,
        verified_signers_b,
        offending_keys,
    })
}

/// Directly verifies a [`ConcurrentHeadConflict`] against its referenced epoch
/// in `verified_chain`, confirming every candidate passes full signature,
/// format, and quorum verification while remaining pairwise disjoint
/// (ADR 0013).
///
/// # Errors
///
/// Returns [`CollectionError`] on structural, epoch-lookup, format, signature,
/// quorum, or signer-overlap failures.
pub fn verify_concurrent_head_conflict<F>(
    conflict: &ConcurrentHeadConflict,
    verified_chain: &VerifiedPolicyChain,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
    mut verify_publisher: F,
) -> Result<VerifiedConcurrentHeadConflict, CollectionError>
where
    F: FnMut(&PublisherPublicKey, &[u8], &[u8]) -> bool,
{
    conflict.validate(collection_bounds, conflict_bounds, policy)?;
    let entry = lookup_head_policy_entry(verified_chain, conflict.policy_seq())?;

    let mut seen_hashes = BTreeSet::new();
    let mut seen_signers = BTreeSet::new();
    let mut candidates = Vec::with_capacity(conflict.candidates().len());

    for (idx, head) in conflict.candidates().iter().enumerate() {
        let (head_hash, verified_signers) = verify_signed_head_against_entry(
            head,
            verified_chain.collection_id(),
            entry,
            collection_bounds,
            policy,
            &mut verify_publisher,
        )?;
        if !seen_hashes.insert(head_hash.clone()) {
            return Err(CollectionError::MalformedEncoding {
                detail: "ConcurrentHeadConflict candidates collided on identical head_hash",
            });
        }
        for pk in &verified_signers {
            if !seen_signers.insert(pk.clone()) {
                return Err(CollectionError::OverlappingSigners {
                    role: ThresholdRole::Publisher,
                    candidate_index: idx,
                });
            }
        }
        let verified_signatures = head
            .publisher_signatures()
            .iter()
            .map(|s| (s.public_key.clone(), s.signature.clone()))
            .collect();
        candidates.push(VerifiedHeadCandidate {
            head: head.clone(),
            head_hash,
            verified_signers,
            verified_signatures,
        });
    }

    Ok(VerifiedConcurrentHeadConflict {
        collection_id: verified_chain.collection_id().clone(),
        position: conflict.position(),
        policy_cid: entry.policy_cid.clone(),
        candidates,
    })
}

/// Directly verifies a gossiped [`PolicyEquivocationProof`] alongside the exact
/// raw bytes of both competing `PolicyRecord` objects (`raw_policy_a` matching
/// `proof.endorsement_a()` and `raw_policy_b` matching `proof.endorsement_b()`),
/// enforcing `P_{d-1}.next_policy_format` **before** accepting the proof even
/// when `verified_chain` has already progressed past `d` (ADR 0013 Validation
/// Rule 3).
///
/// # Errors
///
/// Returns [`CollectionError`] with exact [`crate::CollectionFaultAttribution`]
/// (`Peer` on raw CID mismatch/oversize, `PolicyGap` on unsupported scheduled
/// format, `Protocol` on non-canonical format, bad signature, or invalid proof).
#[allow(clippy::too_many_arguments)]
pub fn verify_policy_equivocation_proof<F>(
    proof: &PolicyEquivocationProof,
    raw_policy_a: &[u8],
    raw_policy_b: &[u8],
    verified_chain: &VerifiedPolicyChain,
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
    mut verify_governance: F,
) -> Result<VerifiedPolicyEquivocationProof, CollectionError>
where
    F: FnMut(&GovernancePublicKey, &[u8], &[u8]) -> bool,
{
    proof.validate(collection_bounds, conflict_bounds, policy)?;
    if proof.collection_id() != verified_chain.collection_id() {
        return Err(CollectionError::CollectionIdMismatch {
            expected: verified_chain.collection_id().clone(),
            actual: proof.collection_id().clone(),
        });
    }

    let expected_seq = proof.policy_seq();
    let parent_entry = lookup_parent_policy_entry(verified_chain, expected_seq)?;
    verify_prev_policy_cid_matches(proof.prev_policy_cid(), &parent_entry.policy_cid)?;

    // Check mandated next_policy_format support BEFORE inspecting competing objects.
    parent_entry
        .record
        .next_policy_format()
        .validate_supported(policy)?;

    let verified_a = verify_successor_step(
        verified_chain.collection_id(),
        expected_seq,
        parent_entry,
        PolicyChainStep {
            raw_policy_bytes: raw_policy_a,
            endorsement: proof.endorsement_a(),
        },
        object_bounds,
        collection_bounds,
        policy,
        &mut verify_governance,
    )?;
    let verified_b = verify_successor_step(
        verified_chain.collection_id(),
        expected_seq,
        parent_entry,
        PolicyChainStep {
            raw_policy_bytes: raw_policy_b,
            endorsement: proof.endorsement_b(),
        },
        object_bounds,
        collection_bounds,
        policy,
        &mut verify_governance,
    )?;

    let offending_keys: BTreeSet<GovernancePublicKey> = verified_a
        .verified_governance_signers
        .intersection(&verified_b.verified_governance_signers)
        .cloned()
        .collect();
    if offending_keys.is_empty() {
        return Err(CollectionError::NoOverlappingSigners {
            role: ThresholdRole::Governance,
        });
    }

    let verified_signatures_a = proof
        .endorsement_a()
        .governance_signatures()
        .iter()
        .map(|s| (s.public_key.clone(), s.signature.clone()))
        .collect();
    let verified_signatures_b = proof
        .endorsement_b()
        .governance_signatures()
        .iter()
        .map(|s| (s.public_key.clone(), s.signature.clone()))
        .collect();

    Ok(VerifiedPolicyEquivocationProof {
        collection_id: verified_chain.collection_id().clone(),
        policy_seq: expected_seq,
        prev_policy_cid: parent_entry.policy_cid.clone(),
        candidate_a: VerifiedPolicyCandidate {
            record: verified_a.record,
            policy_cid: verified_a.policy_cid,
            epoch_hash_algorithm: verified_a.epoch_hash_algorithm,
            endorsement: proof.endorsement_a().clone(),
            verified_signers: verified_a.verified_governance_signers,
            verified_signatures: verified_signatures_a,
        },
        candidate_b: VerifiedPolicyCandidate {
            record: verified_b.record,
            policy_cid: verified_b.policy_cid,
            epoch_hash_algorithm: verified_b.epoch_hash_algorithm,
            endorsement: proof.endorsement_b().clone(),
            verified_signers: verified_b.verified_governance_signers,
            verified_signatures: verified_signatures_b,
        },
        offending_keys,
    })
}

/// Directly verifies a gossiped [`GovernanceForkConflict`] alongside the exact
/// raw bytes of each competing `PolicyRecord` (positionally aligned 1-to-1 with
/// `conflict.endorsements()`), enforcing `P_{d-1}.next_policy_format`
/// **before** accepting the conflict (ADR 0013 Validation Rule 3).
///
/// # Errors
///
/// Returns [`CollectionError`] with exact [`crate::CollectionFaultAttribution`].
#[allow(clippy::too_many_arguments)]
pub fn verify_governance_fork_conflict<F>(
    conflict: &GovernanceForkConflict,
    raw_policy_records: &[&[u8]],
    verified_chain: &VerifiedPolicyChain,
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
    mut verify_governance: F,
) -> Result<VerifiedGovernanceForkConflict, CollectionError>
where
    F: FnMut(&GovernancePublicKey, &[u8], &[u8]) -> bool,
{
    conflict.validate(collection_bounds, conflict_bounds, policy)?;
    if raw_policy_records.len() != conflict.endorsements().len() {
        return Err(CollectionError::MalformedEncoding {
            detail: "raw_policy_records length must match GovernanceForkConflict endorsements length",
        });
    }
    if conflict.collection_id() != verified_chain.collection_id() {
        return Err(CollectionError::CollectionIdMismatch {
            expected: verified_chain.collection_id().clone(),
            actual: conflict.collection_id().clone(),
        });
    }

    let expected_seq = conflict.policy_seq();
    let parent_entry = lookup_parent_policy_entry(verified_chain, expected_seq)?;
    verify_prev_policy_cid_matches(conflict.prev_policy_cid(), &parent_entry.policy_cid)?;

    // Check mandated next_policy_format support BEFORE inspecting competing objects.
    parent_entry
        .record
        .next_policy_format()
        .validate_supported(policy)?;

    let mut seen_signers = BTreeSet::new();
    let mut candidates = Vec::with_capacity(conflict.endorsements().len());

    for (idx, (raw_bytes, endorsement)) in raw_policy_records
        .iter()
        .zip(conflict.endorsements().iter())
        .enumerate()
    {
        let verified = verify_successor_step(
            verified_chain.collection_id(),
            expected_seq,
            parent_entry,
            PolicyChainStep {
                raw_policy_bytes: raw_bytes,
                endorsement,
            },
            object_bounds,
            collection_bounds,
            policy,
            &mut verify_governance,
        )?;
        for pk in &verified.verified_governance_signers {
            if !seen_signers.insert(pk.clone()) {
                return Err(CollectionError::OverlappingSigners {
                    role: ThresholdRole::Governance,
                    candidate_index: idx,
                });
            }
        }
        let verified_signatures = endorsement
            .governance_signatures()
            .iter()
            .map(|s| (s.public_key.clone(), s.signature.clone()))
            .collect();
        candidates.push(VerifiedPolicyCandidate {
            record: verified.record,
            policy_cid: verified.policy_cid,
            epoch_hash_algorithm: verified.epoch_hash_algorithm,
            endorsement: endorsement.clone(),
            verified_signers: verified.verified_governance_signers,
            verified_signatures,
        });
    }

    Ok(VerifiedGovernanceForkConflict {
        collection_id: verified_chain.collection_id().clone(),
        policy_seq: expected_seq,
        prev_policy_cid: parent_entry.policy_cid.clone(),
        candidates,
    })
}
