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
use crate::collection::conflict::types::{
    ConcurrentHeadConflict, ConflictBounds, ConflictVersion, EquivocationProof,
    GovernanceForkConflict, PolicyEquivocationProof,
};
use crate::collection::error::{
    CollectionBoundKind, CollectionBounds, CollectionError, CollectionFormatField, ThresholdRole,
};
use crate::collection::head::{HeadHash, HeadPosition, SignedHead, SignedHeadParams};
use crate::collection::id::CollectionId;
use crate::collection::policy::{
    EndorsementVersion, GovernancePublicKey, GovernanceSignature, PolicyEndorsement, PolicyRecord,
    PublisherPublicKey, PublisherSignature, SignatureBytes,
};
use crate::collection::verify::{
    PolicyChainStep, VerifiedPolicyChain, VerifiedPolicyEntry, verify_signed_head_against_entry,
    verify_successor_step,
};
use crate::collection::wire::encode_signed_head_body;
use crate::error::ObjectBounds;
use crate::id::FormatPolicy;

/// One merged, verified [`SignedHead`] candidate retaining its full canonical
/// head body (`target_cid`, `prev_head_hash`, `history_index`, `issued_at`,
/// `valid_until`), epoch-pinned `head_hash`, and accumulated verified publisher
/// signer set `S_j`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedHeadCandidate {
    pub head: SignedHead,
    pub head_hash: HeadHash,
    pub verified_signers: BTreeSet<PublisherPublicKey>,
}

/// One merged, verified successor [`PolicyRecord`] candidate at
/// `policy_seq = d >= 1` retaining its canonical `policy_cid`, epoch hash
/// algorithm, accumulated merged [`PolicyEndorsement`], and verified governance
/// signer set `G_j`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedPolicyCandidate {
    pub record: PolicyRecord,
    pub policy_cid: Cid,
    pub epoch_hash_algorithm: HashAlgorithm,
    pub endorsement: PolicyEndorsement,
    pub verified_signers: BTreeSet<GovernancePublicKey>,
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
    mut verify_publisher: F,
) -> Result<HeadConflictClassification, CollectionError>
where
    F: FnMut(&PublisherPublicKey, &[u8], &[u8]) -> bool,
{
    collection_bounds.validate()?;
    conflict_bounds.validate()?;
    if candidates.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "head conflict classification requires at least one candidate",
        });
    }

    let mut expected_position: Option<HeadPosition> = None;
    let mut epoch_entry_ref: Option<&VerifiedPolicyEntry> = None;
    let mut merged: BTreeMap<Vec<u8>, MergedHeadAcc> = BTreeMap::new();

    for head in candidates {
        let entry = lookup_head_policy_entry(verified_chain, head.policy_seq())?;
        let (head_hash, _) = verify_signed_head_against_entry(
            head,
            verified_chain.collection_id(),
            entry,
            collection_bounds,
            policy,
            &mut verify_publisher,
        )?;
        match expected_position {
            None => {
                expected_position = Some(head.position());
                epoch_entry_ref = Some(entry);
            }
            Some(expected) if head.position() != expected => {
                return Err(CollectionError::ConflictPositionMismatch {
                    expected,
                    actual: head.position(),
                });
            }
            Some(_) => {}
        }

        let body = encode_signed_head_body(head);
        let acc = merged.entry(body).or_insert_with(|| MergedHeadAcc {
            template: head.clone(),
            head_hash,
            signatures: BTreeMap::new(),
        });
        for sig in head.publisher_signatures() {
            merge_signature(&mut acc.signatures, &sig.public_key, &sig.signature);
        }
    }

    let entry = epoch_entry_ref.expect("candidates is non-empty");
    let threshold = usize::from(entry.record.publisher_threshold());
    let accs: Vec<MergedHeadAcc> = merged.into_values().collect();

    if accs.len() == 1 {
        let acc = accs.into_iter().next().expect("len == 1");
        let full_head =
            build_merged_head(&acc.template, &acc.signatures, collection_bounds, policy)?;
        let verified_signers: BTreeSet<PublisherPublicKey> =
            acc.signatures.keys().cloned().collect();
        return Ok(HeadConflictClassification::Equivalent {
            candidate: VerifiedHeadCandidate {
                head: full_head,
                head_hash: acc.head_hash,
                verified_signers,
            },
        });
    }

    // Check pairwise signer overlap across canonical body-sorted candidates.
    let signer_sets: Vec<BTreeSet<PublisherPublicKey>> = accs
        .iter()
        .map(|acc| acc.signatures.keys().cloned().collect())
        .collect();
    let mut offending_keys = BTreeSet::new();
    let mut first_overlap_pair: Option<(usize, usize, BTreeSet<PublisherPublicKey>)> = None;
    for i in 0..signer_sets.len() {
        for j in (i + 1)..signer_sets.len() {
            let pair_overlap: BTreeSet<PublisherPublicKey> = signer_sets[i]
                .intersection(&signer_sets[j])
                .cloned()
                .collect();
            if !pair_overlap.is_empty() {
                offending_keys.extend(pair_overlap.iter().cloned());
                if first_overlap_pair.is_none() {
                    first_overlap_pair = Some((i, j, pair_overlap));
                }
            }
        }
    }

    if let Some((idx_a, idx_b, pair_overlap)) = first_overlap_pair {
        let proof = build_canonical_head_equivocation_proof(
            &accs[idx_a],
            &accs[idx_b],
            &pair_overlap,
            threshold,
            collection_bounds,
            conflict_bounds,
            policy,
        )?;
        let mut all_candidates = Vec::with_capacity(accs.len());
        for (idx, (acc, signers)) in accs.into_iter().zip(signer_sets).enumerate() {
            let head = build_merged_head_or_subset(
                &acc.template,
                &acc.signatures,
                if idx == idx_a || idx == idx_b {
                    &pair_overlap
                } else {
                    &offending_keys
                },
                threshold,
                collection_bounds,
                policy,
            )?;
            all_candidates.push(VerifiedHeadCandidate {
                head,
                head_hash: acc.head_hash,
                verified_signers: signers,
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

    let mut verified_candidates = Vec::with_capacity(accs.len());
    let mut heads = Vec::with_capacity(accs.len());
    for (acc, signers) in accs.into_iter().zip(signer_sets) {
        let full_head =
            build_merged_head(&acc.template, &acc.signatures, collection_bounds, policy)?;
        heads.push(full_head.clone());
        verified_candidates.push(VerifiedHeadCandidate {
            head: full_head,
            head_hash: acc.head_hash,
            verified_signers: signers,
        });
    }

    let conflict = ConcurrentHeadConflict::new(
        ConflictVersion::DRAFT_V1,
        heads,
        collection_bounds,
        conflict_bounds,
        policy,
    )?;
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
    if candidates.is_empty() {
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
    for step in candidates {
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
        let endorsement = step.endorsement;
        match merged.get_mut(&verified.policy_cid) {
            Some(acc) => {
                if acc.record != verified.record {
                    return Err(CollectionError::MalformedEncoding {
                        detail: "distinct PolicyRecord bodies collided on identical policy_cid",
                    });
                }
                for sig in endorsement.governance_signatures() {
                    merge_signature(&mut acc.signatures, &sig.public_key, &sig.signature);
                }
            }
            None => {
                let mut signatures = BTreeMap::new();
                for sig in endorsement.governance_signatures() {
                    merge_signature(&mut signatures, &sig.public_key, &sig.signature);
                }
                merged.insert(
                    verified.policy_cid.clone(),
                    MergedPolicyAcc {
                        record: verified.record,
                        policy_cid: verified.policy_cid,
                        epoch_hash_algorithm: verified.epoch_hash_algorithm,
                        endorsement_version: endorsement.endorsement_version(),
                        signatures,
                    },
                );
            }
        }
    }

    let threshold = usize::from(parent_entry.record.governance_threshold());
    let accs: Vec<MergedPolicyAcc> = merged.into_values().collect();

    if accs.len() == 1 {
        let acc = accs.into_iter().next().expect("len == 1");
        let merged_endorsement = build_merged_endorsement(
            acc.endorsement_version,
            verified_chain.collection_id(),
            expected_policy_seq,
            &acc.policy_cid,
            &acc.signatures,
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
                endorsement: merged_endorsement,
                verified_signers,
            },
        });
    }

    // Check pairwise governance signer overlap across canonical policy_cid order.
    let signer_sets: Vec<BTreeSet<GovernancePublicKey>> = accs
        .iter()
        .map(|acc| acc.signatures.keys().cloned().collect())
        .collect();
    let mut offending_keys = BTreeSet::new();
    let mut first_overlap_pair: Option<(usize, usize, BTreeSet<GovernancePublicKey>)> = None;
    for i in 0..signer_sets.len() {
        for j in (i + 1)..signer_sets.len() {
            let pair_overlap: BTreeSet<GovernancePublicKey> = signer_sets[i]
                .intersection(&signer_sets[j])
                .cloned()
                .collect();
            if !pair_overlap.is_empty() {
                offending_keys.extend(pair_overlap.iter().cloned());
                if first_overlap_pair.is_none() {
                    first_overlap_pair = Some((i, j, pair_overlap));
                }
            }
        }
    }

    if let Some((idx_a, idx_b, pair_overlap)) = first_overlap_pair {
        let proof = build_canonical_policy_equivocation_proof(
            &parent_entry.policy_cid,
            verified_chain.collection_id(),
            expected_policy_seq,
            &accs[idx_a],
            &accs[idx_b],
            &pair_overlap,
            threshold,
            collection_bounds,
            conflict_bounds,
            policy,
        )?;
        let mut all_candidates = Vec::with_capacity(accs.len());
        for (idx, (acc, signers)) in accs.into_iter().zip(signer_sets).enumerate() {
            let endorsement = build_merged_endorsement_or_subset(
                acc.endorsement_version,
                verified_chain.collection_id(),
                expected_policy_seq,
                &acc.policy_cid,
                &acc.signatures,
                if idx == idx_a || idx == idx_b {
                    &pair_overlap
                } else {
                    &offending_keys
                },
                threshold,
                collection_bounds,
                policy,
            )?;
            all_candidates.push(VerifiedPolicyCandidate {
                record: acc.record,
                policy_cid: acc.policy_cid,
                epoch_hash_algorithm: acc.epoch_hash_algorithm,
                endorsement,
                verified_signers: signers,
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

    let mut verified_candidates = Vec::with_capacity(accs.len());
    let mut endorsements = Vec::with_capacity(accs.len());
    for (acc, signers) in accs.into_iter().zip(signer_sets) {
        let merged_endorsement = build_merged_endorsement(
            acc.endorsement_version,
            verified_chain.collection_id(),
            expected_policy_seq,
            &acc.policy_cid,
            &acc.signatures,
            collection_bounds,
            policy,
        )?;
        endorsements.push(merged_endorsement.clone());
        verified_candidates.push(VerifiedPolicyCandidate {
            record: acc.record,
            policy_cid: acc.policy_cid,
            epoch_hash_algorithm: acc.epoch_hash_algorithm,
            endorsement: merged_endorsement,
            verified_signers: signers,
        });
    }

    let conflict = GovernanceForkConflict::new(
        ConflictVersion::DRAFT_V1,
        parent_entry.policy_cid.clone(),
        endorsements,
        collection_bounds,
        conflict_bounds,
        policy,
    )?;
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
        candidates.push(VerifiedHeadCandidate {
            head: head.clone(),
            head_hash,
            verified_signers,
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
        },
        candidate_b: VerifiedPolicyCandidate {
            record: verified_b.record,
            policy_cid: verified_b.policy_cid,
            epoch_hash_algorithm: verified_b.epoch_hash_algorithm,
            endorsement: proof.endorsement_b().clone(),
            verified_signers: verified_b.verified_governance_signers,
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
        candidates.push(VerifiedPolicyCandidate {
            record: verified.record,
            policy_cid: verified.policy_cid,
            epoch_hash_algorithm: verified.epoch_hash_algorithm,
            endorsement: endorsement.clone(),
            verified_signers: verified.verified_governance_signers,
        });
    }

    Ok(VerifiedGovernanceForkConflict {
        collection_id: verified_chain.collection_id().clone(),
        policy_seq: expected_seq,
        prev_policy_cid: parent_entry.policy_cid.clone(),
        candidates,
    })
}

// --- Internal accumulation and proof construction helpers ---

struct MergedHeadAcc {
    template: SignedHead,
    head_hash: HeadHash,
    signatures: BTreeMap<PublisherPublicKey, SignatureBytes>,
}

struct MergedPolicyAcc {
    record: PolicyRecord,
    policy_cid: Cid,
    epoch_hash_algorithm: HashAlgorithm,
    endorsement_version: EndorsementVersion,
    signatures: BTreeMap<GovernancePublicKey, SignatureBytes>,
}

/// Commutative, associative, idempotent merge of verified `(key, signature)`
/// evidence (retaining the lexicographically smallest signature when the same
/// key signs the same canonical body twice under a randomized signature scheme).
fn merge_signature<K: Ord + Clone>(
    map: &mut BTreeMap<K, SignatureBytes>,
    key: &K,
    sig: &SignatureBytes,
) {
    map.entry(key.clone())
        .and_modify(|existing| {
            if sig.as_bytes() < existing.as_bytes() {
                *existing = sig.clone();
            }
        })
        .or_insert_with(|| sig.clone());
}

fn lookup_head_policy_entry(
    verified_chain: &VerifiedPolicyChain,
    policy_seq: u64,
) -> Result<&VerifiedPolicyEntry, CollectionError> {
    verified_chain
        .entry_at(policy_seq)
        .ok_or(CollectionError::UnknownPolicyEpoch {
            head_policy_seq: policy_seq,
            active_policy_seq: verified_chain.active_policy_seq(),
        })
}

fn lookup_parent_policy_entry(
    verified_chain: &VerifiedPolicyChain,
    child_policy_seq: u64,
) -> Result<&VerifiedPolicyEntry, CollectionError> {
    let parent_seq = child_policy_seq
        .checked_sub(1)
        .ok_or(CollectionError::MalformedEncoding {
            detail: "successor policy_seq must be at least 1",
        })?;
    verified_chain
        .entry_at(parent_seq)
        .ok_or(CollectionError::UnknownPolicyEpoch {
            head_policy_seq: parent_seq,
            active_policy_seq: verified_chain.active_policy_seq(),
        })
}

fn verify_prev_policy_cid_matches(actual: &Cid, expected: &Cid) -> Result<(), CollectionError> {
    if actual.version() != expected.version() {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::CidVersion,
            expected: expected.version().as_u8(),
            actual: actual.version().as_u8(),
        });
    }
    if actual.hash_algorithm() != expected.hash_algorithm() {
        return Err(CollectionError::NonCanonicalFormat {
            field: CollectionFormatField::HashAlgorithm,
            expected: expected.hash_algorithm().as_u8(),
            actual: actual.hash_algorithm().as_u8(),
        });
    }
    if actual != expected {
        return Err(CollectionError::PrevPolicyCidMismatch {
            expected: expected.clone(),
            actual: actual.clone(),
        });
    }
    Ok(())
}

fn build_merged_head(
    template: &SignedHead,
    signatures: &BTreeMap<PublisherPublicKey, SignatureBytes>,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<SignedHead, CollectionError> {
    let publisher_signatures = signatures
        .iter()
        .map(|(pk, sig)| PublisherSignature {
            public_key: pk.clone(),
            signature: sig.clone(),
        })
        .collect();
    SignedHead::new(
        SignedHeadParams {
            head_version: template.head_version(),
            collection_id: template.collection_id().clone(),
            policy_seq: template.policy_seq(),
            policy_cid: template.policy_cid().clone(),
            seq: template.seq(),
            target_cid: template.target_cid().clone(),
            prev_head_hash: template.prev_head_hash().cloned(),
            history_index: template.history_index().cloned(),
            issued_at: template.issued_at(),
            valid_until: template.valid_until(),
            publisher_signatures,
        },
        collection_bounds,
        policy,
    )
}

fn build_merged_endorsement(
    endorsement_version: EndorsementVersion,
    collection_id: &CollectionId,
    policy_seq: u64,
    policy_cid: &Cid,
    signatures: &BTreeMap<GovernancePublicKey, SignatureBytes>,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<PolicyEndorsement, CollectionError> {
    let governance_signatures = signatures
        .iter()
        .map(|(pk, sig)| GovernanceSignature {
            public_key: pk.clone(),
            signature: sig.clone(),
        })
        .collect();
    PolicyEndorsement::new(
        endorsement_version,
        collection_id.clone(),
        policy_seq,
        policy_cid.clone(),
        governance_signatures,
        collection_bounds,
        policy,
    )
}

/// Selects a canonical minimal `>= threshold` signature subset guaranteed to
/// contain at least the lexicographically smallest overlapping key (and as many
/// overlapping keys as fit up to `threshold`), sorted ascending by public key.
fn select_canonical_overlap_subset<K: Ord + Clone>(
    signatures: &BTreeMap<K, SignatureBytes>,
    overlap: &BTreeSet<K>,
    threshold: usize,
) -> BTreeMap<K, SignatureBytes> {
    let mut selected = BTreeMap::new();
    for key in overlap {
        if selected.len() >= threshold {
            break;
        }
        if let Some(sig) = signatures.get(key) {
            selected.insert(key.clone(), sig.clone());
        }
    }
    if selected.len() < threshold {
        for (key, sig) in signatures {
            if selected.len() >= threshold {
                break;
            }
            selected.entry(key.clone()).or_insert_with(|| sig.clone());
        }
    }
    selected
}

fn build_merged_head_or_subset(
    template: &SignedHead,
    signatures: &BTreeMap<PublisherPublicKey, SignatureBytes>,
    overlap: &BTreeSet<PublisherPublicKey>,
    threshold: usize,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<SignedHead, CollectionError> {
    match build_merged_head(template, signatures, collection_bounds, policy) {
        Ok(head) => Ok(head),
        Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::SignedHeadBytes,
            ..
        }) => {
            let subset = select_canonical_overlap_subset(signatures, overlap, threshold);
            build_merged_head(template, &subset, collection_bounds, policy)
        }
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_merged_endorsement_or_subset(
    endorsement_version: EndorsementVersion,
    collection_id: &CollectionId,
    policy_seq: u64,
    policy_cid: &Cid,
    signatures: &BTreeMap<GovernancePublicKey, SignatureBytes>,
    overlap: &BTreeSet<GovernancePublicKey>,
    threshold: usize,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<PolicyEndorsement, CollectionError> {
    match build_merged_endorsement(
        endorsement_version,
        collection_id,
        policy_seq,
        policy_cid,
        signatures,
        collection_bounds,
        policy,
    ) {
        Ok(end) => Ok(end),
        Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EndorsementBytes,
            ..
        }) => {
            let subset = select_canonical_overlap_subset(signatures, overlap, threshold);
            build_merged_endorsement(
                endorsement_version,
                collection_id,
                policy_seq,
                policy_cid,
                &subset,
                collection_bounds,
                policy,
            )
        }
        Err(err) => Err(err),
    }
}

fn build_canonical_head_equivocation_proof(
    acc_a: &MergedHeadAcc,
    acc_b: &MergedHeadAcc,
    overlap: &BTreeSet<PublisherPublicKey>,
    threshold: usize,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<EquivocationProof, CollectionError> {
    let head_a = build_merged_head_or_subset(
        &acc_a.template,
        &acc_a.signatures,
        overlap,
        threshold,
        collection_bounds,
        policy,
    )?;
    let head_b = build_merged_head_or_subset(
        &acc_b.template,
        &acc_b.signatures,
        overlap,
        threshold,
        collection_bounds,
        policy,
    )?;
    match EquivocationProof::new(
        ConflictVersion::DRAFT_V1,
        head_a,
        head_b,
        collection_bounds,
        conflict_bounds,
        policy,
    ) {
        Ok(proof) => Ok(proof),
        Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EquivocationProofBytes,
            ..
        }) => {
            let sub_a = select_canonical_overlap_subset(&acc_a.signatures, overlap, threshold);
            let sub_b = select_canonical_overlap_subset(&acc_b.signatures, overlap, threshold);
            let head_a = build_merged_head(&acc_a.template, &sub_a, collection_bounds, policy)?;
            let head_b = build_merged_head(&acc_b.template, &sub_b, collection_bounds, policy)?;
            EquivocationProof::new(
                ConflictVersion::DRAFT_V1,
                head_a,
                head_b,
                collection_bounds,
                conflict_bounds,
                policy,
            )
        }
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_canonical_policy_equivocation_proof(
    prev_policy_cid: &Cid,
    collection_id: &CollectionId,
    policy_seq: u64,
    acc_a: &MergedPolicyAcc,
    acc_b: &MergedPolicyAcc,
    overlap: &BTreeSet<GovernancePublicKey>,
    threshold: usize,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<PolicyEquivocationProof, CollectionError> {
    let end_a = build_merged_endorsement_or_subset(
        acc_a.endorsement_version,
        collection_id,
        policy_seq,
        &acc_a.policy_cid,
        &acc_a.signatures,
        overlap,
        threshold,
        collection_bounds,
        policy,
    )?;
    let end_b = build_merged_endorsement_or_subset(
        acc_b.endorsement_version,
        collection_id,
        policy_seq,
        &acc_b.policy_cid,
        &acc_b.signatures,
        overlap,
        threshold,
        collection_bounds,
        policy,
    )?;
    match PolicyEquivocationProof::new(
        ConflictVersion::DRAFT_V1,
        prev_policy_cid.clone(),
        end_a,
        end_b,
        collection_bounds,
        conflict_bounds,
        policy,
    ) {
        Ok(proof) => Ok(proof),
        Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PolicyEquivocationProofBytes,
            ..
        }) => {
            let sub_a = select_canonical_overlap_subset(&acc_a.signatures, overlap, threshold);
            let sub_b = select_canonical_overlap_subset(&acc_b.signatures, overlap, threshold);
            let end_a = build_merged_endorsement(
                acc_a.endorsement_version,
                collection_id,
                policy_seq,
                &acc_a.policy_cid,
                &sub_a,
                collection_bounds,
                policy,
            )?;
            let end_b = build_merged_endorsement(
                acc_b.endorsement_version,
                collection_id,
                policy_seq,
                &acc_b.policy_cid,
                &sub_b,
                collection_bounds,
                policy,
            )?;
            PolicyEquivocationProof::new(
                ConflictVersion::DRAFT_V1,
                prev_policy_cid.clone(),
                end_a,
                end_b,
                collection_bounds,
                conflict_bounds,
                policy,
            )
        }
        Err(err) => Err(err),
    }
}
