//! Internal verified-signature evidence accumulation, re-verification, and
//! deterministic size-aware bounded subset selection helpers for ADR 0013
//! conflict classification.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use crate::cid::{Cid, HashAlgorithm};
use crate::collection::conflict::types::{
    ConflictBounds, ConflictVersion, EquivocationProof, PolicyEquivocationProof,
};
use crate::collection::error::{
    COLLECTION_RECORD_HEADER_LEN, CollectionBoundKind, CollectionBounds, CollectionError,
    CollectionFormatField, ThresholdRole,
};
use crate::collection::head::{HeadHash, HeadPosition, SignedHead, SignedHeadParams};
use crate::collection::id::CollectionId;
use crate::collection::policy::{
    EndorsementVersion, GovernancePublicKey, GovernanceSignature, PolicyEndorsement, PolicyRecord,
    PublisherPublicKey, PublisherSignature, SignatureBytes,
};
use crate::collection::verify::{VerifiedPolicyChain, VerifiedPolicyEntry};
use crate::collection::wire::COLLECTION_RECORD_DOMAIN_MAGIC;
use crate::id::FormatPolicy;
use crate::wire::uvarint_encoded_len;

/// Wire prefix length of standalone `SignedHead` and `PolicyEndorsement`
/// records (`COLLECTION_RECORD_DOMAIN_MAGIC (8) + record_kind (1)`).
pub(super) const STANDALONE_RECORD_PREFIX_LEN: usize = COLLECTION_RECORD_DOMAIN_MAGIC.len() + 1;

pub(super) struct MergedHeadAcc {
    pub(super) template: SignedHead,
    pub(super) body_len: usize,
    pub(super) head_hash: HeadHash,
    pub(super) signatures: BTreeMap<PublisherPublicKey, SignatureBytes>,
}

pub(super) struct MergedPolicyAcc {
    pub(super) record: PolicyRecord,
    pub(super) policy_cid: Cid,
    pub(super) epoch_hash_algorithm: HashAlgorithm,
    pub(super) endorsement_version: EndorsementVersion,
    pub(super) signatures: BTreeMap<GovernancePublicKey, SignatureBytes>,
}

pub(super) trait KeyBytesLen {
    fn key_bytes_len(&self) -> usize;
}

impl KeyBytesLen for PublisherPublicKey {
    fn key_bytes_len(&self) -> usize {
        self.len()
    }
}

impl KeyBytesLen for GovernancePublicKey {
    fn key_bytes_len(&self) -> usize {
        self.len()
    }
}

/// Commutative, associative, idempotent merge of verified `(key, signature)`
/// evidence (retaining the shortest verified signature, breaking equal-length
/// ties lexicographically, when the same key signs the same canonical body
/// multiple times).
pub(super) fn merge_signature<K: Ord + Clone>(
    map: &mut BTreeMap<K, SignatureBytes>,
    key: &K,
    sig: &SignatureBytes,
) {
    map.entry(key.clone())
        .and_modify(|existing| {
            if (sig.len(), sig.as_bytes()) < (existing.len(), existing.as_bytes()) {
                *existing = sig.clone();
            }
        })
        .or_insert_with(|| sig.clone());
}

pub(super) fn check_expected_head_position<'a>(
    expected_position: &mut Option<HeadPosition>,
    epoch_entry_ref: &mut Option<&'a VerifiedPolicyEntry>,
    actual: HeadPosition,
    entry: &'a VerifiedPolicyEntry,
) -> Result<(), CollectionError> {
    match *expected_position {
        None => {
            *expected_position = Some(actual);
            *epoch_entry_ref = Some(entry);
            Ok(())
        }
        Some(expected) if actual != expected => {
            Err(CollectionError::ConflictPositionMismatch { expected, actual })
        }
        Some(_) => Ok(()),
    }
}

pub(super) fn insert_merged_policy_acc(
    merged: &mut BTreeMap<Cid, MergedPolicyAcc>,
    verified: VerifiedPolicyEntry,
    endorsement: &PolicyEndorsement,
    extra_verified_signatures: Option<&BTreeMap<GovernancePublicKey, SignatureBytes>>,
) -> Result<(), CollectionError> {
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
            if let Some(extra) = extra_verified_signatures {
                for (pk, sig) in extra {
                    merge_signature(&mut acc.signatures, pk, sig);
                }
            }
        }
        None => {
            let mut signatures = BTreeMap::new();
            for sig in endorsement.governance_signatures() {
                merge_signature(&mut signatures, &sig.public_key, &sig.signature);
            }
            if let Some(extra) = extra_verified_signatures {
                for (pk, sig) in extra {
                    merge_signature(&mut signatures, pk, sig);
                }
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
    Ok(())
}

/// Re-verifies every accumulated `(key, signature)` pair carried in a retained
/// candidate (checking consistency with `declared_signers`, coverage of the
/// wire record's signers, key/signature bounds, policy authorization, and
/// cryptographic verification for any signature not already identically verified
/// on the embedded wire record).
#[allow(clippy::too_many_arguments)]
pub(super) fn verify_retained_signatures<'a, K, I, T, F>(
    declared_signers: &BTreeSet<K>,
    retained_signatures: &BTreeMap<K, SignatureBytes>,
    already_verified_wire_sigs: I,
    authorized_keys: &[K],
    role: ThresholdRole,
    collection_bounds: &CollectionBounds,
    make_transcript: T,
    verify_sig: &mut F,
) -> Result<(), CollectionError>
where
    K: Ord + KeyBytesLen + 'a,
    I: Iterator<Item = (&'a K, &'a SignatureBytes)>,
    T: FnOnce() -> Vec<u8>,
    F: FnMut(&K, &[u8], &[u8]) -> bool,
{
    if retained_signatures.len() != declared_signers.len()
        || !retained_signatures
            .keys()
            .all(|k| declared_signers.contains(k))
    {
        return Err(CollectionError::MalformedEncoding {
            detail: "retained candidate verified_signers does not match verified_signatures",
        });
    }
    let mut wire_sigs: BTreeMap<&'a K, &'a SignatureBytes> = BTreeMap::new();
    for (pk, sig) in already_verified_wire_sigs {
        if !retained_signatures.contains_key(pk) {
            return Err(CollectionError::MalformedEncoding {
                detail: "retained candidate wire record contains signer missing from verified_signatures",
            });
        }
        wire_sigs.insert(pk, sig);
    }

    let mut transcript: Option<Vec<u8>> = None;
    let mut make_transcript = Some(make_transcript);
    for (idx, (pk, sig)) in retained_signatures.iter().enumerate() {
        if pk.key_bytes_len() == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "retained public key must not be empty",
            });
        }
        if pk.key_bytes_len() > collection_bounds.max_public_key_bytes {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::PublicKeyBytes,
                actual: pk.key_bytes_len(),
                limit: collection_bounds.max_public_key_bytes,
            });
        }
        if sig.is_empty() {
            return Err(CollectionError::MalformedEncoding {
                detail: "retained signature must not be empty",
            });
        }
        if sig.len() > collection_bounds.max_signature_bytes {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::SignatureBytes,
                actual: sig.len(),
                limit: collection_bounds.max_signature_bytes,
            });
        }
        if authorized_keys.binary_search(pk).is_err() {
            return Err(CollectionError::UnauthorizedSigner { role, index: idx });
        }
        if wire_sigs.get(pk).is_some_and(|wire_sig| *wire_sig == sig) {
            continue;
        }
        let t = transcript
            .get_or_insert_with(|| (make_transcript.take().expect("transcript built once"))());
        if !verify_sig(pk, t, sig.as_bytes()) {
            return Err(CollectionError::InvalidSignature { role, index: idx });
        }
    }
    Ok(())
}

fn key_sig_encoded_len<K: KeyBytesLen>(key: &K, sig: &SignatureBytes) -> Option<usize> {
    uvarint_encoded_len(key.key_bytes_len() as u64)
        .checked_add(key.key_bytes_len())?
        .checked_add(uvarint_encoded_len(sig.len() as u64))?
        .checked_add(sig.len())
}

fn entry_encoded_len_for_sigs<K: KeyBytesLen>(
    base_entry_len: usize,
    signatures: &BTreeMap<K, SignatureBytes>,
) -> Option<usize> {
    let mut total = base_entry_len.checked_add(uvarint_encoded_len(signatures.len() as u64))?;
    for (key, sig) in signatures {
        total = total.checked_add(key_sig_encoded_len(key, sig)?)?;
    }
    Some(total)
}

fn endorsement_entry_base_len(
    collection_id: &CollectionId,
    policy_seq: u64,
    policy_cid: &Cid,
) -> Option<usize> {
    1usize
        .checked_add(collection_id.as_canonical_bytes().len())?
        .checked_add(uvarint_encoded_len(policy_seq))?
        .checked_add(policy_cid.as_canonical_bytes().len())
}

pub(super) fn lookup_head_policy_entry(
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

pub(super) fn lookup_parent_policy_entry(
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

pub(super) fn verify_prev_policy_cid_matches(
    actual: &Cid,
    expected: &Cid,
) -> Result<(), CollectionError> {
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

pub(super) fn build_merged_head(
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

pub(super) fn build_merged_endorsement(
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

/// Selects the canonical minimal `threshold`-signature subset minimizing total
/// encoded `key_sig_bytes` length, breaking ties deterministically by ascending
/// public key order.
pub(super) fn select_minimal_size_subset<K: Ord + Clone + KeyBytesLen>(
    signatures: &BTreeMap<K, SignatureBytes>,
    threshold: usize,
) -> BTreeMap<K, SignatureBytes> {
    let mut ranked: Vec<(usize, &K, &SignatureBytes)> = signatures
        .iter()
        .map(|(k, s)| (key_sig_encoded_len(k, s).unwrap_or(usize::MAX), k, s))
        .collect();
    ranked.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));
    ranked
        .into_iter()
        .take(threshold)
        .map(|(_, k, s)| (k.clone(), s.clone()))
        .collect()
}

/// Selects the canonical minimal `threshold`-signature subset guaranteed to
/// contain `required_key`, choosing the remaining `threshold - 1` fillers by
/// ascending `(key_sig_encoded_len, public_key)`.
fn select_minimal_overlap_subset<K: Ord + Clone + KeyBytesLen>(
    signatures: &BTreeMap<K, SignatureBytes>,
    required_key: &K,
    threshold: usize,
) -> BTreeMap<K, SignatureBytes> {
    let mut selected = BTreeMap::new();
    if let Some(sig) = signatures.get(required_key) {
        selected.insert(required_key.clone(), sig.clone());
    }
    let needed = threshold.saturating_sub(selected.len());
    if needed > 0 {
        let mut fillers: Vec<(usize, &K, &SignatureBytes)> = signatures
            .iter()
            .filter(|(k, _)| *k != required_key)
            .map(|(k, s)| (key_sig_encoded_len(k, s).unwrap_or(usize::MAX), k, s))
            .collect();
        fillers.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));
        for (_, k, s) in fillers.into_iter().take(needed) {
            selected.insert(k.clone(), s.clone());
        }
    }
    selected
}

pub(super) fn build_bounded_head(
    acc: &MergedHeadAcc,
    threshold: usize,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<SignedHead, CollectionError> {
    let fits_full = acc.signatures.len() <= collection_bounds.max_publisher_keys
        && entry_encoded_len_for_sigs(acc.body_len, &acc.signatures)
            .and_then(|e| STANDALONE_RECORD_PREFIX_LEN.checked_add(e))
            .is_some_and(|total| total <= collection_bounds.max_signed_head_bytes);
    if fits_full {
        build_merged_head(&acc.template, &acc.signatures, collection_bounds, policy)
    } else {
        let subset = select_minimal_size_subset(&acc.signatures, threshold);
        build_merged_head(&acc.template, &subset, collection_bounds, policy)
    }
}

pub(super) fn build_bounded_endorsement(
    collection_id: &CollectionId,
    policy_seq: u64,
    acc: &MergedPolicyAcc,
    threshold: usize,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<PolicyEndorsement, CollectionError> {
    let fits_full = acc.signatures.len() <= collection_bounds.max_governance_keys
        && endorsement_entry_base_len(collection_id, policy_seq, &acc.policy_cid)
            .and_then(|base| entry_encoded_len_for_sigs(base, &acc.signatures))
            .and_then(|e| STANDALONE_RECORD_PREFIX_LEN.checked_add(e))
            .is_some_and(|total| total <= collection_bounds.max_endorsement_bytes);
    if fits_full {
        build_merged_endorsement(
            acc.endorsement_version,
            collection_id,
            policy_seq,
            &acc.policy_cid,
            &acc.signatures,
            collection_bounds,
            policy,
        )
    } else {
        let subset = select_minimal_size_subset(&acc.signatures, threshold);
        build_merged_endorsement(
            acc.endorsement_version,
            collection_id,
            policy_seq,
            &acc.policy_cid,
            &subset,
            collection_bounds,
            policy,
        )
    }
}

type SignatureMap<K> = BTreeMap<K, SignatureBytes>;

struct SelectedProofSubsets<'a, K> {
    proof_len: usize,
    shared_key: &'a K,
    sub_a: SignatureMap<K>,
    sub_b: SignatureMap<K>,
}

/// Canonical size-aware equivocation subset selector shared by publisher and
/// governance proofs:
///
/// 1. Uses full signature unions on both sides whenever both fit individual
///    record bounds (`max_record_bytes`, `max_keys`) and `max_proof_bytes`.
/// 2. Otherwise evaluates every shared key `k ∈ overlap` with the minimum-size
///    `threshold` subset containing `k` on each side (fillers ordered by
///    ascending `(key_sig_encoded_len, public_key)`), filters to pairs fitting
///    both individual and combined bounds, and picks the pair minimizing
///    `(combined_proof_len, k)`.
#[allow(clippy::too_many_arguments)]
fn select_fitting_equivocation_subsets<K: Ord + Clone + KeyBytesLen>(
    base_len_a: usize,
    sigs_a: &SignatureMap<K>,
    base_len_b: usize,
    sigs_b: &SignatureMap<K>,
    overlap: &BTreeSet<K>,
    threshold: usize,
    max_keys: usize,
    max_record_bytes: usize,
    record_bound_kind: CollectionBoundKind,
    proof_fixed_header_len: usize,
    max_proof_bytes: usize,
    proof_bound_kind: CollectionBoundKind,
) -> Result<(SignatureMap<K>, SignatureMap<K>), CollectionError> {
    if sigs_a.len() <= max_keys
        && sigs_b.len() <= max_keys
        && let (Some(entry_a), Some(entry_b)) = (
            entry_encoded_len_for_sigs(base_len_a, sigs_a),
            entry_encoded_len_for_sigs(base_len_b, sigs_b),
        )
        && let (Some(rec_a), Some(rec_b), Some(proof_len)) = (
            STANDALONE_RECORD_PREFIX_LEN.checked_add(entry_a),
            STANDALONE_RECORD_PREFIX_LEN.checked_add(entry_b),
            proof_fixed_header_len
                .checked_add(entry_a)
                .and_then(|v| v.checked_add(entry_b)),
        )
        && rec_a <= max_record_bytes
        && rec_b <= max_record_bytes
        && proof_len <= max_proof_bytes
    {
        return Ok((sigs_a.clone(), sigs_b.clone()));
    }

    let mut best: Option<SelectedProofSubsets<'_, K>> = None;
    let mut best_proof_overflow: Option<usize> = None;
    let mut first_record_err: Option<CollectionError> = None;

    for shared_key in overlap {
        let sub_a = select_minimal_overlap_subset(sigs_a, shared_key, threshold);
        let sub_b = select_minimal_overlap_subset(sigs_b, shared_key, threshold);

        let (Some(entry_a), Some(entry_b)) = (
            entry_encoded_len_for_sigs(base_len_a, &sub_a),
            entry_encoded_len_for_sigs(base_len_b, &sub_b),
        ) else {
            best_proof_overflow = Some(best_proof_overflow.unwrap_or(usize::MAX));
            continue;
        };

        let rec_a = STANDALONE_RECORD_PREFIX_LEN.saturating_add(entry_a);
        if rec_a > max_record_bytes {
            first_record_err.get_or_insert(CollectionError::BoundsExceeded {
                kind: record_bound_kind,
                actual: rec_a,
                limit: max_record_bytes,
            });
            continue;
        }

        let rec_b = STANDALONE_RECORD_PREFIX_LEN.saturating_add(entry_b);
        if rec_b > max_record_bytes {
            first_record_err.get_or_insert(CollectionError::BoundsExceeded {
                kind: record_bound_kind,
                actual: rec_b,
                limit: max_record_bytes,
            });
            continue;
        }

        let proof_len = proof_fixed_header_len
            .saturating_add(entry_a)
            .saturating_add(entry_b);
        if proof_len > max_proof_bytes {
            best_proof_overflow = Some(match best_proof_overflow {
                None => proof_len,
                Some(cur) => cur.min(proof_len),
            });
            continue;
        }

        let is_better = match &best {
            None => true,
            Some(cur) => (proof_len, shared_key) < (cur.proof_len, cur.shared_key),
        };
        if is_better {
            best = Some(SelectedProofSubsets {
                proof_len,
                shared_key,
                sub_a,
                sub_b,
            });
        }
    }

    if let Some(chosen) = best {
        Ok((chosen.sub_a, chosen.sub_b))
    } else if let Some(actual) = best_proof_overflow {
        Err(CollectionError::BoundsExceeded {
            kind: proof_bound_kind,
            actual,
            limit: max_proof_bytes,
        })
    } else {
        Err(first_record_err.unwrap_or(CollectionError::BoundsExceeded {
            kind: proof_bound_kind,
            actual: usize::MAX,
            limit: max_proof_bytes,
        }))
    }
}

pub(super) fn build_canonical_head_equivocation_proof(
    acc_a: &MergedHeadAcc,
    acc_b: &MergedHeadAcc,
    overlap: &BTreeSet<PublisherPublicKey>,
    threshold: usize,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<EquivocationProof, CollectionError> {
    let (sub_a, sub_b) = select_fitting_equivocation_subsets(
        acc_a.body_len,
        &acc_a.signatures,
        acc_b.body_len,
        &acc_b.signatures,
        overlap,
        threshold,
        collection_bounds.max_publisher_keys,
        collection_bounds.max_signed_head_bytes,
        CollectionBoundKind::SignedHeadBytes,
        COLLECTION_RECORD_HEADER_LEN,
        conflict_bounds.max_equivocation_proof_bytes,
        CollectionBoundKind::EquivocationProofBytes,
    )?;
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

#[allow(clippy::too_many_arguments)]
pub(super) fn build_canonical_policy_equivocation_proof(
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
    let base_len_a = endorsement_entry_base_len(collection_id, policy_seq, &acc_a.policy_cid)
        .ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EndorsementBytes,
            actual: usize::MAX,
            limit: collection_bounds.max_endorsement_bytes,
        })?;
    let base_len_b = endorsement_entry_base_len(collection_id, policy_seq, &acc_b.policy_cid)
        .ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EndorsementBytes,
            actual: usize::MAX,
            limit: collection_bounds.max_endorsement_bytes,
        })?;
    let proof_fixed_header_len = COLLECTION_RECORD_HEADER_LEN
        .checked_add(prev_policy_cid.as_canonical_bytes().len())
        .ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PolicyEquivocationProofBytes,
            actual: usize::MAX,
            limit: conflict_bounds.max_policy_equivocation_proof_bytes,
        })?;
    let (sub_a, sub_b) = select_fitting_equivocation_subsets(
        base_len_a,
        &acc_a.signatures,
        base_len_b,
        &acc_b.signatures,
        overlap,
        threshold,
        collection_bounds.max_governance_keys,
        collection_bounds.max_endorsement_bytes,
        CollectionBoundKind::EndorsementBytes,
        proof_fixed_header_len,
        conflict_bounds.max_policy_equivocation_proof_bytes,
        CollectionBoundKind::PolicyEquivocationProofBytes,
    )?;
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
