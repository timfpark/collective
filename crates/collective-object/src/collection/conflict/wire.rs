//! Canonical bounded binary wire codecs for ADR 0013 conflict and equivocation
//! proof records (`spec/formats/draft-collection-conflict-v0.md`).
//!
//! All four records share `COLLECTION_RECORD_DOMAIN_MAGIC` (`0x00 || "COLCOLL"`)
//! with distinct unstable draft `record_kind` tags (`0x83..=0x86`) and are
//! rejected under [`FormatPolicy::DurableOnly`].

use alloc::vec::Vec;

use crate::cid::Cid;
use crate::collection::conflict::types::{
    ConcurrentHeadConflict, ConflictBounds, ConflictVersion, EquivocationProof,
    GovernanceForkConflict, MIN_CONFLICT_CANDIDATES, PolicyEquivocationProof,
    check_conflict_version_supported, check_same_endorsement_context, check_same_head_context,
    check_strict_candidate_order,
};
use crate::collection::error::{
    COLLECTION_RECORD_HEADER_LEN, CollectionBoundKind, CollectionBounds, CollectionError,
    CollectionRecordKind,
};
use crate::collection::wire::{
    COLLECTION_RECORD_DOMAIN_MAGIC, decode_policy_endorsement_entry_prefix, decode_record_header,
    decode_signed_head_entry_prefix, decode_uvarint_coll, encode_policy_endorsement_entry_into,
    encode_signed_head_entry_into, map_cid_decode_err, policy_endorsement_entry_encoded_len,
    signed_head_entry_encoded_len,
};
use crate::id::FormatPolicy;
use crate::wire::{encode_uvarint, uvarint_encoded_len};

/// Conservative lower bound on one embedded `signed_head_entry` or
/// `policy_endorsement_entry` wire length, used to cap pre-allocation against
/// truncated untrusted buffers.
const MIN_EMBEDDED_ENTRY_WIRE_LEN: usize = 16;

/// Computes the exact canonical wire length of an [`EquivocationProof`], or
/// `None` on `usize` overflow.
#[must_use]
pub(crate) fn equivocation_proof_encoded_len(proof: &EquivocationProof) -> Option<usize> {
    COLLECTION_RECORD_HEADER_LEN
        .checked_add(signed_head_entry_encoded_len(proof.head_a())?)?
        .checked_add(signed_head_entry_encoded_len(proof.head_b())?)
}

/// Computes the exact canonical wire length of a [`ConcurrentHeadConflict`], or
/// `None` on `usize` overflow.
#[must_use]
pub(crate) fn concurrent_head_conflict_encoded_len(
    conflict: &ConcurrentHeadConflict,
) -> Option<usize> {
    let mut total = COLLECTION_RECORD_HEADER_LEN
        .checked_add(uvarint_encoded_len(conflict.candidates().len() as u64))?;
    for head in conflict.candidates() {
        total = total.checked_add(signed_head_entry_encoded_len(head)?)?;
    }
    Some(total)
}

/// Computes the exact canonical wire length of a [`PolicyEquivocationProof`],
/// or `None` on `usize` overflow.
#[must_use]
pub(crate) fn policy_equivocation_proof_encoded_len(
    proof: &PolicyEquivocationProof,
) -> Option<usize> {
    COLLECTION_RECORD_HEADER_LEN
        .checked_add(proof.prev_policy_cid().as_canonical_bytes().len())?
        .checked_add(policy_endorsement_entry_encoded_len(proof.endorsement_a())?)?
        .checked_add(policy_endorsement_entry_encoded_len(proof.endorsement_b())?)
}

/// Computes the exact canonical wire length of a [`GovernanceForkConflict`],
/// or `None` on `usize` overflow.
#[must_use]
pub(crate) fn governance_fork_conflict_encoded_len(
    conflict: &GovernanceForkConflict,
) -> Option<usize> {
    let mut total = COLLECTION_RECORD_HEADER_LEN
        .checked_add(conflict.prev_policy_cid().as_canonical_bytes().len())?
        .checked_add(uvarint_encoded_len(conflict.endorsements().len() as u64))?;
    for endorsement in conflict.endorsements() {
        total = total.checked_add(policy_endorsement_entry_encoded_len(endorsement)?)?;
    }
    Some(total)
}

/// Encodes a validated [`EquivocationProof`] into its canonical domain-separated
/// wire bytes (`0x00 || "COLCOLL" || 0x83 || conflict_version || head_a || head_b`).
///
/// # Errors
///
/// Returns [`CollectionError`] if validation fails or encoded size exceeds
/// `conflict_bounds.max_equivocation_proof_bytes`.
pub fn encode_equivocation_proof(
    proof: &EquivocationProof,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<Vec<u8>, CollectionError> {
    proof.validate(collection_bounds, conflict_bounds, policy)?;
    let expected_len =
        equivocation_proof_encoded_len(proof).ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EquivocationProofBytes,
            actual: usize::MAX,
            limit: conflict_bounds.max_equivocation_proof_bytes,
        })?;
    let mut out = Vec::with_capacity(expected_len);
    out.extend_from_slice(COLLECTION_RECORD_DOMAIN_MAGIC);
    out.push(CollectionRecordKind::DRAFT_EQUIVOCATION_PROOF);
    out.push(proof.conflict_version().as_u8());
    encode_signed_head_entry_into(proof.head_a(), &mut out);
    encode_signed_head_entry_into(proof.head_b(), &mut out);
    debug_assert_eq!(out.len(), expected_len);
    if out.len() > conflict_bounds.max_equivocation_proof_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EquivocationProofBytes,
            actual: out.len(),
            limit: conflict_bounds.max_equivocation_proof_bytes,
        });
    }
    Ok(out)
}

/// Decodes a canonical domain-separated [`EquivocationProof`] from `bytes`.
///
/// # Errors
///
/// Returns [`CollectionError`] on size overflow, bad domain magic, wrong record
/// kind, unsupported/draft version, malformed embedded heads, mismatched head
/// context, identical/unsorted bodies, disjoint signer sets, or trailing bytes.
pub fn decode_equivocation_proof(
    bytes: &[u8],
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<EquivocationProof, CollectionError> {
    collection_bounds.validate()?;
    conflict_bounds.validate()?;
    if bytes.len() > conflict_bounds.max_equivocation_proof_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EquivocationProofBytes,
            actual: bytes.len(),
            limit: conflict_bounds.max_equivocation_proof_bytes,
        });
    }
    let (version_byte, rest) =
        decode_record_header(bytes, CollectionRecordKind::EquivocationProof)?;
    let conflict_version = ConflictVersion::from_u8(version_byte);
    check_conflict_version_supported(conflict_version, policy)?;

    let (head_a, body_a, rest) = decode_signed_head_entry_prefix(rest, collection_bounds, policy)?;
    let (head_b, body_b, rest) = decode_signed_head_entry_prefix(rest, collection_bounds, policy)?;
    if !rest.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "trailing bytes after EquivocationProof encoding",
        });
    }
    check_same_head_context(&head_a, &head_b)?;
    check_strict_candidate_order(body_a, body_b, 1)?;

    EquivocationProof::new(
        conflict_version,
        head_a,
        head_b,
        collection_bounds,
        conflict_bounds,
        policy,
    )
}

/// Encodes a validated [`ConcurrentHeadConflict`] into its canonical
/// domain-separated wire bytes (`0x00 || "COLCOLL" || 0x84 || conflict_version
/// || candidate_count || candidates...`).
///
/// # Errors
///
/// Returns [`CollectionError`] if validation fails or encoded size exceeds
/// `conflict_bounds.max_concurrent_head_conflict_bytes`.
pub fn encode_concurrent_head_conflict(
    conflict: &ConcurrentHeadConflict,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<Vec<u8>, CollectionError> {
    conflict.validate(collection_bounds, conflict_bounds, policy)?;
    let expected_len =
        concurrent_head_conflict_encoded_len(conflict).ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::ConcurrentHeadConflictBytes,
            actual: usize::MAX,
            limit: conflict_bounds.max_concurrent_head_conflict_bytes,
        })?;
    let mut out = Vec::with_capacity(expected_len);
    out.extend_from_slice(COLLECTION_RECORD_DOMAIN_MAGIC);
    out.push(CollectionRecordKind::DRAFT_CONCURRENT_HEAD_CONFLICT);
    out.push(conflict.conflict_version().as_u8());
    encode_uvarint(conflict.candidates().len() as u64, &mut out);
    for head in conflict.candidates() {
        encode_signed_head_entry_into(head, &mut out);
    }
    debug_assert_eq!(out.len(), expected_len);
    if out.len() > conflict_bounds.max_concurrent_head_conflict_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::ConcurrentHeadConflictBytes,
            actual: out.len(),
            limit: conflict_bounds.max_concurrent_head_conflict_bytes,
        });
    }
    Ok(out)
}

/// Decodes a canonical domain-separated [`ConcurrentHeadConflict`] from `bytes`.
///
/// # Errors
///
/// Returns [`CollectionError`] on size overflow, bad domain magic, wrong record
/// kind, unsupported/draft version, candidate count `< 2` or over bound,
/// malformed embedded heads, mismatched head context, unsorted/duplicate bodies,
/// overlapping signers, or trailing bytes.
pub fn decode_concurrent_head_conflict(
    bytes: &[u8],
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<ConcurrentHeadConflict, CollectionError> {
    collection_bounds.validate()?;
    conflict_bounds.validate()?;
    if bytes.len() > conflict_bounds.max_concurrent_head_conflict_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::ConcurrentHeadConflictBytes,
            actual: bytes.len(),
            limit: conflict_bounds.max_concurrent_head_conflict_bytes,
        });
    }
    let (version_byte, rest) =
        decode_record_header(bytes, CollectionRecordKind::ConcurrentHeadConflict)?;
    let conflict_version = ConflictVersion::from_u8(version_byte);
    check_conflict_version_supported(conflict_version, policy)?;

    let (count_u64, mut rest) = decode_uvarint_coll(rest)?;
    if count_u64 > conflict_bounds.max_head_candidates as u64 {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::HeadConflictCandidates,
            actual: usize::try_from(count_u64).unwrap_or(usize::MAX),
            limit: conflict_bounds.max_head_candidates,
        });
    }
    let count = count_u64 as usize;
    if count < MIN_CONFLICT_CANDIDATES {
        return Err(CollectionError::InsufficientConflictCandidates {
            actual: count,
            minimum: MIN_CONFLICT_CANDIDATES,
        });
    }

    let safe_cap = count.min(rest.len() / MIN_EMBEDDED_ENTRY_WIRE_LEN);
    let mut candidates = Vec::with_capacity(safe_cap);
    let mut prev_body: Option<&[u8]> = None;

    for idx in 0..count {
        let (head, body, after) = decode_signed_head_entry_prefix(rest, collection_bounds, policy)?;
        if idx > 0 {
            check_same_head_context(&candidates[0], &head)?;
            if let Some(prev) = prev_body {
                check_strict_candidate_order(prev, body, idx)?;
            }
        }
        prev_body = Some(body);
        candidates.push(head);
        rest = after;
    }

    if !rest.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "trailing bytes after ConcurrentHeadConflict encoding",
        });
    }

    ConcurrentHeadConflict::new(
        conflict_version,
        candidates,
        collection_bounds,
        conflict_bounds,
        policy,
    )
}

/// Encodes a validated [`PolicyEquivocationProof`] into its canonical
/// domain-separated wire bytes (`0x00 || "COLCOLL" || 0x85 || conflict_version
/// || prev_policy_cid || endorsement_a || endorsement_b`).
///
/// # Errors
///
/// Returns [`CollectionError`] if validation fails or encoded size exceeds
/// `conflict_bounds.max_policy_equivocation_proof_bytes`.
pub fn encode_policy_equivocation_proof(
    proof: &PolicyEquivocationProof,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<Vec<u8>, CollectionError> {
    proof.validate(collection_bounds, conflict_bounds, policy)?;
    let expected_len =
        policy_equivocation_proof_encoded_len(proof).ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PolicyEquivocationProofBytes,
            actual: usize::MAX,
            limit: conflict_bounds.max_policy_equivocation_proof_bytes,
        })?;
    let mut out = Vec::with_capacity(expected_len);
    out.extend_from_slice(COLLECTION_RECORD_DOMAIN_MAGIC);
    out.push(CollectionRecordKind::DRAFT_POLICY_EQUIVOCATION_PROOF);
    out.push(proof.conflict_version().as_u8());
    out.extend_from_slice(proof.prev_policy_cid().as_canonical_bytes());
    encode_policy_endorsement_entry_into(proof.endorsement_a(), &mut out);
    encode_policy_endorsement_entry_into(proof.endorsement_b(), &mut out);
    debug_assert_eq!(out.len(), expected_len);
    if out.len() > conflict_bounds.max_policy_equivocation_proof_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PolicyEquivocationProofBytes,
            actual: out.len(),
            limit: conflict_bounds.max_policy_equivocation_proof_bytes,
        });
    }
    Ok(out)
}

/// Decodes a canonical domain-separated [`PolicyEquivocationProof`] from `bytes`.
///
/// # Errors
///
/// Returns [`CollectionError`] on size overflow, bad domain magic, wrong record
/// kind, unsupported/draft version, malformed `prev_policy_cid` or endorsements,
/// mismatched context, unsorted/duplicate `policy_cid`s, disjoint governance
/// signers, or trailing bytes.
pub fn decode_policy_equivocation_proof(
    bytes: &[u8],
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<PolicyEquivocationProof, CollectionError> {
    collection_bounds.validate()?;
    conflict_bounds.validate()?;
    if bytes.len() > conflict_bounds.max_policy_equivocation_proof_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PolicyEquivocationProofBytes,
            actual: bytes.len(),
            limit: conflict_bounds.max_policy_equivocation_proof_bytes,
        });
    }
    let (version_byte, rest) =
        decode_record_header(bytes, CollectionRecordKind::PolicyEquivocationProof)?;
    let conflict_version = ConflictVersion::from_u8(version_byte);
    check_conflict_version_supported(conflict_version, policy)?;

    let (prev_policy_cid, rest) = Cid::decode_prefix(rest).map_err(map_cid_decode_err)?;
    let (endorsement_a, rest) =
        decode_policy_endorsement_entry_prefix(rest, collection_bounds, policy)?;
    let (endorsement_b, rest) =
        decode_policy_endorsement_entry_prefix(rest, collection_bounds, policy)?;
    if !rest.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "trailing bytes after PolicyEquivocationProof encoding",
        });
    }
    check_same_endorsement_context(&endorsement_a, &endorsement_b)?;
    check_strict_candidate_order(
        endorsement_a.policy_cid().as_canonical_bytes(),
        endorsement_b.policy_cid().as_canonical_bytes(),
        1,
    )?;

    PolicyEquivocationProof::new(
        conflict_version,
        prev_policy_cid,
        endorsement_a,
        endorsement_b,
        collection_bounds,
        conflict_bounds,
        policy,
    )
}

/// Encodes a validated [`GovernanceForkConflict`] into its canonical
/// domain-separated wire bytes (`0x00 || "COLCOLL" || 0x86 || conflict_version
/// || prev_policy_cid || candidate_count || endorsements...`).
///
/// # Errors
///
/// Returns [`CollectionError`] if validation fails or encoded size exceeds
/// `conflict_bounds.max_governance_fork_conflict_bytes`.
pub fn encode_governance_fork_conflict(
    conflict: &GovernanceForkConflict,
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<Vec<u8>, CollectionError> {
    conflict.validate(collection_bounds, conflict_bounds, policy)?;
    let expected_len =
        governance_fork_conflict_encoded_len(conflict).ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::GovernanceForkConflictBytes,
            actual: usize::MAX,
            limit: conflict_bounds.max_governance_fork_conflict_bytes,
        })?;
    let mut out = Vec::with_capacity(expected_len);
    out.extend_from_slice(COLLECTION_RECORD_DOMAIN_MAGIC);
    out.push(CollectionRecordKind::DRAFT_GOVERNANCE_FORK_CONFLICT);
    out.push(conflict.conflict_version().as_u8());
    out.extend_from_slice(conflict.prev_policy_cid().as_canonical_bytes());
    encode_uvarint(conflict.endorsements().len() as u64, &mut out);
    for endorsement in conflict.endorsements() {
        encode_policy_endorsement_entry_into(endorsement, &mut out);
    }
    debug_assert_eq!(out.len(), expected_len);
    if out.len() > conflict_bounds.max_governance_fork_conflict_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::GovernanceForkConflictBytes,
            actual: out.len(),
            limit: conflict_bounds.max_governance_fork_conflict_bytes,
        });
    }
    Ok(out)
}

/// Decodes a canonical domain-separated [`GovernanceForkConflict`] from `bytes`.
///
/// # Errors
///
/// Returns [`CollectionError`] on size overflow, bad domain magic, wrong record
/// kind, unsupported/draft version, candidate count `< 2` or over bound,
/// malformed `prev_policy_cid` or endorsements, mismatched context,
/// unsorted/duplicate `policy_cid`s, overlapping governance signers, or
/// trailing bytes.
pub fn decode_governance_fork_conflict(
    bytes: &[u8],
    collection_bounds: &CollectionBounds,
    conflict_bounds: &ConflictBounds,
    policy: FormatPolicy,
) -> Result<GovernanceForkConflict, CollectionError> {
    collection_bounds.validate()?;
    conflict_bounds.validate()?;
    if bytes.len() > conflict_bounds.max_governance_fork_conflict_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::GovernanceForkConflictBytes,
            actual: bytes.len(),
            limit: conflict_bounds.max_governance_fork_conflict_bytes,
        });
    }
    let (version_byte, rest) =
        decode_record_header(bytes, CollectionRecordKind::GovernanceForkConflict)?;
    let conflict_version = ConflictVersion::from_u8(version_byte);
    check_conflict_version_supported(conflict_version, policy)?;

    let (prev_policy_cid, rest) = Cid::decode_prefix(rest).map_err(map_cid_decode_err)?;
    let (count_u64, mut rest) = decode_uvarint_coll(rest)?;
    if count_u64 > conflict_bounds.max_policy_candidates as u64 {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::PolicyConflictCandidates,
            actual: usize::try_from(count_u64).unwrap_or(usize::MAX),
            limit: conflict_bounds.max_policy_candidates,
        });
    }
    let count = count_u64 as usize;
    if count < MIN_CONFLICT_CANDIDATES {
        return Err(CollectionError::InsufficientConflictCandidates {
            actual: count,
            minimum: MIN_CONFLICT_CANDIDATES,
        });
    }

    let safe_cap = count.min(rest.len() / MIN_EMBEDDED_ENTRY_WIRE_LEN);
    let mut endorsements = Vec::with_capacity(safe_cap);

    for idx in 0..count {
        let (endorsement, after) =
            decode_policy_endorsement_entry_prefix(rest, collection_bounds, policy)?;
        if idx > 0 {
            check_same_endorsement_context(&endorsements[0], &endorsement)?;
            check_strict_candidate_order(
                endorsements[idx - 1].policy_cid().as_canonical_bytes(),
                endorsement.policy_cid().as_canonical_bytes(),
                idx,
            )?;
        }
        endorsements.push(endorsement);
        rest = after;
    }

    if !rest.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "trailing bytes after GovernanceForkConflict encoding",
        });
    }

    GovernanceForkConflict::new(
        conflict_version,
        prev_policy_cid,
        endorsements,
        collection_bounds,
        conflict_bounds,
        policy,
    )
}
