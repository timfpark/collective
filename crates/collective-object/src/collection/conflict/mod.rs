//! Pure `#![no_std]` + `alloc` ADR 0013 conflict/equivocation proof types,
//! canonical bounded draft codecs, direct verifiers, and delivery-order-
//! independent classifiers (`spec/formats/draft-collection-conflict-v0.md`).
//!
//! Covers the conflict-proof and classification half of ADR 0013 without host
//! persistence, wall-clock reads, ambient randomness, or a network state
//! machine:
//!
//! - [`EquivocationProof`] (`0x83`): self-proving publisher same-key
//!   equivocation proof at `(policy_seq, seq)`.
//! - [`ConcurrentHeadConflict`] (`0x84`): pairwise-disjoint publisher quorum
//!   conflict retaining the complete verified candidate set `H = {h_1, ..., h_k}`
//!   (full canonical head bodies + accumulated verified signatures).
//! - [`PolicyEquivocationProof`] (`0x85`): self-proving governance same-key
//!   equivocation proof at `policy_seq = d >= 1` from shared parent `P_{d-1}`.
//! - [`GovernanceForkConflict`] (`0x86`): pairwise-disjoint governance quorum
//!   conflict (including default `1-of-2` and `2-of-4` governance).
//! - [`classify_policy_conflict`], [`classify_policy_conflict_incremental`],
//!   [`classify_head_conflict`], and [`classify_head_conflict_incremental`]:
//!   pure delivery-order-independent batch and incremental classifiers
//!   enforcing mandated `PolicyFormatSpec` validation strictly before fork
//!   classification, idempotent signer-union merging that preserves complete
//!   accumulated `(key, signature)` evidence separately from bounded wire
//!   representations, deterministic size-aware quorum subset selection under
//!   tight wire limits, and immediate overlap escalation.
//! - [`verify_equivocation_proof`], [`verify_concurrent_head_conflict`],
//!   [`verify_policy_equivocation_proof`], and
//!   [`verify_governance_fork_conflict`]: direct clock-free verifiers for
//!   gossiped conflict records (including late-arriving historical proofs).
//!
//! **Non-durable warning:** All assigned draft identifiers (`0x81`, `0x83..=0x86`)
//! live strictly in the unstable draft namespace (`0x80..=0xFE`) and are
//! rejected under [`crate::FormatPolicy::DurableOnly`].

pub mod classify;
mod evidence;
pub mod types;
pub mod wire;

pub use classify::{
    HeadConflictClassification, PolicyConflictClassification, RetainedPolicyCandidate,
    VerifiedConcurrentHeadConflict, VerifiedEquivocationProof, VerifiedGovernanceForkConflict,
    VerifiedHeadCandidate, VerifiedPolicyCandidate, VerifiedPolicyEquivocationProof,
    classify_head_conflict, classify_head_conflict_incremental, classify_policy_conflict,
    classify_policy_conflict_incremental, verify_concurrent_head_conflict,
    verify_equivocation_proof, verify_governance_fork_conflict, verify_policy_equivocation_proof,
};
pub use types::{
    ConcurrentHeadConflict, ConflictBounds, ConflictVersion, EquivocationProof,
    GovernanceForkConflict, MIN_CONFLICT_CANDIDATES, PolicyEquivocationProof,
};
pub use wire::{
    decode_concurrent_head_conflict, decode_equivocation_proof, decode_governance_fork_conflict,
    decode_policy_equivocation_proof, encode_concurrent_head_conflict, encode_equivocation_proof,
    encode_governance_fork_conflict, encode_policy_equivocation_proof,
};

#[cfg(test)]
mod tests;
