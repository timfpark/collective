//! Pure `#![no_std]` + `alloc` ADR 0013 conflict and equivocation proof types
//! (`spec/formats/draft-collection-conflict-v0.md`).
//!
//! Defines [`ConflictVersion`], [`ConflictBounds`], [`EquivocationProof`],
//! [`ConcurrentHeadConflict`], [`PolicyEquivocationProof`], and
//! [`GovernanceForkConflict`] carrying strictly bare [`Cid`] values and
//! role-separated public keys/signatures — zero `ObjectKey` or `ObjectRef`
//! bytes.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;

use crate::cid::Cid;
use crate::collection::conflict::wire::{
    concurrent_head_conflict_encoded_len, equivocation_proof_encoded_len,
    governance_fork_conflict_encoded_len, policy_equivocation_proof_encoded_len,
};
use crate::collection::error::{
    COLLECTION_RECORD_HEADER_LEN, CollectionBoundKind, CollectionBounds, CollectionError,
    CollectionFormatField, ThresholdRole,
};
use crate::collection::head::{HeadPosition, SignedHead};
use crate::collection::id::{CollectionId, check_version_id};
use crate::collection::policy::{GovernancePublicKey, PolicyEndorsement, PublisherPublicKey};
use crate::collection::wire::encode_signed_head_body;
use crate::error::LinkOrderViolation;
use crate::id::{FormatPolicy, is_draft_id, is_durable_id};

/// Minimum number of competing distinct candidates required for any conflict
/// or equivocation record.
pub const MIN_CONFLICT_CANDIDATES: usize = 2;

/// Version identifier for ADR 0013 conflict and equivocation proof records
/// (`spec/formats/draft-collection-conflict-v0.md`).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConflictVersion(u8);

impl ConflictVersion {
    /// Unstable Stage 2 draft conflict record version (`0x81`, draft namespace).
    pub const DRAFT_V1: Self = Self(0x81);

    /// Wraps a raw numeric version byte.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric version byte.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns `true` if this identifier lies in the unstable draft namespace.
    #[must_use]
    pub const fn is_draft(self) -> bool {
        is_draft_id(self.0)
    }

    /// Returns `true` if this identifier lies in the frozen durable namespace.
    #[must_use]
    pub const fn is_durable(self) -> bool {
        is_durable_id(self.0)
    }

    /// Returns `true` if this build implements decoding for this version.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::DRAFT_V1)
    }
}

impl fmt::Debug for ConflictVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_V1 => f.write_str("ConflictVersion::DRAFT_V1"),
            Self(raw) => write!(f, "ConflictVersion(0x{raw:02x})"),
        }
    }
}

/// Normative wire and candidate-count bounds enforced on ADR 0013 conflict and
/// equivocation proof records (`spec/formats/draft-collection-conflict-v0.md`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ConflictBounds {
    /// Maximum distinct candidates in a [`ConcurrentHeadConflict`] (`2..=u16::MAX`).
    pub max_head_candidates: usize,
    /// Maximum distinct candidates in a [`GovernanceForkConflict`] (`2..=u16::MAX`).
    pub max_policy_candidates: usize,
    /// Maximum raw wire byte length of an [`EquivocationProof`] (`>= 10`).
    pub max_equivocation_proof_bytes: usize,
    /// Maximum raw wire byte length of a [`ConcurrentHeadConflict`] (`>= 10`).
    pub max_concurrent_head_conflict_bytes: usize,
    /// Maximum raw wire byte length of a [`PolicyEquivocationProof`] (`>= 10`).
    pub max_policy_equivocation_proof_bytes: usize,
    /// Maximum raw wire byte length of a [`GovernanceForkConflict`] (`>= 10`).
    pub max_governance_fork_conflict_bytes: usize,
}

impl ConflictBounds {
    /// Unstable Stage 2 draft default bounds
    /// (`spec/formats/draft-collection-conflict-v0.md`).
    pub const DRAFT_DEFAULT: Self = Self {
        max_head_candidates: 64,
        max_policy_candidates: 64,
        max_equivocation_proof_bytes: 128 * 1024,
        max_concurrent_head_conflict_bytes: 256 * 1024,
        max_policy_equivocation_proof_bytes: 128 * 1024,
        max_governance_fork_conflict_bytes: 256 * 1024,
    };

    /// Validates that all bounds satisfy `draft-collection-conflict-v0` minimums.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError::MalformedEncoding`] if any bound is below its
    /// minimum invariant or exceeds `u16::MAX` where required.
    pub const fn validate(&self) -> Result<(), CollectionError> {
        if self.max_head_candidates < MIN_CONFLICT_CANDIDATES
            || self.max_head_candidates > u16::MAX as usize
        {
            return Err(CollectionError::MalformedEncoding {
                detail: "ConflictBounds.max_head_candidates must be in 2..=65535",
            });
        }
        if self.max_policy_candidates < MIN_CONFLICT_CANDIDATES
            || self.max_policy_candidates > u16::MAX as usize
        {
            return Err(CollectionError::MalformedEncoding {
                detail: "ConflictBounds.max_policy_candidates must be in 2..=65535",
            });
        }
        if self.max_equivocation_proof_bytes < COLLECTION_RECORD_HEADER_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "ConflictBounds.max_equivocation_proof_bytes must be at least header length",
            });
        }
        if self.max_concurrent_head_conflict_bytes < COLLECTION_RECORD_HEADER_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "ConflictBounds.max_concurrent_head_conflict_bytes must be at least header length",
            });
        }
        if self.max_policy_equivocation_proof_bytes < COLLECTION_RECORD_HEADER_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "ConflictBounds.max_policy_equivocation_proof_bytes must be at least header length",
            });
        }
        if self.max_governance_fork_conflict_bytes < COLLECTION_RECORD_HEADER_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "ConflictBounds.max_governance_fork_conflict_bytes must be at least header length",
            });
        }
        Ok(())
    }
}

/// Self-proving publisher same-key equivocation proof at `(policy_seq, seq)`
/// (`record_kind = 0x83`, ADR 0013).
///
/// Pairs two canonically ordered [`SignedHead`] records (`body_a < body_b`)
/// sharing `(collection_id, policy_seq, policy_cid, seq)` with overlapping
/// publisher signer sets (`S_a ∩ S_b != ∅`). Freezes automatic advancement
/// within `policy_seq` and quarantines overlapping publisher key(s) until
/// stewards endorse `PolicyRecord(policy_seq + 1)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EquivocationProof {
    conflict_version: ConflictVersion,
    head_a: SignedHead,
    head_b: SignedHead,
}

impl EquivocationProof {
    /// Constructs and validates an [`EquivocationProof`].
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] if `conflict_version` is unsupported, either
    /// head is invalid, `(collection_id, policy_seq, policy_cid, seq)` differ,
    /// `signed_head_body(head_a) >= signed_head_body(head_b)`, publisher signer
    /// sets do not overlap, or encoded size exceeds
    /// `conflict_bounds.max_equivocation_proof_bytes`.
    pub fn new(
        conflict_version: ConflictVersion,
        head_a: SignedHead,
        head_b: SignedHead,
        collection_bounds: &CollectionBounds,
        conflict_bounds: &ConflictBounds,
        policy: FormatPolicy,
    ) -> Result<Self, CollectionError> {
        let proof = Self {
            conflict_version,
            head_a,
            head_b,
        };
        proof.validate(collection_bounds, conflict_bounds, policy)?;
        Ok(proof)
    }

    /// Re-validates all structural invariants and wire bounds on this proof.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] on any invariant violation.
    pub fn validate(
        &self,
        collection_bounds: &CollectionBounds,
        conflict_bounds: &ConflictBounds,
        policy: FormatPolicy,
    ) -> Result<(), CollectionError> {
        collection_bounds.validate()?;
        conflict_bounds.validate()?;
        check_conflict_version_supported(self.conflict_version, policy)?;

        self.head_a.validate(collection_bounds, policy)?;
        self.head_b.validate(collection_bounds, policy)?;

        check_same_head_context(&self.head_a, &self.head_b)?;

        let body_a = encode_signed_head_body(&self.head_a);
        let body_b = encode_signed_head_body(&self.head_b);
        check_strict_candidate_order(&body_a, &body_b, 1)?;

        if !has_overlapping_publisher_signers(&self.head_a, &self.head_b) {
            return Err(CollectionError::NoOverlappingSigners {
                role: ThresholdRole::Publisher,
            });
        }

        let encoded_len =
            equivocation_proof_encoded_len(self).ok_or(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::EquivocationProofBytes,
                actual: usize::MAX,
                limit: conflict_bounds.max_equivocation_proof_bytes,
            })?;
        if encoded_len > conflict_bounds.max_equivocation_proof_bytes {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::EquivocationProofBytes,
                actual: encoded_len,
                limit: conflict_bounds.max_equivocation_proof_bytes,
            });
        }
        Ok(())
    }

    /// Returns the conflict record version.
    #[must_use]
    pub const fn conflict_version(&self) -> ConflictVersion {
        self.conflict_version
    }

    /// Returns the first canonically ordered [`SignedHead`] (`body_a < body_b`).
    #[must_use]
    pub const fn head_a(&self) -> &SignedHead {
        &self.head_a
    }

    /// Returns the second canonically ordered [`SignedHead`] (`body_a < body_b`).
    #[must_use]
    pub const fn head_b(&self) -> &SignedHead {
        &self.head_b
    }

    /// Returns the shared `CollectionId`.
    #[must_use]
    pub const fn collection_id(&self) -> &CollectionId {
        self.head_a.collection_id()
    }

    /// Returns the shared `policy_seq`.
    #[must_use]
    pub const fn policy_seq(&self) -> u64 {
        self.head_a.policy_seq()
    }

    /// Returns the shared canonical `policy_cid`.
    #[must_use]
    pub const fn policy_cid(&self) -> &Cid {
        self.head_a.policy_cid()
    }

    /// Returns the shared epoch-local head `seq`.
    #[must_use]
    pub const fn seq(&self) -> u64 {
        self.head_a.seq()
    }

    /// Returns the shared lexicographic [`HeadPosition`].
    #[must_use]
    pub const fn position(&self) -> HeadPosition {
        self.head_a.position()
    }

    /// Returns the non-empty set of overlapping publisher public keys declared
    /// in both `head_a` and `head_b`.
    #[must_use]
    pub fn overlapping_signers(&self) -> BTreeSet<PublisherPublicKey> {
        overlapping_publisher_signers(&self.head_a, &self.head_b)
    }
}

/// Disjoint-quorum concurrent head conflict at `(policy_seq, seq)`
/// (`record_kind = 0x84`, ADR 0013).
///
/// Preserves the complete verified candidate set `H = {h_1, ..., h_k}` (`k >= 2`),
/// retaining every candidate's full verified canonical head body (`target_cid`,
/// `prev_head_hash`, `history_index`, `issued_at`, `valid_until`) alongside its
/// accumulated verified publisher signatures, with strictly ascending canonical
/// body order and pairwise-disjoint signer sets (`S_i ∩ S_j == ∅`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConcurrentHeadConflict {
    conflict_version: ConflictVersion,
    candidates: Vec<SignedHead>,
}

impl ConcurrentHeadConflict {
    /// Constructs and validates a [`ConcurrentHeadConflict`].
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] if `conflict_version` is unsupported,
    /// `candidates.len() < 2` or exceeds `conflict_bounds.max_head_candidates`,
    /// any candidate is invalid or disagrees on `(collection_id, policy_seq,
    /// policy_cid, seq)`, bodies are unsorted/duplicate, any publisher key
    /// appears in two candidates (`OverlappingSigners`), total distinct signers
    /// exceed `collection_bounds.max_publisher_keys`, or encoded size exceeds
    /// `conflict_bounds.max_concurrent_head_conflict_bytes`.
    pub fn new(
        conflict_version: ConflictVersion,
        candidates: Vec<SignedHead>,
        collection_bounds: &CollectionBounds,
        conflict_bounds: &ConflictBounds,
        policy: FormatPolicy,
    ) -> Result<Self, CollectionError> {
        let conflict = Self {
            conflict_version,
            candidates,
        };
        conflict.validate(collection_bounds, conflict_bounds, policy)?;
        Ok(conflict)
    }

    /// Re-validates all structural invariants and wire bounds on this conflict.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] on any invariant violation.
    pub fn validate(
        &self,
        collection_bounds: &CollectionBounds,
        conflict_bounds: &ConflictBounds,
        policy: FormatPolicy,
    ) -> Result<(), CollectionError> {
        collection_bounds.validate()?;
        conflict_bounds.validate()?;
        check_conflict_version_supported(self.conflict_version, policy)?;

        if self.candidates.len() < MIN_CONFLICT_CANDIDATES {
            return Err(CollectionError::InsufficientConflictCandidates {
                actual: self.candidates.len(),
                minimum: MIN_CONFLICT_CANDIDATES,
            });
        }
        if self.candidates.len() > conflict_bounds.max_head_candidates {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::HeadConflictCandidates,
                actual: self.candidates.len(),
                limit: conflict_bounds.max_head_candidates,
            });
        }

        let first = &self.candidates[0];
        let mut prev_body: Option<Vec<u8>> = None;
        let mut seen_signers: BTreeSet<&PublisherPublicKey> = BTreeSet::new();

        for (idx, head) in self.candidates.iter().enumerate() {
            head.validate(collection_bounds, policy)?;
            if idx > 0 {
                check_same_head_context(first, head)?;
            }
            let body = encode_signed_head_body(head);
            if let Some(prev) = &prev_body {
                check_strict_candidate_order(prev, &body, idx)?;
            }
            prev_body = Some(body);

            for sig in head.publisher_signatures() {
                if !seen_signers.insert(&sig.public_key) {
                    return Err(CollectionError::OverlappingSigners {
                        role: ThresholdRole::Publisher,
                        candidate_index: idx,
                    });
                }
            }
            if seen_signers.len() > collection_bounds.max_publisher_keys {
                return Err(CollectionError::BoundsExceeded {
                    kind: CollectionBoundKind::PublisherKeys,
                    actual: seen_signers.len(),
                    limit: collection_bounds.max_publisher_keys,
                });
            }
        }

        let encoded_len =
            concurrent_head_conflict_encoded_len(self).ok_or(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::ConcurrentHeadConflictBytes,
                actual: usize::MAX,
                limit: conflict_bounds.max_concurrent_head_conflict_bytes,
            })?;
        if encoded_len > conflict_bounds.max_concurrent_head_conflict_bytes {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::ConcurrentHeadConflictBytes,
                actual: encoded_len,
                limit: conflict_bounds.max_concurrent_head_conflict_bytes,
            });
        }
        Ok(())
    }

    /// Returns the conflict record version.
    #[must_use]
    pub const fn conflict_version(&self) -> ConflictVersion {
        self.conflict_version
    }

    /// Returns the complete canonically ordered verified candidate set `H`.
    #[must_use]
    pub fn candidates(&self) -> &[SignedHead] {
        &self.candidates
    }

    /// Returns the shared `CollectionId`.
    #[must_use]
    pub fn collection_id(&self) -> &CollectionId {
        self.candidates[0].collection_id()
    }

    /// Returns the shared `policy_seq`.
    #[must_use]
    pub fn policy_seq(&self) -> u64 {
        self.candidates[0].policy_seq()
    }

    /// Returns the shared canonical `policy_cid`.
    #[must_use]
    pub fn policy_cid(&self) -> &Cid {
        self.candidates[0].policy_cid()
    }

    /// Returns the shared epoch-local head `seq`.
    #[must_use]
    pub fn seq(&self) -> u64 {
        self.candidates[0].seq()
    }

    /// Returns the shared lexicographic [`HeadPosition`].
    #[must_use]
    pub fn position(&self) -> HeadPosition {
        self.candidates[0].position()
    }

    /// Returns the distinct bare `target_cid` set `T = { h.target_cid | h ∈ H }`.
    #[must_use]
    pub fn distinct_target_cids(&self) -> BTreeSet<&Cid> {
        self.candidates.iter().map(SignedHead::target_cid).collect()
    }

    /// Returns the union of all publisher public keys across `H`.
    #[must_use]
    pub fn all_signers(&self) -> BTreeSet<&PublisherPublicKey> {
        self.candidates
            .iter()
            .flat_map(|h| h.publisher_signatures().iter().map(|s| &s.public_key))
            .collect()
    }
}

/// Self-proving governance same-key equivocation proof at `policy_seq = d >= 1`
/// from shared parent `prev_policy_cid = Cid(P_{d-1})` (`record_kind = 0x85`,
/// ADR 0013).
///
/// Pairs two canonically ordered detached [`PolicyEndorsement`] records
/// (`endorsement_a.policy_cid() < endorsement_b.policy_cid()`) sharing
/// `(collection_id, policy_seq)` with overlapping governance signer sets
/// (`G_a ∩ G_b != ∅`). Hard-freezes all automatic policy and head advancement
/// until trusted out-of-band operator recovery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyEquivocationProof {
    conflict_version: ConflictVersion,
    prev_policy_cid: Cid,
    endorsement_a: PolicyEndorsement,
    endorsement_b: PolicyEndorsement,
}

impl PolicyEquivocationProof {
    /// Constructs and validates a [`PolicyEquivocationProof`].
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] if `conflict_version` is unsupported, either
    /// endorsement is invalid, `collection_id` or `policy_seq` disagree, either
    /// `policy_cid` aliases `prev_policy_cid`, `policy_cid`s are unsorted or
    /// duplicate, governance signers do not overlap, or encoded size exceeds
    /// `conflict_bounds.max_policy_equivocation_proof_bytes`.
    pub fn new(
        conflict_version: ConflictVersion,
        prev_policy_cid: Cid,
        endorsement_a: PolicyEndorsement,
        endorsement_b: PolicyEndorsement,
        collection_bounds: &CollectionBounds,
        conflict_bounds: &ConflictBounds,
        policy: FormatPolicy,
    ) -> Result<Self, CollectionError> {
        let proof = Self {
            conflict_version,
            prev_policy_cid,
            endorsement_a,
            endorsement_b,
        };
        proof.validate(collection_bounds, conflict_bounds, policy)?;
        Ok(proof)
    }

    /// Re-validates all structural invariants and wire bounds on this proof.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] on any invariant violation.
    pub fn validate(
        &self,
        collection_bounds: &CollectionBounds,
        conflict_bounds: &ConflictBounds,
        policy: FormatPolicy,
    ) -> Result<(), CollectionError> {
        collection_bounds.validate()?;
        conflict_bounds.validate()?;
        check_conflict_version_supported(self.conflict_version, policy)?;

        self.endorsement_a.validate(collection_bounds, policy)?;
        self.endorsement_b.validate(collection_bounds, policy)?;

        check_same_endorsement_context(&self.endorsement_a, &self.endorsement_b)?;
        if self.endorsement_a.policy_cid() == &self.prev_policy_cid
            || self.endorsement_b.policy_cid() == &self.prev_policy_cid
        {
            return Err(CollectionError::MalformedEncoding {
                detail: "endorsed successor policy_cid must not equal prev_policy_cid",
            });
        }

        check_strict_candidate_order(
            self.endorsement_a.policy_cid().as_canonical_bytes(),
            self.endorsement_b.policy_cid().as_canonical_bytes(),
            1,
        )?;

        if !has_overlapping_governance_signers(&self.endorsement_a, &self.endorsement_b) {
            return Err(CollectionError::NoOverlappingSigners {
                role: ThresholdRole::Governance,
            });
        }

        let encoded_len =
            policy_equivocation_proof_encoded_len(self).ok_or(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::PolicyEquivocationProofBytes,
                actual: usize::MAX,
                limit: conflict_bounds.max_policy_equivocation_proof_bytes,
            })?;
        if encoded_len > conflict_bounds.max_policy_equivocation_proof_bytes {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::PolicyEquivocationProofBytes,
                actual: encoded_len,
                limit: conflict_bounds.max_policy_equivocation_proof_bytes,
            });
        }
        Ok(())
    }

    /// Returns the conflict record version.
    #[must_use]
    pub const fn conflict_version(&self) -> ConflictVersion {
        self.conflict_version
    }

    /// Returns the shared parent canonical `Cid(P_{d-1})`.
    #[must_use]
    pub const fn prev_policy_cid(&self) -> &Cid {
        &self.prev_policy_cid
    }

    /// Returns the first canonically ordered [`PolicyEndorsement`]
    /// (`policy_cid_a < policy_cid_b`).
    #[must_use]
    pub const fn endorsement_a(&self) -> &PolicyEndorsement {
        &self.endorsement_a
    }

    /// Returns the second canonically ordered [`PolicyEndorsement`]
    /// (`policy_cid_a < policy_cid_b`).
    #[must_use]
    pub const fn endorsement_b(&self) -> &PolicyEndorsement {
        &self.endorsement_b
    }

    /// Returns the shared `CollectionId`.
    #[must_use]
    pub const fn collection_id(&self) -> &CollectionId {
        self.endorsement_a.collection_id()
    }

    /// Returns the shared diverging `policy_seq` (`>= 1`).
    #[must_use]
    pub const fn policy_seq(&self) -> u64 {
        self.endorsement_a.policy_seq()
    }

    /// Returns the non-empty set of overlapping governance public keys declared
    /// in both `endorsement_a` and `endorsement_b`.
    #[must_use]
    pub fn overlapping_signers(&self) -> BTreeSet<GovernancePublicKey> {
        overlapping_governance_signers(&self.endorsement_a, &self.endorsement_b)
    }
}

/// Disjoint-quorum governance fork conflict at `policy_seq = d >= 1` from
/// shared parent `prev_policy_cid = Cid(P_{d-1})` (`record_kind = 0x86`,
/// ADR 0013).
///
/// Retains all competing verified [`PolicyEndorsement`] candidates (`k >= 2`,
/// including default `1-of-2` and `2-of-4` governance) in strictly ascending
/// canonical `policy_cid` order with pairwise-disjoint governance signer sets
/// (`G_i ∩ G_j == ∅`). Hard-freezes automatic policy and head advancement until
/// trusted out-of-band operator recovery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GovernanceForkConflict {
    conflict_version: ConflictVersion,
    prev_policy_cid: Cid,
    endorsements: Vec<PolicyEndorsement>,
}

impl GovernanceForkConflict {
    /// Constructs and validates a [`GovernanceForkConflict`].
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] if `conflict_version` is unsupported,
    /// `endorsements.len() < 2` or exceeds `conflict_bounds.max_policy_candidates`,
    /// any endorsement is invalid, `collection_id` or `policy_seq` disagree,
    /// any `policy_cid` aliases `prev_policy_cid`, `policy_cid`s are unsorted or
    /// duplicate, any governance key appears in two endorsements
    /// (`OverlappingSigners`), total distinct signers exceed
    /// `collection_bounds.max_governance_keys`, or encoded size exceeds
    /// `conflict_bounds.max_governance_fork_conflict_bytes`.
    pub fn new(
        conflict_version: ConflictVersion,
        prev_policy_cid: Cid,
        endorsements: Vec<PolicyEndorsement>,
        collection_bounds: &CollectionBounds,
        conflict_bounds: &ConflictBounds,
        policy: FormatPolicy,
    ) -> Result<Self, CollectionError> {
        let conflict = Self {
            conflict_version,
            prev_policy_cid,
            endorsements,
        };
        conflict.validate(collection_bounds, conflict_bounds, policy)?;
        Ok(conflict)
    }

    /// Re-validates all structural invariants and wire bounds on this conflict.
    ///
    /// # Errors
    ///
    /// Returns [`CollectionError`] on any invariant violation.
    pub fn validate(
        &self,
        collection_bounds: &CollectionBounds,
        conflict_bounds: &ConflictBounds,
        policy: FormatPolicy,
    ) -> Result<(), CollectionError> {
        collection_bounds.validate()?;
        conflict_bounds.validate()?;
        check_conflict_version_supported(self.conflict_version, policy)?;

        if self.endorsements.len() < MIN_CONFLICT_CANDIDATES {
            return Err(CollectionError::InsufficientConflictCandidates {
                actual: self.endorsements.len(),
                minimum: MIN_CONFLICT_CANDIDATES,
            });
        }
        if self.endorsements.len() > conflict_bounds.max_policy_candidates {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::PolicyConflictCandidates,
                actual: self.endorsements.len(),
                limit: conflict_bounds.max_policy_candidates,
            });
        }

        let first = &self.endorsements[0];
        let mut seen_signers: BTreeSet<&GovernancePublicKey> = BTreeSet::new();

        for (idx, endorsement) in self.endorsements.iter().enumerate() {
            endorsement.validate(collection_bounds, policy)?;
            if endorsement.policy_cid() == &self.prev_policy_cid {
                return Err(CollectionError::MalformedEncoding {
                    detail: "endorsed successor policy_cid must not equal prev_policy_cid",
                });
            }
            if idx > 0 {
                check_same_endorsement_context(first, endorsement)?;
                check_strict_candidate_order(
                    self.endorsements[idx - 1].policy_cid().as_canonical_bytes(),
                    endorsement.policy_cid().as_canonical_bytes(),
                    idx,
                )?;
            }
            for sig in endorsement.governance_signatures() {
                if !seen_signers.insert(&sig.public_key) {
                    return Err(CollectionError::OverlappingSigners {
                        role: ThresholdRole::Governance,
                        candidate_index: idx,
                    });
                }
            }
            if seen_signers.len() > collection_bounds.max_governance_keys {
                return Err(CollectionError::BoundsExceeded {
                    kind: CollectionBoundKind::GovernanceKeys,
                    actual: seen_signers.len(),
                    limit: collection_bounds.max_governance_keys,
                });
            }
        }

        let encoded_len =
            governance_fork_conflict_encoded_len(self).ok_or(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::GovernanceForkConflictBytes,
                actual: usize::MAX,
                limit: conflict_bounds.max_governance_fork_conflict_bytes,
            })?;
        if encoded_len > conflict_bounds.max_governance_fork_conflict_bytes {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::GovernanceForkConflictBytes,
                actual: encoded_len,
                limit: conflict_bounds.max_governance_fork_conflict_bytes,
            });
        }
        Ok(())
    }

    /// Returns the conflict record version.
    #[must_use]
    pub const fn conflict_version(&self) -> ConflictVersion {
        self.conflict_version
    }

    /// Returns the shared parent canonical `Cid(P_{d-1})`.
    #[must_use]
    pub const fn prev_policy_cid(&self) -> &Cid {
        &self.prev_policy_cid
    }

    /// Returns the canonically ordered competing [`PolicyEndorsement`]s.
    #[must_use]
    pub fn endorsements(&self) -> &[PolicyEndorsement] {
        &self.endorsements
    }

    /// Returns the shared `CollectionId`.
    #[must_use]
    pub fn collection_id(&self) -> &CollectionId {
        self.endorsements[0].collection_id()
    }

    /// Returns the shared diverging `policy_seq` (`>= 1`).
    #[must_use]
    pub fn policy_seq(&self) -> u64 {
        self.endorsements[0].policy_seq()
    }

    /// Returns the union of all governance public keys across all competing
    /// endorsements.
    #[must_use]
    pub fn all_signers(&self) -> BTreeSet<&GovernancePublicKey> {
        self.endorsements
            .iter()
            .flat_map(|e| e.governance_signatures().iter().map(|s| &s.public_key))
            .collect()
    }
}

// --- Shared internal structural helpers ---

pub(crate) const fn check_conflict_version_supported(
    version: ConflictVersion,
    policy: FormatPolicy,
) -> Result<(), CollectionError> {
    check_version_id(
        CollectionFormatField::ConflictVersion,
        version.as_u8(),
        version.is_supported(),
        version.is_draft(),
        "conflict_version 0x00 or 0xFF is reserved",
        policy,
    )
}

pub(crate) fn check_same_head_context(
    expected: &SignedHead,
    actual: &SignedHead,
) -> Result<(), CollectionError> {
    if actual.collection_id() != expected.collection_id() {
        return Err(CollectionError::CollectionIdMismatch {
            expected: expected.collection_id().clone(),
            actual: actual.collection_id().clone(),
        });
    }
    if actual.policy_seq() != expected.policy_seq() {
        return Err(CollectionError::PolicySequenceMismatch {
            expected: expected.policy_seq(),
            actual: actual.policy_seq(),
        });
    }
    if actual.policy_cid() != expected.policy_cid() {
        return Err(CollectionError::PolicyCidMismatch {
            expected: expected.policy_cid().clone(),
            actual: actual.policy_cid().clone(),
        });
    }
    if actual.seq() != expected.seq() {
        return Err(CollectionError::ConflictPositionMismatch {
            expected: expected.position(),
            actual: actual.position(),
        });
    }
    Ok(())
}

pub(crate) fn check_same_endorsement_context(
    expected: &PolicyEndorsement,
    actual: &PolicyEndorsement,
) -> Result<(), CollectionError> {
    if actual.collection_id() != expected.collection_id() {
        return Err(CollectionError::CollectionIdMismatch {
            expected: expected.collection_id().clone(),
            actual: actual.collection_id().clone(),
        });
    }
    if actual.policy_seq() != expected.policy_seq() {
        return Err(CollectionError::PolicySequenceMismatch {
            expected: expected.policy_seq(),
            actual: actual.policy_seq(),
        });
    }
    Ok(())
}

pub(crate) fn check_strict_candidate_order(
    prev: &[u8],
    curr: &[u8],
    index: usize,
) -> Result<(), CollectionError> {
    match prev.cmp(curr) {
        Ordering::Less => Ok(()),
        Ordering::Equal => Err(CollectionError::UnsortedOrDuplicateCandidates {
            index,
            kind: LinkOrderViolation::Duplicate,
        }),
        Ordering::Greater => Err(CollectionError::UnsortedOrDuplicateCandidates {
            index,
            kind: LinkOrderViolation::Unsorted,
        }),
    }
}

fn has_overlapping_publisher_signers(a: &SignedHead, b: &SignedHead) -> bool {
    let keys_a = a.publisher_signatures();
    let keys_b = b.publisher_signatures();
    let (mut i, mut j) = (0usize, 0usize);
    while i < keys_a.len() && j < keys_b.len() {
        match keys_a[i].public_key.cmp(&keys_b[j].public_key) {
            Ordering::Equal => return true,
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
        }
    }
    false
}

fn overlapping_publisher_signers(a: &SignedHead, b: &SignedHead) -> BTreeSet<PublisherPublicKey> {
    let keys_a = a.publisher_signatures();
    let keys_b = b.publisher_signatures();
    let mut out = BTreeSet::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < keys_a.len() && j < keys_b.len() {
        match keys_a[i].public_key.cmp(&keys_b[j].public_key) {
            Ordering::Equal => {
                out.insert(keys_a[i].public_key.clone());
                i += 1;
                j += 1;
            }
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
        }
    }
    out
}

fn has_overlapping_governance_signers(a: &PolicyEndorsement, b: &PolicyEndorsement) -> bool {
    let keys_a = a.governance_signatures();
    let keys_b = b.governance_signatures();
    let (mut i, mut j) = (0usize, 0usize);
    while i < keys_a.len() && j < keys_b.len() {
        match keys_a[i].public_key.cmp(&keys_b[j].public_key) {
            Ordering::Equal => return true,
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
        }
    }
    false
}

fn overlapping_governance_signers(
    a: &PolicyEndorsement,
    b: &PolicyEndorsement,
) -> BTreeSet<GovernancePublicKey> {
    let keys_a = a.governance_signatures();
    let keys_b = b.governance_signatures();
    let mut out = BTreeSet::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < keys_a.len() && j < keys_b.len() {
        match keys_a[i].public_key.cmp(&keys_b[j].public_key) {
            Ordering::Equal => {
                out.insert(keys_a[i].public_key.clone());
                i += 1;
                j += 1;
            }
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
        }
    }
    out
}
