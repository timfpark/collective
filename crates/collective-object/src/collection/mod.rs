//! Pure `#![no_std]` + `alloc` ADR 0013 living-collection identity,
//! two-tier governance policy chain, detached endorsement, bounded signed-head,
//! and soft freshness contract (`spec/formats/draft-collection-v0.md` and
//! `spec/formats/draft-namespaced-policy-record-v0.md`).
//!
//! Governs the policy-chain and signed-head half of ADR 0013 without a host
//! state machine, wall-clock reads, ambient randomness, or production
//! signature-scheme lock-in:
//!
//! - [`CollectionId`]: domain-separated self-certifying hash over exact raw
//!   `GenesisPolicy` bytes with distinct type and `"col-"` text prefix.
//! - [`PolicyFormatSpec`] & [`GenesisCidFormat`]: authenticated per-position
//!   format rules pinning canonical `policy_cid` independent of endorsement
//!   signature subsets and host-local writer defaults, supporting two-epoch
//!   `H1 -> H2` migrations and distinguishing unsupported schedules from
//!   violations of supported pins.
//! - [`PolicyRecord`]: signature-free, uncompressed, unencrypted immutable
//!   governance object with strictly `+1` `policy_seq`, sorted distinct keys,
//!   valid thresholds, and epoch-local `min_head_seq >= 1`.
//! - [`PolicyEndorsement`]: detached governance certificate signing
//!   `("collective.policy.v1", collection_id, policy_seq, policy_cid)`.
//! - [`SignedHead`]: bounded mutable record carrying strictly bare [`crate::Cid`]
//!   values (zero `ObjectKey` bytes), epoch-pinned `prev_head_hash`, and
//!   lexicographic `(policy_seq, seq)` ordering.
//! - [`verify_policy_chain`] (legacy), [`crate::CoreFormat::verify_policy_chain`]
//!   (opt-in namespaced policies), [`verify_signed_head`], and
//!   [`evaluate_head_freshness`]: pure clock-free verifiers with explicit
//!   role-separated verifier callbacks plus separate injected-timestamp soft
//!   staleness reporting.
//!
//! **Non-durable warning:** All assigned draft identifiers (`0x81`, `0x82`,
//! `0x84`, `0x89`) live strictly in the unstable draft namespace (`0x80..=0xFE`)
//! and are rejected under [`crate::FormatPolicy::DurableOnly`].

pub mod conflict;
pub mod error;
pub mod head;
pub mod id;
pub mod policy;
pub mod verify;
pub mod wire;

pub use conflict::{
    ConcurrentHeadConflict, ConflictBounds, ConflictVersion, EquivocationProof,
    GovernanceForkConflict, HeadConflictClassification, MIN_CONFLICT_CANDIDATES,
    PolicyConflictClassification, PolicyEquivocationProof, RetainedPolicyCandidate,
    VerifiedConcurrentHeadConflict, VerifiedEquivocationProof, VerifiedGovernanceForkConflict,
    VerifiedHeadCandidate, VerifiedPolicyCandidate, VerifiedPolicyEquivocationProof,
    classify_head_conflict, classify_head_conflict_incremental, classify_policy_conflict,
    classify_policy_conflict_incremental, decode_concurrent_head_conflict,
    decode_equivocation_proof, decode_governance_fork_conflict, decode_policy_equivocation_proof,
    encode_concurrent_head_conflict, encode_equivocation_proof, encode_governance_fork_conflict,
    encode_policy_equivocation_proof, verify_concurrent_head_conflict, verify_equivocation_proof,
    verify_governance_fork_conflict, verify_policy_equivocation_proof,
};

pub use error::{
    COLLECTION_RECORD_HEADER_LEN, CollectionBoundKind, CollectionBounds, CollectionError,
    CollectionFaultAttribution, CollectionFormatField, CollectionKeyListField,
    CollectionRecordKind, PolicySchemaMismatch, ThresholdRole, UnsupportedFormatReason,
};
pub use head::{
    HEAD_HASH_HEADER_LEN, HeadFreshness, HeadHash, HeadPosition, HeadVersion,
    MIN_HEAD_HASH_WIRE_LEN, STALE_HEAD_WARNING_BANNER, SignedHead, SignedHeadParams,
    evaluate_head_freshness,
};
pub use id::{
    COLLECTION_ID_HASH_DOMAIN, COLLECTION_ID_HEADER_LEN, COLLECTION_ID_TEXT_PREFIX, CollectionId,
    CollectionIdVersion, GENESIS_CID_FORMAT_WIRE_LEN, GenesisCidFormat, MIN_COLLECTION_ID_WIRE_LEN,
    POLICY_FORMAT_SPEC_WIRE_LEN, POLICY_RECORD_V1, PolicyFormatSpec, PolicySchema, PolicyVersion,
};
pub use policy::{
    EndorsementVersion, GENESIS_SALT_LEN, GovernancePublicKey, GovernanceSignature,
    PolicyEndorsement, PolicyLinkage, PolicyRecord, PolicyRecordParams, PublisherPublicKey,
    PublisherSignature, SignatureBytes, canonicalize_governance_keys,
    canonicalize_governance_signatures, canonicalize_publisher_keys,
    canonicalize_publisher_signatures,
};
pub use verify::{
    HeadOrdering, PolicyAnchor, PolicyChainInput, PolicyChainStep, VerifiedPolicyChain,
    VerifiedPolicyEntry, VerifiedSignedHead, verify_policy_chain, verify_signed_head,
};
pub use wire::{
    COLLECTION_RECORD_DOMAIN_MAGIC, DRAFT_POLICY_RECORD_ENTITY_TYPE, EncodedGenesisPolicy,
    EncodedPolicyRecord, OPTIONAL_FIELD_ABSENT, OPTIONAL_FIELD_PRESENT,
    POLICY_ENDORSEMENT_SIGNING_DOMAIN, SIGNED_HEAD_HASH_DOMAIN, SIGNED_HEAD_SIGNING_DOMAIN,
    compute_signed_head_hash, decode_policy_endorsement, decode_policy_format_spec,
    decode_policy_record_payload, decode_signed_head, encode_genesis_policy_object,
    encode_policy_endorsement, encode_policy_format_spec, encode_policy_record_payload,
    encode_signed_head, encode_signed_head_body, encode_signed_head_body_into,
    encode_successor_policy_object, policy_endorsement_signing_transcript,
    signed_head_signing_transcript,
};

#[cfg(test)]
mod tests;
