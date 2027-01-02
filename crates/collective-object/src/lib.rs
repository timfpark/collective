#![no_std]

//! Pure `#![no_std]` + `alloc` stored-object and access-control reference
//! contract for Collective.
//!
//! [`FormatPolicy::DurableOnly`] selects public-object-v1, public-history-v1
//! and [`public_collection`] v1. [`FormatPolicy::AllowDraft`] keeps the
//! separate simulation and disposable preview formats. No automatic upgrade
//! or fallback.
//!
//! Stored objects and related records (ADRs 0002, 0003, 0004, 0007, 0009,
//! 0010, 0013, and 0014):
//!
//! - [`Cid`]: self-describing content identifier over raw stored object bytes.
//! - [`ObjectEnvelope`]: host-readable versioned envelope with canonically
//!   sorted, duplicate-free visible links and an opaque payload section.
//! - [`PayloadCodecHeader`]: three-stage composable payload codec header
//!   (`serialization`, `compression`, `encryption`) with an isolated draft
//!   namespace for Stage 1 simulation.
//! - [`ObjectKey`], [`ObjectRef`], and [`AccessEnvelope`]: redacted,
//!   zeroize-on-drop symmetric keys, tagged entity payload capabilities, and
//!   recipient-anonymous access envelopes.
//! - [`wire`] and [`pipeline`]: canonical framing and six-step verification.
//!   Hosts stop at [`verify_and_decode_envelope`]. Readers using
//!   [`decode_object_for_ref`] finish by deserializing the entity and calling
//!   [`DecodedObject::verify_required_refs`] or [`DecodedObject::verify_required_links`].
//! - [`Commit`], [`CommitParentRef`], [`CommitAuthor`], and [`HistoryIndex`]:
//!   schema-agnostic immutable commit history and opt-in blind archival index
//!   entities with namespaced layouts (ADRs 0013 and 0016).
//! - [`Schema`]: namespaced prefix framing.
//!   [`decode_head_target_object`] distinguishes a public commit
//!   from an access envelope by verified serialization and exact identity.
//! - [`public_collection::Reader`]: verify a public collection's policy chain,
//!   signed publication numbers and public commit ancestry without I/O.
//! - [`CollectionId`] and the draft [`PolicyFormatSpec`], [`PolicyRecord`],
//!   [`PolicyEndorsement`], [`SignedHead`], [`EquivocationProof`],
//!   [`ConcurrentHeadConflict`], [`PolicyEquivocationProof`], and
//!   [`GovernanceForkConflict`]: self-certifying living collection identifiers,
//!   two-tier governance policy chains, detached endorsements, bounded mutable
//!   heads, conflict/equivocation proofs, clock-free verifiers, order-
//!   independent conflict classifiers, and soft freshness evaluation (ADR 0013).
//! - [`ShardDescriptor`], [`ShardId`], and [`ManifestPage`]: bare-CID
//!   replication records outside the edition. [`build_shard`] constructs a
//!   deterministic paged Merkle manifest; [`verify_manifest`] checks its
//!   layout, ordering, and totals within [`ShardBounds`] (ADR 0014).
//! - [`recovery`]: optional draft systematic Reed-Solomon coding over a
//!   verified shard inventory. [`RecoveryRecord`] is external to shard identity.
//! - [`ObjectError`]: typed error hierarchy separating Step 1 serving-peer
//!   faults ([`ObjectError::CidMismatch`], [`ObjectError::RawObjectTooLarge`])
//!   from unverifiable CIDs and post-CID writer/codec/permission faults.

extern crate alloc;

pub mod access;
pub mod cid;
pub mod codec;
pub mod collection;
pub mod commit;
pub mod entity;
pub mod envelope;
pub mod error;
pub mod id;
pub mod pipeline;
pub mod public_collection;
pub mod recovery;
pub mod shard;
pub mod wire;

pub use access::{
    ACCESS_ENVELOPE_V1, AccessEnvelope, AccessSlot, ObjectKey, ObjectRef, validate_canonical_slots,
};
pub use cid::{
    CID_HEADER_LEN, Cid, CidVersion, HashAlgorithm, MAX_DIGEST_LEN, MIN_CID_WIRE_LEN,
    SHA256_DIGEST_LEN, SHA512_DIGEST_LEN,
};
pub use codec::{
    CompressionCodec, EncryptionCodec, PayloadCodecHeader, PayloadCodecVersion, SerializationCodec,
};
pub use collection::{
    COLLECTION_ID_HASH_DOMAIN, COLLECTION_ID_HEADER_LEN, COLLECTION_ID_TEXT_PREFIX,
    COLLECTION_RECORD_DOMAIN_MAGIC, COLLECTION_RECORD_HEADER_LEN, CollectionBoundKind,
    CollectionBounds, CollectionError, CollectionFaultAttribution, CollectionFormatField,
    CollectionId, CollectionIdVersion, CollectionKeyListField, CollectionRecordKind,
    ConcurrentHeadConflict, ConflictBounds, ConflictVersion, EncodedGenesisPolicy,
    EncodedPolicyRecord, EndorsementVersion, EquivocationProof, GENESIS_CID_FORMAT_WIRE_LEN,
    GENESIS_SALT_LEN, GenesisCidFormat, GovernanceForkConflict, GovernancePublicKey,
    GovernanceSignature, HEAD_HASH_HEADER_LEN, HeadConflictClassification, HeadFreshness, HeadHash,
    HeadOrdering, HeadPosition, HeadVersion, MIN_COLLECTION_ID_WIRE_LEN, MIN_CONFLICT_CANDIDATES,
    MIN_HEAD_HASH_WIRE_LEN, OPTIONAL_FIELD_ABSENT, OPTIONAL_FIELD_PRESENT,
    POLICY_ENDORSEMENT_SIGNING_DOMAIN, POLICY_RECORD_V1, PolicyAnchor, PolicyChainInput,
    PolicyChainStep, PolicyConflictClassification, PolicyEndorsement, PolicyEquivocationProof,
    PolicyFormatSpec, PolicyLinkage, PolicyRecord, PolicyRecordParams, PolicySchema,
    PolicySchemaMismatch, PublisherPublicKey, PublisherSignature, RetainedPolicyCandidate,
    SIGNED_HEAD_HASH_DOMAIN, SIGNED_HEAD_SIGNING_DOMAIN, STALE_HEAD_WARNING_BANNER, SignatureBytes,
    SignedHead, SignedHeadParams, ThresholdRole, UnsupportedFormatReason,
    VerifiedConcurrentHeadConflict, VerifiedEquivocationProof, VerifiedGovernanceForkConflict,
    VerifiedHeadCandidate, VerifiedPolicyCandidate, VerifiedPolicyChain, VerifiedPolicyEntry,
    VerifiedPolicyEquivocationProof, VerifiedSignedHead, canonicalize_governance_keys,
    canonicalize_governance_signatures, canonicalize_publisher_keys,
    canonicalize_publisher_signatures, classify_head_conflict, classify_head_conflict_incremental,
    classify_policy_conflict, classify_policy_conflict_incremental, compute_signed_head_hash,
    decode_concurrent_head_conflict, decode_equivocation_proof, decode_governance_fork_conflict,
    decode_policy_endorsement, decode_policy_equivocation_proof, decode_policy_format_spec,
    decode_policy_record_payload, decode_signed_head, encode_concurrent_head_conflict,
    encode_equivocation_proof, encode_genesis_policy_object, encode_governance_fork_conflict,
    encode_policy_endorsement, encode_policy_equivocation_proof, encode_policy_format_spec,
    encode_policy_record_payload, encode_signed_head, encode_signed_head_body,
    encode_signed_head_body_into, encode_successor_policy_object, evaluate_head_freshness,
    policy_endorsement_signing_transcript, signed_head_signing_transcript,
    verify_concurrent_head_conflict, verify_equivocation_proof, verify_governance_fork_conflict,
    verify_policy_chain, verify_policy_equivocation_proof, verify_signed_head,
};
pub use commit::{
    AuthorVerificationStatus, COMMIT_AUTHOR_TAG_ADVISORY_LABEL, COMMIT_AUTHOR_TAG_NONE,
    COMMIT_AUTHOR_TAG_SIGNED, COMMIT_PARENT_REF_TAG_BARE, COMMIT_PARENT_REF_TAG_KEYED, COMMIT_V1,
    COMMITTED_AT_ABSENT, COMMITTED_AT_PRESENT, Commit, CommitAuthor, CommitBounds, CommitParentRef,
    HISTORY_INDEX_PREV_ABSENT, HISTORY_INDEX_PREV_PRESENT, HISTORY_INDEX_V1, HeadTarget,
    HistoryIndex, MIN_COMMIT_PARENT_REF_LEN, NAMESPACED_COMMIT_AUTHOR_SIGNING_DOMAIN,
    PUBLIC_COMMIT_V1, PUBLIC_HISTORY_INDEX_V1, commit_author_signing_transcript, decode_commit,
    decode_commit_object, decode_commit_object_for_parent_ref, decode_commit_object_for_ref,
    decode_commit_parent_ref, decode_commit_parent_ref_prefix, decode_head_target_object,
    decode_history_index, decode_history_index_object, encode_commit, encode_commit_object,
    encode_commit_parent_ref, encode_commit_parent_ref_into, encode_history_index,
    encode_history_index_object, verify_commit_author_signature, verify_commit_codec,
    verify_commit_links, verify_history_index_codec, verify_history_index_links,
};
pub use entity::{CORE_NAMESPACE_UUID, DURABLE_CORE_NAMESPACE_UUID, Schema};
pub use envelope::{
    ENVELOPE_VERSION_LEN, EnvelopeVersion, MIN_LINK_COUNT_FRAMING_LEN, ObjectEnvelope,
    canonical_links_from_refs, canonicalize_links, validate_canonical_links,
};
pub use error::{
    BoundKind, CodecStage, FaultAttribution, LinkOrderViolation, ObjectBounds, ObjectError,
    UnsupportedCodecReason, UnsupportedSchema,
};
pub use id::{
    DRAFT_ID_MAX, DRAFT_ID_MIN, DURABLE_ID_MAX, DURABLE_ID_MIN, FormatPolicy, RESERVED_MAX,
    RESERVED_ZERO, is_draft_id, is_durable_id,
};
pub use pipeline::{
    DRAFT_AEAD_AUTH_TAG_LEN, DRAFT_AEAD_COMMIT_TAG_LEN, DRAFT_AEAD_NONCE_LEN, DRAFT_AEAD_OVERHEAD,
    DecodedObject, EncodedObject, WriteEncryption, compress_draft_v1,
    decode_access_envelope_object, decode_object, decode_object_for_ref,
    decode_object_with_serialization, decompress_draft_v1, decrypt_draft_aead_v1,
    encode_access_envelope_object, encode_object, encode_object_with_serialization,
    encrypt_draft_aead_v1, verify_and_decode_envelope,
};
pub use recovery::{
    DRAFT_MANIFEST_FRAMING, DRAFT_RECOVERY_VERSION, DRAFT_RS_GF256, EncodedRecovery,
    MAX_RECOVERY_CODED_BYTES, MAX_RECOVERY_FRAME_BYTES, MAX_RECOVERY_RECORD_BYTES,
    RECOVERY_DOMAIN_MAGIC, RecoveryError, RecoveryFaultAttribution, RecoveryInventory,
    RecoveryRecord, encode_recovery_record, verify_and_decode_recovery_record,
};
pub use shard::{
    BuiltManifest, BuiltShard, CanonicalTreePlan, DRAFT_MANIFEST_INTERNAL_PAGE_KIND,
    DRAFT_MANIFEST_LEAF_PAGE_KIND, DRAFT_SHARD_DESCRIPTOR_KIND, DRAFT_V1_INTERNAL_FANOUT,
    DRAFT_V1_LEAF_CAPACITY, DRAFT_V1_MAX_DESCRIPTOR_BYTES, DRAFT_V1_MAX_ENTRY_ROOTS,
    DRAFT_V1_MAX_MANIFEST_DEPTH, DRAFT_V1_MAX_MANIFEST_METADATA_BYTES,
    DRAFT_V1_MAX_MANIFEST_PAGE_BYTES, DRAFT_V1_MAX_MANIFEST_PAGES, DRAFT_V1_MAX_STOP_BOUNDARIES,
    EncodedManifestPage, FnManifestPageLookup, ManifestChildRef, ManifestEntry,
    ManifestInternalPage, ManifestLeafPage, ManifestPage, ManifestPageLookup, ManifestVerification,
    SHARD_DOMAIN_MAGIC, SHARD_RECORD_HEADER_LEN, ShardBoundKind, ShardBounds, ShardCidListField,
    ShardDescriptor, ShardDescriptorVersion, ShardError, ShardFaultAttribution, ShardFormat,
    ShardId, ShardLayout, ShardLayoutViolation, ShardOverflowField, ShardRecordKind,
    ShardSplitRule, ShardTotals, UnsupportedVersionReason, VerifiedManifest, build_manifest,
    build_manifest_with_layout, build_shard, build_shard_with_layout, canonical_tree_plan,
    canonicalize_manifest_entries, decode_manifest_page, decode_manifest_page_with_layout,
    decode_shard_descriptor, decode_shard_descriptor_with_layout, descriptor_encoded_len,
    encode_manifest_page, encode_manifest_page_with_layout, encode_shard_descriptor,
    encode_shard_descriptor_with_layout, manifest_page_encoded_len, split_bound, split_range,
    verify_and_decode_manifest_page, verify_and_decode_manifest_page_with_layout,
    verify_and_decode_shard_descriptor, verify_and_decode_shard_descriptor_with_layout,
    verify_manifest, verify_manifest_entry_bytes, verify_manifest_with_layout,
};
pub use wire::{
    MAX_UVARINT_LEN, OBJECT_REF_TAG_KEYED, OBJECT_REF_TAG_PUBLIC, ROSTER_ABSENT, ROSTER_PRESENT,
    decode_access_envelope, decode_envelope, decode_object_ref, decode_object_ref_prefix,
    decode_payload_codec_header, decode_public_ref_prefix, decode_uvarint, encode_access_envelope,
    encode_envelope, encode_envelope_with_policy, encode_object_ref, encode_object_ref_into,
    encode_uvarint, envelope_encoded_len, uvarint_encoded_len,
};

#[cfg(test)]
mod tests;
