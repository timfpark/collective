#![no_std]

//! Pure `#![no_std]` + `alloc` stored-object and access-control reference
//! contract for Collective.
//!
//! Governs the core immutable-edition data model across ADRs 0002, 0003, 0004,
//! 0007, 0009, and 0010:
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
//! - [`ObjectError`]: typed error hierarchy separating Step 1 serving-peer
//!   faults ([`ObjectError::CidMismatch`], [`ObjectError::RawObjectTooLarge`])
//!   from unverifiable CIDs and post-CID writer/codec/permission faults.

extern crate alloc;

pub mod access;
pub mod cid;
pub mod codec;
pub mod envelope;
pub mod error;
pub mod id;
pub mod pipeline;
pub mod shard;
pub mod wire;

pub use access::{AccessEnvelope, AccessSlot, ObjectKey, ObjectRef, validate_canonical_slots};
pub use cid::{
    CID_HEADER_LEN, Cid, CidVersion, HashAlgorithm, MAX_DIGEST_LEN, MIN_CID_WIRE_LEN,
    SHA256_DIGEST_LEN,
};
pub use codec::{
    CompressionCodec, EncryptionCodec, PayloadCodecHeader, PayloadCodecVersion, SerializationCodec,
};
pub use envelope::{
    ENVELOPE_VERSION_LEN, EnvelopeVersion, MIN_LINK_COUNT_FRAMING_LEN, ObjectEnvelope,
    canonical_links_from_refs, canonicalize_links, validate_canonical_links,
};
pub use error::{
    BoundKind, CodecStage, FaultAttribution, LinkOrderViolation, ObjectBounds, ObjectError,
    UnsupportedCodecReason,
};
pub use id::{
    DRAFT_ID_MAX, DRAFT_ID_MIN, DURABLE_ID_MAX, DURABLE_ID_MIN, FormatPolicy, RESERVED_MAX,
    RESERVED_ZERO, is_draft_id, is_durable_id,
};
pub use pipeline::{
    DRAFT_AEAD_AUTH_TAG_LEN, DRAFT_AEAD_COMMIT_TAG_LEN, DRAFT_AEAD_NONCE_LEN, DRAFT_AEAD_OVERHEAD,
    DecodedObject, EncodedObject, WriteEncryption, compress_draft_v1,
    decode_access_envelope_object, decode_object, decode_object_for_ref, decompress_draft_v1,
    decrypt_draft_aead_v1, encode_access_envelope_object, encode_object, encrypt_draft_aead_v1,
    verify_and_decode_envelope,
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
    ShardId, ShardLayout, ShardLayoutViolation, ShardOverflowField, ShardRecordKind, ShardTotals,
    UnsupportedVersionReason, VerifiedManifest, build_manifest, build_shard, canonical_tree_plan,
    canonicalize_manifest_entries, decode_manifest_page, decode_shard_descriptor,
    descriptor_encoded_len, encode_manifest_page, encode_shard_descriptor,
    manifest_page_encoded_len, split_bound, split_range, verify_and_decode_manifest_page,
    verify_and_decode_shard_descriptor, verify_manifest, verify_manifest_entry_bytes,
};
pub use wire::{
    DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE, DRAFT_ACCESS_ENVELOPE_SCHEMA_VERSION, MAX_UVARINT_LEN,
    OBJECT_REF_TAG_KEYED, OBJECT_REF_TAG_PUBLIC, ROSTER_ABSENT, ROSTER_PRESENT,
    decode_access_envelope, decode_envelope, decode_object_ref, decode_object_ref_prefix,
    decode_payload_codec_header, decode_uvarint, encode_access_envelope, encode_envelope,
    encode_envelope_with_policy, encode_object_ref, encode_object_ref_into, encode_uvarint,
    envelope_encoded_len, uvarint_encoded_len,
};

#[cfg(test)]
mod tests;
