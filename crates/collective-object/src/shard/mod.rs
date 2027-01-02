//! Pure `#![no_std]` + `alloc` bare-CID shard descriptors, canonical paged
//! Merkle manifests, and domain-separated host-layer wire codecs (ADR 0014).
//!
//! This module implements the format and verification contract of ADR 0014
//! strictly over bare [`crate::Cid`] values — zero `ObjectKey`, zero
//! `ObjectRef`, zero application entity schemas, zero edition roots, zero host
//! locations, zero redundancy parameters, and zero Bloom filters.
//!
//! **Non-durable draft warning:** [`ShardDescriptorVersion::DRAFT_V1`] (`0x81`)
//! and its record-kind tags (`0x81..=0x83`) live in the unstable draft
//! namespace (`0x80..=0xFE`), are rejected under
//! [`crate::FormatPolicy::DurableOnly`], and will never be promoted in place to
//! durable identifiers.

pub mod error;
pub mod manifest;
pub mod page;
pub mod types;
pub mod wire;

pub use error::{
    ShardBoundKind, ShardCidListField, ShardError, ShardFaultAttribution, ShardLayoutViolation,
    ShardOverflowField, UnsupportedVersionReason,
};
pub use manifest::{
    BuiltManifest, BuiltShard, EncodedManifestPage, FnManifestPageLookup, ManifestPageLookup,
    ManifestVerification, VerifiedManifest, build_manifest, build_manifest_with_layout,
    build_shard, build_shard_with_layout, canonical_tree_plan, canonicalize_manifest_entries,
    verify_manifest, verify_manifest_entry_bytes, verify_manifest_with_layout,
};
pub use page::{
    ManifestChildRef, ManifestEntry, ManifestInternalPage, ManifestLeafPage, ManifestPage,
};
pub use types::{
    CanonicalTreePlan, DRAFT_V1_INTERNAL_FANOUT, DRAFT_V1_LEAF_CAPACITY,
    DRAFT_V1_MAX_DESCRIPTOR_BYTES, DRAFT_V1_MAX_ENTRY_ROOTS, DRAFT_V1_MAX_MANIFEST_DEPTH,
    DRAFT_V1_MAX_MANIFEST_METADATA_BYTES, DRAFT_V1_MAX_MANIFEST_PAGE_BYTES,
    DRAFT_V1_MAX_MANIFEST_PAGES, DRAFT_V1_MAX_STOP_BOUNDARIES, ShardBounds, ShardDescriptor,
    ShardDescriptorVersion, ShardFormat, ShardId, ShardLayout, ShardRecordKind, ShardSplitRule,
    ShardTotals, split_bound, split_range,
};
pub use wire::{
    DRAFT_MANIFEST_INTERNAL_PAGE_KIND, DRAFT_MANIFEST_LEAF_PAGE_KIND, DRAFT_SHARD_DESCRIPTOR_KIND,
    SHARD_DOMAIN_MAGIC, SHARD_RECORD_HEADER_LEN, decode_manifest_page,
    decode_manifest_page_with_layout, decode_shard_descriptor, decode_shard_descriptor_with_layout,
    descriptor_encoded_len, encode_manifest_page, encode_manifest_page_with_layout,
    encode_shard_descriptor, encode_shard_descriptor_with_layout, manifest_page_encoded_len,
    verify_and_decode_manifest_page, verify_and_decode_manifest_page_with_layout,
    verify_and_decode_shard_descriptor, verify_and_decode_shard_descriptor_with_layout,
};

#[cfg(test)]
mod tests;
