//! Explicit domain-separated canonical binary wire encoders and decoders for
//! `draft-shard-v0` host-layer records (ADR 0004, ADR 0014).
//!
//! Every `draft-shard-v0` record begins with the 9-byte domain-separation
//! prefix `\x00COLSHARD` (`00 43 4f 4c 53 48 41 52 44`). Because byte `0` is
//! the permanently reserved `0x00` sentinel outside all edition
//! `ObjectEnvelope` versions (`0x01..=0xFE`), a shard descriptor or manifest
//! page can never parse as an edition object or vice versa.

use alloc::vec::Vec;

use crate::cid::{Cid, MIN_CID_WIRE_LEN};
use crate::id::{FormatPolicy, RESERVED_MAX, RESERVED_ZERO};
use crate::shard::error::{ShardBoundKind, ShardError, ShardLayoutViolation};
use crate::shard::page::{
    ManifestChildRef, ManifestEntry, ManifestInternalPage, ManifestLeafPage, ManifestPage,
};
use crate::shard::types::{
    ShardBounds, ShardDescriptor, ShardDescriptorVersion, ShardId, ShardLayout, ShardRecordKind,
    ShardTotals, map_cid_err, verify_cid_raw_bytes_within_limit,
};
use crate::wire::{decode_uvarint, encode_uvarint, uvarint_encoded_len};

/// Domain-separation prefix for all `draft-shard-v0` host-layer records.
///
/// Leading `0x00` is permanently outside all edition `ObjectEnvelope` versions.
pub const SHARD_DOMAIN_MAGIC: &[u8; 9] = b"\x00COLSHARD";

/// Fixed length in bytes of the common shard record header:
/// `SHARD_DOMAIN_MAGIC (9) || descriptor_version (1) || record_kind (1)`.
pub const SHARD_RECORD_HEADER_LEN: usize = SHARD_DOMAIN_MAGIC.len() + 2;

/// Draft `record_kind` byte for [`ShardDescriptor`] (`0x80..=0xFE` namespace).
pub const DRAFT_SHARD_DESCRIPTOR_KIND: u8 = 0x81;

/// Draft `record_kind` byte for [`ManifestPage::Leaf`] (`0x80..=0xFE` namespace).
pub const DRAFT_MANIFEST_LEAF_PAGE_KIND: u8 = 0x82;

/// Draft `record_kind` byte for [`ManifestPage::Internal`] (`0x80..=0xFE` namespace).
pub const DRAFT_MANIFEST_INTERNAL_PAGE_KIND: u8 = 0x83;

/// Computes the exact canonical `draft-shard-v0` byte length of a
/// [`ShardDescriptor`], or `None` on `usize` overflow.
#[must_use]
pub fn descriptor_encoded_len(descriptor: &ShardDescriptor) -> Option<usize> {
    let mut total = SHARD_RECORD_HEADER_LEN
        .checked_add(descriptor.manifest_root().as_canonical_bytes().len())?;
    total = total.checked_add(uvarint_encoded_len(descriptor.entry_roots().len() as u64))?;
    for cid in descriptor.entry_roots() {
        total = total.checked_add(cid.as_canonical_bytes().len())?;
    }
    total = total.checked_add(uvarint_encoded_len(
        descriptor.stop_boundaries().len() as u64
    ))?;
    for cid in descriptor.stop_boundaries() {
        total = total.checked_add(cid.as_canonical_bytes().len())?;
    }
    total = total.checked_add(uvarint_encoded_len(descriptor.total_objects()))?;
    total = total.checked_add(uvarint_encoded_len(descriptor.total_bytes()))?;
    Some(total)
}

/// Computes the exact canonical `draft-shard-v0` byte length of a
/// [`ManifestPage`], or `None` on `usize` overflow.
#[must_use]
pub fn manifest_page_encoded_len(page: &ManifestPage) -> Option<usize> {
    match page {
        ManifestPage::Leaf(leaf) => leaf_page_encoded_len(leaf),
        ManifestPage::Internal(internal) => internal_page_encoded_len(internal),
    }
}

fn leaf_page_encoded_len(leaf: &ManifestLeafPage) -> Option<usize> {
    leaf_entries_encoded_len(leaf.entries())
}

pub(crate) fn leaf_entries_encoded_len(entries: &[ManifestEntry]) -> Option<usize> {
    let mut total =
        SHARD_RECORD_HEADER_LEN.checked_add(uvarint_encoded_len(entries.len() as u64))?;
    for entry in entries {
        total = total.checked_add(entry.object_cid().as_canonical_bytes().len())?;
        total = total.checked_add(uvarint_encoded_len(entry.raw_byte_length()))?;
    }
    Some(total)
}

fn internal_page_encoded_len(internal: &ManifestInternalPage) -> Option<usize> {
    internal_children_encoded_len(internal.children())
}

pub(crate) fn internal_children_encoded_len(children: &[ManifestChildRef]) -> Option<usize> {
    let mut total = SHARD_RECORD_HEADER_LEN
        .checked_add(1)?
        .checked_add(uvarint_encoded_len(children.len() as u64))?;
    for child in children {
        total = total.checked_add(child.child_page_cid().as_canonical_bytes().len())?;
        total = total.checked_add(child.min_object_cid().as_canonical_bytes().len())?;
        total = total.checked_add(child.max_object_cid().as_canonical_bytes().len())?;
        total = total.checked_add(uvarint_encoded_len(child.subtree_object_count()))?;
        total = total.checked_add(uvarint_encoded_len(child.subtree_total_bytes()))?;
    }
    Some(total)
}

/// Encodes a validated [`ShardDescriptor`] into its canonical `draft-shard-v0`
/// raw byte representation.
///
/// Re-validates `bounds` and `policy` before encoding so durable callers can
/// never accidentally emit unstable draft descriptors.
///
/// # Errors
///
/// Returns [`ShardError`] if validation against `bounds` or `policy` fails.
pub fn encode_shard_descriptor(
    descriptor: &ShardDescriptor,
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<Vec<u8>, ShardError> {
    encode_shard_descriptor_with_layout(descriptor, bounds, policy, ShardLayout::DRAFT_V1)
}

/// Encode a simulator descriptor after checking the selected traversal caps.
pub fn encode_shard_descriptor_with_layout(
    descriptor: &ShardDescriptor,
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<Vec<u8>, ShardError> {
    descriptor.validate_with_layout(bounds, policy, layout)?;
    let cap = descriptor_encoded_len(descriptor).unwrap_or(0);
    let mut out = Vec::with_capacity(cap);
    out.extend_from_slice(SHARD_DOMAIN_MAGIC);
    out.push(descriptor.descriptor_version().as_u8());
    out.push(ShardRecordKind::ShardDescriptor.as_draft_u8());
    out.extend_from_slice(descriptor.manifest_root().as_canonical_bytes());

    encode_uvarint(descriptor.entry_roots().len() as u64, &mut out);
    for cid in descriptor.entry_roots() {
        out.extend_from_slice(cid.as_canonical_bytes());
    }

    encode_uvarint(descriptor.stop_boundaries().len() as u64, &mut out);
    for cid in descriptor.stop_boundaries() {
        out.extend_from_slice(cid.as_canonical_bytes());
    }

    encode_uvarint(descriptor.total_objects(), &mut out);
    encode_uvarint(descriptor.total_bytes(), &mut out);
    Ok(out)
}

/// Parses and validates a [`ShardDescriptor`] from its canonical
/// `draft-shard-v0` raw bytes (post-CID step).
///
/// For untrusted bytes from a peer, call [`verify_and_decode_shard_descriptor`]
/// so raw-byte `ShardId` verification runs first with peer fault attribution.
///
/// # Errors
///
/// - [`ShardError::UnsupportedDescriptorVersion`],
///   [`ShardError::UnsupportedCidVersion`],
///   [`ShardError::UnsupportedHashAlgorithm`] (`PolicyGap`).
/// - [`ShardError::MalformedEncoding`], [`ShardError::UnexpectedRecordKind`],
///   [`ShardError::EmptyEntryRoots`], [`ShardError::UnsortedOrDuplicateCids`],
///   [`ShardError::BoundaryOverlap`], [`ShardError::InvalidTotals`],
///   [`ShardError::BoundsExceeded`] (`Publisher`).
pub fn decode_shard_descriptor(
    raw_bytes: &[u8],
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<ShardDescriptor, ShardError> {
    decode_shard_descriptor_with_layout(raw_bytes, bounds, policy, ShardLayout::DRAFT_V1)
}

/// Simulator-only post-CID decoding with explicit manifest traversal rules.
pub fn decode_shard_descriptor_with_layout(
    raw_bytes: &[u8],
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<ShardDescriptor, ShardError> {
    if raw_bytes.len() > bounds.max_descriptor_bytes {
        return Err(ShardError::BoundsExceeded {
            kind: ShardBoundKind::DescriptorBytes,
            actual: raw_bytes.len() as u64,
            limit: bounds.max_descriptor_bytes as u64,
        });
    }

    let (version, kind, rest) = decode_record_header(raw_bytes, policy)?;
    if kind != ShardRecordKind::ShardDescriptor {
        return Err(ShardError::UnexpectedRecordKind {
            expected: "ShardDescriptor",
            actual: kind,
        });
    }

    let (manifest_root, rest) = Cid::decode_prefix(rest).map_err(map_cid_err)?;

    let (entry_root_count_u64, mut remaining) = decode_uvarint(rest).map_err(map_cid_err)?;
    if entry_root_count_u64 == 0 {
        return Err(ShardError::EmptyEntryRoots);
    }
    if entry_root_count_u64 > bounds.max_entry_roots as u64 {
        return Err(ShardError::BoundsExceeded {
            kind: ShardBoundKind::EntryRootCount,
            actual: entry_root_count_u64,
            limit: bounds.max_entry_roots as u64,
        });
    }
    let entry_root_count = entry_root_count_u64 as usize;
    let safe_entry_cap = entry_root_count.min(remaining.len() / MIN_CID_WIRE_LEN);
    let mut entry_roots = Vec::with_capacity(safe_entry_cap);
    for _ in 0..entry_root_count {
        let (cid, next) = Cid::decode_prefix(remaining).map_err(map_cid_err)?;
        entry_roots.push(cid);
        remaining = next;
    }

    let (stop_count_u64, mut remaining) = decode_uvarint(remaining).map_err(map_cid_err)?;
    if stop_count_u64 > bounds.max_stop_boundaries as u64 {
        return Err(ShardError::BoundsExceeded {
            kind: ShardBoundKind::StopBoundaryCount,
            actual: stop_count_u64,
            limit: bounds.max_stop_boundaries as u64,
        });
    }
    let stop_count = stop_count_u64 as usize;
    let safe_stop_cap = stop_count.min(remaining.len() / MIN_CID_WIRE_LEN);
    let mut stop_boundaries = Vec::with_capacity(safe_stop_cap);
    for _ in 0..stop_count {
        let (cid, next) = Cid::decode_prefix(remaining).map_err(map_cid_err)?;
        stop_boundaries.push(cid);
        remaining = next;
    }

    let (total_objects, remaining) = decode_uvarint(remaining).map_err(map_cid_err)?;
    let (total_bytes, remaining) = decode_uvarint(remaining).map_err(map_cid_err)?;
    if !remaining.is_empty() {
        return Err(ShardError::MalformedEncoding {
            detail: "trailing bytes after ShardDescriptor encoding",
        });
    }

    ShardDescriptor::new_with_layout(
        version,
        manifest_root,
        entry_roots,
        stop_boundaries,
        ShardTotals {
            total_objects,
            total_bytes,
        },
        bounds,
        policy,
        layout,
    )
}

/// Verifies `raw_bytes` against `expected_shard_id` before parsing and
/// validating the [`ShardDescriptor`] (ADR 0014 Step 1 -> Step 2).
///
/// # Errors
///
/// - `Peer` fault: [`ShardError::RawRecordTooLarge`], [`ShardError::IntegrityMismatch`].
/// - `PolicyGap`: [`ShardError::UnsupportedCidVersion`],
///   [`ShardError::UnsupportedHashAlgorithm`],
///   [`ShardError::UnsupportedDescriptorVersion`].
/// - `Publisher` fault: any post-CID encoding, ordering, disjointness, total,
///   or bound violation.
pub fn verify_and_decode_shard_descriptor(
    expected_shard_id: &ShardId,
    raw_bytes: &[u8],
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<ShardDescriptor, ShardError> {
    verify_and_decode_shard_descriptor_with_layout(
        expected_shard_id,
        raw_bytes,
        bounds,
        policy,
        ShardLayout::DRAFT_V1,
    )
}

/// Verifies exact descriptor bytes before applying a simulator-only layout.
pub fn verify_and_decode_shard_descriptor_with_layout(
    expected_shard_id: &ShardId,
    raw_bytes: &[u8],
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<ShardDescriptor, ShardError> {
    expected_shard_id.verify_raw_bytes_within_bounds(raw_bytes, bounds, policy)?;
    decode_shard_descriptor_with_layout(raw_bytes, bounds, policy, layout)
}

/// Encodes a validated [`ManifestPage`] into its canonical `draft-shard-v0`
/// raw byte representation, revalidating all bound- and policy-dependent page
/// invariants against `bounds` and `policy` before encoding.
///
/// # Errors
///
/// Returns [`ShardError`] if version policy, entry/depth/subtree bounds, or
/// page byte bounds fail under `bounds`/`policy`.
pub fn encode_manifest_page(
    page: &ManifestPage,
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<Vec<u8>, ShardError> {
    encode_manifest_page_with_layout(page, bounds, policy, ShardLayout::DRAFT_V1)
}

/// Encode a simulator page after checking its explicit layout and byte caps.
pub fn encode_manifest_page_with_layout(
    page: &ManifestPage,
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<Vec<u8>, ShardError> {
    page.validate_with_layout(bounds, policy, layout)?;
    let encoded_len = manifest_page_encoded_len(page).ok_or(ShardError::BoundsExceeded {
        kind: ShardBoundKind::ManifestPageBytes,
        actual: u64::MAX,
        limit: bounds.max_manifest_page_bytes as u64,
    })?;

    let mut out = Vec::with_capacity(encoded_len);
    out.extend_from_slice(SHARD_DOMAIN_MAGIC);
    out.push(page.descriptor_version().as_u8());
    out.push(page.record_kind().as_draft_u8());

    match page {
        ManifestPage::Leaf(leaf) => {
            encode_uvarint(leaf.entries().len() as u64, &mut out);
            for entry in leaf.entries() {
                out.extend_from_slice(entry.object_cid().as_canonical_bytes());
                encode_uvarint(entry.raw_byte_length(), &mut out);
            }
        }
        ManifestPage::Internal(internal) => {
            out.push(internal.tree_level());
            encode_uvarint(internal.children().len() as u64, &mut out);
            for child in internal.children() {
                out.extend_from_slice(child.child_page_cid().as_canonical_bytes());
                out.extend_from_slice(child.min_object_cid().as_canonical_bytes());
                out.extend_from_slice(child.max_object_cid().as_canonical_bytes());
                encode_uvarint(child.subtree_object_count(), &mut out);
                encode_uvarint(child.subtree_total_bytes(), &mut out);
            }
        }
    }

    Ok(out)
}

/// Parses and validates a [`ManifestPage`] (leaf or internal) from canonical
/// `draft-shard-v0` raw bytes (post-CID step).
///
/// For untrusted bytes from a peer, call [`verify_and_decode_manifest_page`]
/// so raw-byte page CID verification runs first.
///
/// # Errors
///
/// Returns [`ShardError`] classifying policy gaps vs publisher violations.
pub fn decode_manifest_page(
    raw_bytes: &[u8],
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<ManifestPage, ShardError> {
    decode_manifest_page_with_layout(raw_bytes, bounds, policy, ShardLayout::DRAFT_V1)
}

/// Simulator-only post-CID decoding with explicit leaf and internal capacities.
pub fn decode_manifest_page_with_layout(
    raw_bytes: &[u8],
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<ManifestPage, ShardError> {
    if raw_bytes.len() > bounds.max_manifest_page_bytes {
        return Err(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageBytes,
            actual: raw_bytes.len() as u64,
            limit: bounds.max_manifest_page_bytes as u64,
        });
    }

    let (version, kind, rest) = decode_record_header(raw_bytes, policy)?;
    layout.validate()?;

    match kind {
        ShardRecordKind::ShardDescriptor => Err(ShardError::UnexpectedRecordKind {
            expected: "ManifestPage",
            actual: kind,
        }),
        ShardRecordKind::ManifestLeafPage => {
            let (entry_count_u64, mut remaining) = decode_uvarint(rest).map_err(map_cid_err)?;
            if entry_count_u64 == 0 {
                return Err(ShardError::NonCanonicalLayout {
                    violation: ShardLayoutViolation::EmptyPage,
                });
            }
            if entry_count_u64 > layout.leaf_capacity as u64 {
                return Err(ShardError::NonCanonicalLayout {
                    violation: ShardLayoutViolation::LeafExceedsCapacity {
                        actual: usize::try_from(entry_count_u64).unwrap_or(usize::MAX),
                        limit: layout.leaf_capacity,
                    },
                });
            }
            let entry_count = entry_count_u64 as usize;
            let safe_cap = entry_count.min(remaining.len() / (MIN_CID_WIRE_LEN + 1));
            let mut entries = Vec::with_capacity(safe_cap);
            for _ in 0..entry_count {
                let (object_cid, after_cid) = Cid::decode_prefix(remaining).map_err(map_cid_err)?;
                let (raw_byte_length, next) = decode_uvarint(after_cid).map_err(map_cid_err)?;
                entries.push(ManifestEntry::new(object_cid, raw_byte_length)?);
                remaining = next;
            }
            if !remaining.is_empty() {
                return Err(ShardError::MalformedEncoding {
                    detail: "trailing bytes after ManifestLeafPage encoding",
                });
            }
            ManifestLeafPage::new_with_layout(version, entries, bounds, policy, layout)
                .map(ManifestPage::Leaf)
        }
        ShardRecordKind::ManifestInternalPage => {
            let (&tree_level, after_level) =
                rest.split_first().ok_or(ShardError::MalformedEncoding {
                    detail: "ManifestInternalPage truncated before tree_level",
                })?;
            if tree_level == 0 {
                return Err(ShardError::NonCanonicalLayout {
                    violation: ShardLayoutViolation::UnexpectedTreeLevel {
                        expected: 1,
                        actual: 0,
                    },
                });
            }
            if tree_level > bounds.max_manifest_depth {
                return Err(ShardError::BoundsExceeded {
                    kind: ShardBoundKind::ManifestDepth,
                    actual: u64::from(tree_level),
                    limit: u64::from(bounds.max_manifest_depth),
                });
            }

            let (child_count_u64, mut remaining) =
                decode_uvarint(after_level).map_err(map_cid_err)?;
            if child_count_u64 == 0 {
                return Err(ShardError::NonCanonicalLayout {
                    violation: ShardLayoutViolation::EmptyPage,
                });
            }
            if child_count_u64 == 1 {
                return Err(ShardError::NonCanonicalLayout {
                    violation: ShardLayoutViolation::UnaryInternalPage,
                });
            }
            if child_count_u64 > layout.internal_fanout as u64 {
                return Err(ShardError::NonCanonicalLayout {
                    violation: ShardLayoutViolation::FanoutExceedsCapacity {
                        actual: usize::try_from(child_count_u64).unwrap_or(usize::MAX),
                        limit: layout.internal_fanout,
                    },
                });
            }
            let child_count = child_count_u64 as usize;
            let safe_cap = child_count.min(remaining.len() / (3 * MIN_CID_WIRE_LEN + 2));
            let mut children = Vec::with_capacity(safe_cap);
            for idx in 0..child_count {
                let (child_page_cid, after_page) =
                    Cid::decode_prefix(remaining).map_err(map_cid_err)?;
                let (min_object_cid, after_min) =
                    Cid::decode_prefix(after_page).map_err(map_cid_err)?;
                let (max_object_cid, after_max) =
                    Cid::decode_prefix(after_min).map_err(map_cid_err)?;
                let (subtree_object_count, after_objs) =
                    decode_uvarint(after_max).map_err(map_cid_err)?;
                let (subtree_total_bytes, next) =
                    decode_uvarint(after_objs).map_err(map_cid_err)?;
                let child = ManifestChildRef::new_at_index(
                    child_page_cid,
                    min_object_cid,
                    max_object_cid,
                    subtree_object_count,
                    subtree_total_bytes,
                    bounds.max_raw_object_bytes,
                    idx,
                )?;
                children.push(child);
                remaining = next;
            }
            if !remaining.is_empty() {
                return Err(ShardError::MalformedEncoding {
                    detail: "trailing bytes after ManifestInternalPage encoding",
                });
            }
            ManifestInternalPage::new_with_layout(
                version, tree_level, children, bounds, policy, layout,
            )
            .map(ManifestPage::Internal)
        }
    }
}

/// Verifies `raw_bytes` against `expected_page_cid` before parsing and
/// validating the [`ManifestPage`].
///
/// # Errors
///
/// - `Peer` fault: [`ShardError::RawRecordTooLarge`], [`ShardError::IntegrityMismatch`].
/// - `PolicyGap`: [`ShardError::UnsupportedCidVersion`],
///   [`ShardError::UnsupportedHashAlgorithm`],
///   [`ShardError::UnsupportedDescriptorVersion`].
/// - `Publisher` fault: any post-CID encoding, layout, ordering, key-range,
///   overflow, or bound violation.
pub fn verify_and_decode_manifest_page(
    expected_page_cid: &Cid,
    raw_bytes: &[u8],
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<ManifestPage, ShardError> {
    verify_and_decode_manifest_page_with_layout(
        expected_page_cid,
        raw_bytes,
        bounds,
        policy,
        ShardLayout::DRAFT_V1,
    )
}

/// Verifies exact page bytes before applying simulator-only page capacities.
pub fn verify_and_decode_manifest_page_with_layout(
    expected_page_cid: &Cid,
    raw_bytes: &[u8],
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<ManifestPage, ShardError> {
    verify_cid_raw_bytes_within_limit(
        expected_page_cid,
        raw_bytes,
        bounds.max_manifest_page_bytes,
        ShardBoundKind::ManifestPageBytes,
        policy,
    )?;
    decode_manifest_page_with_layout(raw_bytes, bounds, policy, layout)
}

/// Parses the 11-byte domain-separated shard header without validating
/// standalone version support under `policy`.
///
/// Rejects truncated headers, bad domain magic, and reserved sentinel version
/// bytes (`0x00` / `0xFF`) as [`ShardError::MalformedEncoding`] (`Publisher`).
fn parse_raw_record_header(
    raw_bytes: &[u8],
) -> Result<(ShardDescriptorVersion, u8, &[u8]), ShardError> {
    if raw_bytes.len() < SHARD_RECORD_HEADER_LEN {
        return Err(ShardError::MalformedEncoding {
            detail: "shard record shorter than 11-byte domain header",
        });
    }
    if &raw_bytes[..SHARD_DOMAIN_MAGIC.len()] != SHARD_DOMAIN_MAGIC {
        return Err(ShardError::MalformedEncoding {
            detail: "invalid shard record domain-separation prefix",
        });
    }
    let raw_version = raw_bytes[SHARD_DOMAIN_MAGIC.len()];
    if raw_version == RESERVED_ZERO || raw_version == RESERVED_MAX {
        return Err(ShardError::MalformedEncoding {
            detail: "shard descriptor_version uses reserved sentinel byte",
        });
    }
    let version = ShardDescriptorVersion::from_u8(raw_version);
    let raw_kind = raw_bytes[SHARD_DOMAIN_MAGIC.len() + 1];
    Ok((version, raw_kind, &raw_bytes[SHARD_RECORD_HEADER_LEN..]))
}

pub(crate) fn decode_record_header(
    raw_bytes: &[u8],
    policy: FormatPolicy,
) -> Result<(ShardDescriptorVersion, ShardRecordKind, &[u8]), ShardError> {
    let (version, raw_kind, rest) = parse_raw_record_header(raw_bytes)?;
    version.validate(policy)?;

    let kind = ShardRecordKind::from_draft_u8(raw_kind).ok_or(ShardError::MalformedEncoding {
        detail: "invalid shard record kind byte",
    })?;
    Ok((version, kind, rest))
}

/// Decodes a manifest page header under an already-validated owning
/// `expected_version`.
///
/// Enforces `page_version == expected_version` after CID verification and
/// before interpreting `record_kind` or the page body, attributing version
/// disagreement beneath a known descriptor to [`ShardError::NonCanonicalLayout`]
/// (`Publisher`) rather than `PolicyGap`.
pub(crate) fn decode_record_header_for_version(
    raw_bytes: &[u8],
    expected_version: ShardDescriptorVersion,
    policy: FormatPolicy,
) -> Result<(ShardRecordKind, &[u8]), ShardError> {
    let (version, raw_kind, rest) = parse_raw_record_header(raw_bytes)?;
    if version != expected_version {
        return Err(ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::DescriptorVersionMismatch {
                expected: expected_version,
                actual: version,
            },
        });
    }
    version.validate(policy)?;

    let kind = ShardRecordKind::from_draft_u8(raw_kind).ok_or(ShardError::MalformedEncoding {
        detail: "invalid shard record kind byte",
    })?;
    Ok((kind, rest))
}
