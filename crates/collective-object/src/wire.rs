//! Explicit canonical binary wire encoders and decoders for `draft-object-v0`
//! and `draft-namespaced-access-envelope-v0` (ADRs 0003, 0004, 0009, 0010, 0016).
//!
//! Every stored byte sequence is defined explicitly by the byte-level
//! specifications in `spec/formats/` — never by derived serialization
//! traits or Rust struct layout. All parsers enforce strict
//! canonical rules (minimal unsigned LEB128 integers, definite lengths, sorted
//! unique links and slots, and zero trailing bytes) without ambient randomness,
//! clocks, or `std`.

use alloc::vec::Vec;

use crate::access::{ACCESS_ENVELOPE_V1, AccessEnvelope, AccessSlot, ObjectKey, ObjectRef};
use crate::cid::{Cid, MIN_CID_WIRE_LEN};
use crate::codec::PayloadCodecHeader;
use crate::entity::CoreFormat;
use crate::envelope::{ENVELOPE_VERSION_LEN, EnvelopeVersion, ObjectEnvelope};
use crate::error::{BoundKind, ObjectBounds, ObjectError};
use crate::id::FormatPolicy;

/// Maximum byte length of a canonical minimal unsigned LEB128 (`uvarint`)
/// encoding a 64-bit unsigned integer (`0..=u64::MAX`).
pub const MAX_UVARINT_LEN: usize = 10;

/// Canonical wire tag for [`ObjectRef::Public`] (zero key bytes follow).
pub const OBJECT_REF_TAG_PUBLIC: u8 = 0x00;

/// Canonical wire tag for [`ObjectRef::Keyed`] (`cid || uvarint(key_len) || key`).
pub const OBJECT_REF_TAG_KEYED: u8 = 0x01;

/// Unstable draft entity-type identifier for [`AccessEnvelope`] payloads
/// (`0x80..=0xFE` draft namespace).
pub const DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE: u8 = 0x81;

/// Unstable draft schema-version identifier for [`AccessEnvelope`] payloads
/// (`0x80..=0xFE` draft namespace).
pub const DRAFT_ACCESS_ENVELOPE_SCHEMA_VERSION: u8 = 0x81;

/// Canonical presence flag indicating an absent optional encrypted roster.
pub const ROSTER_ABSENT: u8 = 0x00;

/// Canonical presence flag indicating a present non-empty encrypted roster.
pub const ROSTER_PRESENT: u8 = 0x01;

/// Returns the canonical minimal `uvarint` byte length for `value` (`1..=10`).
#[must_use]
pub const fn uvarint_encoded_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

/// Appends the canonical minimal unsigned LEB128 (`uvarint`) encoding of
/// `value` to `out`.
pub fn encode_uvarint(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

/// Decodes a canonical minimal unsigned LEB128 (`uvarint`) from the start of
/// `bytes`, returning `(value, remaining)`.
///
/// Rejects truncated inputs, values overflowing `u64`, and non-canonical
/// overlong encodings (such as `[0x80, 0x00]` for `0`).
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`] on any syntactic or canonicality
/// violation.
pub fn decode_uvarint(bytes: &[u8]) -> Result<(u64, &[u8]), ObjectError> {
    let mut value: u64 = 0;
    for (index, &byte) in bytes.iter().enumerate() {
        if index >= MAX_UVARINT_LEN {
            return Err(ObjectError::MalformedEncoding {
                detail: "uvarint exceeds 10-byte u64 limit",
            });
        }
        if index == MAX_UVARINT_LEN - 1 && byte > 0x01 {
            return Err(ObjectError::MalformedEncoding {
                detail: "uvarint overflows u64",
            });
        }
        let low = u64::from(byte & 0x7F);
        let has_more = (byte & 0x80) != 0;
        if !has_more {
            if index > 0 && byte == 0x00 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "non-canonical overlong uvarint encoding",
                });
            }
            value |= low << (index * 7);
            return Ok((value, &bytes[index + 1..]));
        }
        value |= low << (index * 7);
    }
    Err(ObjectError::MalformedEncoding {
        detail: "truncated uvarint before terminating byte",
    })
}

/// Computes the exact `draft-object-v0` encoded byte length of an
/// [`ObjectEnvelope`], or `None` on `usize` overflow.
#[must_use]
pub fn envelope_encoded_len(envelope: &ObjectEnvelope) -> Option<usize> {
    envelope_parts_encoded_len(envelope.links(), envelope.payload_section().len())
}

pub(crate) fn envelope_prefix_encoded_len(links: &[Cid]) -> Option<usize> {
    let mut total = ENVELOPE_VERSION_LEN.checked_add(uvarint_encoded_len(links.len() as u64))?;
    for cid in links {
        total = total.checked_add(cid.as_canonical_bytes().len())?;
    }
    Some(total)
}

pub(crate) fn envelope_parts_encoded_len(
    links: &[Cid],
    payload_section_len: usize,
) -> Option<usize> {
    envelope_prefix_encoded_len(links)?.checked_add(payload_section_len)
}

pub(crate) fn append_envelope_prefix(version: EnvelopeVersion, links: &[Cid], out: &mut Vec<u8>) {
    out.push(version.as_u8());
    encode_uvarint(links.len() as u64, out);
    for cid in links {
        out.extend_from_slice(cid.as_canonical_bytes());
    }
}

/// Encodes a validated [`ObjectEnvelope`] into its canonical `draft-object-v0`
/// raw byte representation:
/// `envelope_version || uvarint(link_count) || links... || payload_section`.
#[must_use]
pub fn encode_envelope(envelope: &ObjectEnvelope) -> Vec<u8> {
    let cap = envelope_encoded_len(envelope).unwrap_or(0);
    let mut out = Vec::with_capacity(cap);
    append_envelope_prefix(envelope.version(), envelope.links(), &mut out);
    out.extend_from_slice(envelope.payload_section());
    out
}

/// Validates an [`ObjectEnvelope`] against `bounds` and `policy` using its
/// exact wire length and encodes it into canonical `draft-object-v0` raw bytes.
///
/// # Errors
///
/// Returns [`ObjectError::UnknownEnvelopeVersion`],
/// [`ObjectError::BoundsExceeded`], or [`ObjectError::UnsortedOrDuplicateLinks`]
/// if validation fails.
pub fn encode_envelope_with_policy(
    envelope: &ObjectEnvelope,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<Vec<u8>, ObjectError> {
    let encoded_len = envelope_encoded_len(envelope).ok_or(ObjectError::BoundsExceeded {
        kind: BoundKind::RawObjectBytes,
        actual: usize::MAX,
        limit: bounds.max_raw_object_bytes,
    })?;
    envelope.validate_with_encoded_len(encoded_len, bounds, policy)?;
    Ok(encode_envelope(envelope))
}

/// Parses and validates an [`ObjectEnvelope`] from `raw_bytes` (Step 2 of the
/// ADR 0009 pipeline; hosts stop here and treat `payload_section` as opaque).
///
/// This parser does not verify the object's [`Cid`]. For untrusted bytes, use
/// [`crate::verify_and_decode_envelope`] so the raw size limit and CID check
/// precede parsing and failures are attributed to the correct step.
///
/// Child [`Cid`] values inside `links` are parsed via self-delimiting CID
/// framing so unfamiliar child hash algorithms or CID versions are preserved,
/// sort-checked, and skipped cleanly without losing subsequent links.
///
/// # Errors
///
/// - [`ObjectError::MalformedEncoding`] if `raw_bytes` is empty, has a
///   truncated or non-canonical link count, or contains a malformed/truncated
///   child CID.
/// - [`ObjectError::UnknownEnvelopeVersion`] if `envelope_version` is
///   unsupported or disallowed under `policy` (never treated as empty links).
/// - [`ObjectError::BoundsExceeded`] if `raw_bytes.len()` exceeds
///   `bounds.max_raw_object_bytes` or `link_count` exceeds `bounds.max_links`.
/// - [`ObjectError::UnsortedOrDuplicateLinks`] if `links` is not strictly
///   sorted and duplicate-free in canonical byte order.
pub fn decode_envelope(
    raw_bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<ObjectEnvelope, ObjectError> {
    decode_envelope_with_offset(raw_bytes, bounds, policy).map(|(envelope, _)| envelope)
}

pub(crate) fn decode_envelope_with_offset(
    raw_bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<(ObjectEnvelope, usize), ObjectError> {
    if raw_bytes.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "object envelope is empty",
        });
    }
    let version = EnvelopeVersion::from_u8(raw_bytes[0]);
    if !version.is_supported() || (!policy.allows_draft() && version.is_draft()) {
        return Err(ObjectError::UnknownEnvelopeVersion { version });
    }
    if raw_bytes.len() > bounds.max_raw_object_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: raw_bytes.len(),
            limit: bounds.max_raw_object_bytes,
        });
    }

    let (link_count_u64, mut remaining) = decode_uvarint(&raw_bytes[1..])?;
    if link_count_u64 > bounds.max_links as u64 {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: usize::try_from(link_count_u64).unwrap_or(usize::MAX),
            limit: bounds.max_links,
        });
    }
    let link_count = link_count_u64 as usize;

    let safe_cap = link_count.min(remaining.len() / MIN_CID_WIRE_LEN);
    let mut links = Vec::with_capacity(safe_cap);
    for _ in 0..link_count {
        let (cid, rest) = Cid::decode_prefix(remaining)?;
        links.push(cid);
        remaining = rest;
    }

    let payload_section_offset = raw_bytes.len() - remaining.len();
    let envelope = ObjectEnvelope::new(version, links, remaining.to_vec())?;
    Ok((envelope, payload_section_offset))
}

/// Parses the fixed 4-byte [`PayloadCodecHeader`] prefix from an object's
/// opaque `payload_section`, returning `(header, payload_bytes)`.
///
/// Call [`PayloadCodecHeader::validate`] next to check stage support and
/// [`FormatPolicy`] (Step 3 of ADR 0009).
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`] if `payload_section` is shorter
/// than [`PayloadCodecHeader::WIRE_LEN`] (4 bytes).
pub fn decode_payload_codec_header(
    payload_section: &[u8],
) -> Result<(PayloadCodecHeader, &[u8]), ObjectError> {
    if payload_section.len() < PayloadCodecHeader::WIRE_LEN {
        return Err(ObjectError::MalformedEncoding {
            detail: "payload section shorter than 4-byte payload codec header",
        });
    }
    let header_bytes: [u8; PayloadCodecHeader::WIRE_LEN] = [
        payload_section[0],
        payload_section[1],
        payload_section[2],
        payload_section[3],
    ];
    let header = PayloadCodecHeader::from_bytes(header_bytes);
    Ok((header, &payload_section[PayloadCodecHeader::WIRE_LEN..]))
}

/// Appends the tagged canonical `draft-object-v0` binary encoding of an
/// [`ObjectRef`] to `out`:
/// - `Public { cid }`: `[0x00] || cid_bytes` (zero key bytes)
/// - `Keyed { cid, key }`: `[0x01] || cid_bytes || uvarint(key.len()) || key_bytes`
pub fn encode_object_ref_into(reference: &ObjectRef, out: &mut Vec<u8>) {
    match reference {
        ObjectRef::Public { cid } => {
            out.push(OBJECT_REF_TAG_PUBLIC);
            out.extend_from_slice(cid.as_canonical_bytes());
        }
        ObjectRef::Keyed { cid, key } => {
            out.push(OBJECT_REF_TAG_KEYED);
            out.extend_from_slice(cid.as_canonical_bytes());
            encode_uvarint(key.len() as u64, out);
            out.extend_from_slice(key.as_bytes());
        }
    }
}

/// Encodes an [`ObjectRef`] to its tagged canonical `draft-object-v0` byte
/// sequence.
#[must_use]
pub fn encode_object_ref(reference: &ObjectRef) -> Vec<u8> {
    let cap = match reference {
        ObjectRef::Public { cid } => 1 + cid.as_canonical_bytes().len(),
        ObjectRef::Keyed { cid, key } => {
            1 + cid.as_canonical_bytes().len() + uvarint_encoded_len(key.len() as u64) + key.len()
        }
    };
    let mut out = Vec::with_capacity(cap);
    encode_object_ref_into(reference, &mut out);
    out
}

/// Decodes one tagged canonical [`ObjectRef`] prefix from `bytes`, returning
/// `(reference, remaining)`.
///
/// # Errors
///
/// - [`ObjectError::MalformedEncoding`] on empty input, unknown tag, truncated
///   CID or key, non-canonical key length, or zero-length key.
/// - [`ObjectError::BoundsExceeded`] with [`BoundKind::KeyBytes`] if the
///   declared key length exceeds [`ObjectKey::MAX_LEN`].
pub fn decode_object_ref_prefix(bytes: &[u8]) -> Result<(ObjectRef, &[u8]), ObjectError> {
    let (&tag, rest) = bytes.split_first().ok_or(ObjectError::MalformedEncoding {
        detail: "ObjectRef encoding is empty",
    })?;
    match tag {
        OBJECT_REF_TAG_PUBLIC => {
            let (cid, remaining) = Cid::decode_prefix(rest)?;
            Ok((ObjectRef::public(cid), remaining))
        }
        OBJECT_REF_TAG_KEYED => {
            let (cid, rest) = Cid::decode_prefix(rest)?;
            let (key_len_u64, rest) = decode_uvarint(rest)?;
            if key_len_u64 == 0 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "object key must not be empty",
                });
            }
            if key_len_u64 > ObjectKey::MAX_LEN as u64 {
                return Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::KeyBytes,
                    actual: usize::try_from(key_len_u64).unwrap_or(usize::MAX),
                    limit: ObjectKey::MAX_LEN,
                });
            }
            let key_len = key_len_u64 as usize;
            if rest.len() < key_len {
                return Err(ObjectError::MalformedEncoding {
                    detail: "ObjectRef key bytes truncated before declared length",
                });
            }
            let key = ObjectKey::from_slice(&rest[..key_len])?;
            Ok((ObjectRef::keyed(cid, key), &rest[key_len..]))
        }
        _ => Err(ObjectError::MalformedEncoding {
            detail: "unknown ObjectRef tag byte",
        }),
    }
}

/// Decodes a standalone tagged canonical [`ObjectRef`], rejecting any trailing
/// bytes.
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`] or [`ObjectError::BoundsExceeded`].
pub fn decode_object_ref(bytes: &[u8]) -> Result<ObjectRef, ObjectError> {
    let (reference, remaining) = decode_object_ref_prefix(bytes)?;
    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after ObjectRef encoding",
        });
    }
    Ok(reference)
}

impl CoreFormat {
    // Plaintext envelopes, archive pages and policies carry no inline capabilities.
    pub(crate) fn append_keyless_ref(self, cid: &Cid, out: &mut Vec<u8>) {
        if self == Self::NamespacedV1 {
            out.push(OBJECT_REF_TAG_PUBLIC);
        }
        out.extend_from_slice(cid.as_canonical_bytes());
    }

    pub(crate) fn decode_keyless_ref(self, bytes: &[u8]) -> Result<(Cid, &[u8]), ObjectError> {
        match self {
            Self::Legacy => Cid::decode_prefix(bytes),
            Self::NamespacedV1 => match decode_object_ref_prefix(bytes)? {
                (ObjectRef::Public { cid }, rest) => Ok((cid, rest)),
                (ObjectRef::Keyed { .. }, _) => Err(ObjectError::KeyInPlaintext),
            },
        }
    }
}

/// Encode the canonical entity for [`AccessEnvelope::format`]. The target
/// binding is keyless; only a wrapped grant can supply a read capability.
#[must_use]
pub fn encode_access_envelope(envelope: &AccessEnvelope) -> Vec<u8> {
    let mut out = Vec::new();
    let format = envelope.format();
    match format {
        CoreFormat::Legacy => {
            out.push(DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE);
            out.push(DRAFT_ACCESS_ENVELOPE_SCHEMA_VERSION);
        }
        CoreFormat::NamespacedV1 => ACCESS_ENVELOPE_V1
            .encode_prefix(&mut out)
            .expect("valid access-envelope schema"),
    }
    format.append_keyless_ref(envelope.target_cid(), &mut out);

    encode_uvarint(envelope.slots().len() as u64, &mut out);
    for slot in envelope.slots() {
        encode_uvarint(slot.len() as u64, &mut out);
        out.extend_from_slice(slot.as_bytes());
    }

    encode_uvarint(envelope.subgroup_links().len() as u64, &mut out);
    for cid in envelope.subgroup_links() {
        format.append_keyless_ref(cid, &mut out);
    }

    match envelope.roster() {
        None => out.push(ROSTER_ABSENT),
        Some(roster) => {
            out.push(ROSTER_PRESENT);
            encode_uvarint(roster.len() as u64, &mut out);
            out.extend_from_slice(roster);
        }
    }

    out
}

/// Decodes and validates an [`AccessEnvelope`] entity from its canonical
/// `draft-object-v0` serialized entity bytes, enforcing `bounds`, `policy`,
/// canonical slot and subgroup ordering, unambiguous roster presence, and zero
/// trailing bytes.
///
/// # Errors
///
/// - [`ObjectError::BoundsExceeded`] with [`BoundKind::DecompressedBytes`] if
///   `bytes.len()` exceeds `bounds.max_decompressed_bytes` (checked before
///   parsing or allocating variable-length fields), or with
///   [`BoundKind::LinkCount`] if `subgroup_links` plus `target_cid` exceeds
///   `bounds.max_links`.
/// - [`ObjectError::MalformedEncoding`] on truncated input, trailing bytes,
///   unexpected/disallowed draft entity type or schema version, non-canonical
///   integers, empty/unsorted/duplicate slots, self-referencing
///   `subgroup_links`, invalid roster flag, or empty present roster.
/// - [`ObjectError::UnsortedOrDuplicateLinks`] if `subgroup_links` is not
///   strictly sorted and duplicate-free.
pub fn decode_access_envelope(
    bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<AccessEnvelope, ObjectError> {
    if bytes.len() > bounds.max_decompressed_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: bytes.len(),
            limit: bounds.max_decompressed_bytes,
        });
    }
    if bytes.len() < 2 {
        return Err(ObjectError::MalformedEncoding {
            detail: "AccessEnvelope payload shorter than entity type and schema version header",
        });
    }
    let entity_type = bytes[0];
    let schema_version = bytes[1];
    if entity_type != DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE {
        return Err(ObjectError::MalformedEncoding {
            detail: "unexpected AccessEnvelope entity type identifier",
        });
    }
    if schema_version != DRAFT_ACCESS_ENVELOPE_SCHEMA_VERSION {
        return Err(ObjectError::MalformedEncoding {
            detail: "unsupported AccessEnvelope schema version identifier",
        });
    }
    if !policy.allows_draft() {
        return Err(ObjectError::MalformedEncoding {
            detail: "draft AccessEnvelope entity rejected under durable format policy",
        });
    }

    decode_access_envelope_fields(CoreFormat::Legacy, &bytes[2..], bounds)
}

pub(crate) fn decode_access_envelope_fields(
    format: CoreFormat,
    fields: &[u8],
    bounds: &ObjectBounds,
) -> Result<AccessEnvelope, ObjectError> {
    let (target_cid, rest) = format.decode_keyless_ref(fields)?;

    let (slot_count_u64, mut remaining) = decode_uvarint(rest)?;
    // Each non-empty slot takes at least 2 bytes (1-byte length >= 1 plus >= 1 data byte).
    if slot_count_u64 > (remaining.len() / 2) as u64 {
        return Err(ObjectError::MalformedEncoding {
            detail: "declared AccessEnvelope slot count extends past end of input",
        });
    }
    let slot_count = slot_count_u64 as usize;
    let mut slots = Vec::with_capacity(slot_count);
    for _ in 0..slot_count {
        let (slot_len_u64, after_len) = decode_uvarint(remaining)?;
        if slot_len_u64 == 0 {
            return Err(ObjectError::MalformedEncoding {
                detail: "access envelope slot must not be empty",
            });
        }
        if slot_len_u64 > after_len.len() as u64 {
            return Err(ObjectError::MalformedEncoding {
                detail: "access envelope slot length extends past end of input",
            });
        }
        let slot_len = slot_len_u64 as usize;
        slots.push(AccessSlot::from_slice(&after_len[..slot_len])?);
        remaining = &after_len[slot_len..];
    }

    let (subgroup_count_u64, mut remaining) = decode_uvarint(remaining)?;
    // Visible links for an AccessEnvelope include target_cid plus all subgroup_links.
    if subgroup_count_u64 > bounds.max_links as u64 {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: usize::try_from(subgroup_count_u64).unwrap_or(usize::MAX),
            limit: bounds.max_links,
        });
    }
    let total_required_links =
        (subgroup_count_u64 as usize)
            .checked_add(1)
            .ok_or(ObjectError::BoundsExceeded {
                kind: BoundKind::LinkCount,
                actual: usize::MAX,
                limit: bounds.max_links,
            })?;
    if total_required_links > bounds.max_links {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: total_required_links,
            limit: bounds.max_links,
        });
    }
    let subgroup_count = subgroup_count_u64 as usize;
    let min_ref_len = MIN_CID_WIRE_LEN + usize::from(format == CoreFormat::NamespacedV1);
    let safe_subgroup_cap = subgroup_count.min(remaining.len() / min_ref_len);
    let mut subgroup_links = Vec::with_capacity(safe_subgroup_cap);
    for _ in 0..subgroup_count {
        let (cid, after_cid) = format.decode_keyless_ref(remaining)?;
        subgroup_links.push(cid);
        remaining = after_cid;
    }

    let (&roster_flag, remaining) =
        remaining
            .split_first()
            .ok_or(ObjectError::MalformedEncoding {
                detail: "truncated AccessEnvelope roster presence flag",
            })?;
    let (roster, remaining) = match roster_flag {
        ROSTER_ABSENT => (None, remaining),
        ROSTER_PRESENT => {
            let (roster_len_u64, after_len) = decode_uvarint(remaining)?;
            if roster_len_u64 == 0 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "access envelope encrypted roster must not be empty when present",
                });
            }
            if roster_len_u64 > after_len.len() as u64 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "access envelope roster length extends past end of input",
                });
            }
            let roster_len = roster_len_u64 as usize;
            (
                Some(after_len[..roster_len].to_vec()),
                &after_len[roster_len..],
            )
        }
        _ => {
            return Err(ObjectError::MalformedEncoding {
                detail: "invalid AccessEnvelope roster presence flag",
            });
        }
    };

    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after AccessEnvelope encoding",
        });
    }

    AccessEnvelope::new_with_format(format, target_cid, slots, subgroup_links, roster)
}
