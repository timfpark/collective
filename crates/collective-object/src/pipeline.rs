//! Six-step object verification/decoding pipeline and Stage 1 draft codec
//! stages (ADR 0003, ADR 0004, ADR 0009, ADR 0010).
//!
//! Enforces the strict ADR 0009 read order and fault attribution:
//!
//! 1. **CID verification** over exact raw received bytes within
//!    `bounds.max_raw_object_bytes` (peer fault on mismatch/oversize,
//!    unverifiable on unsupported CID version or hash algorithm).
//! 2. **Object envelope parse** (hosts stop here; post-CID writer fault on
//!    unknown version, malformed framing, bound violations, or non-canonical
//!    links).
//! 3. **Payload codec check** (`payload_codec_version`, `serialization`,
//!    `compression`, `encryption` validated under `FormatPolicy` before any
//!    permission or key check).
//! 4. **Permission & key-committing AEAD decryption** enforcing ADR 0010
//!    reference/codec agreement and binding the contiguous canonical unencrypted
//!    prefix `envelope_version || link_count || links || payload_codec` as
//!    associated data.
//! 5. **Bounded decompression** enforcing `bounds.max_decompressed_bytes` before
//!    allocating full output buffers.
//! 6. **Entity payload return & link cross-check** confirming required child
//!    CIDs / [`ObjectRef`]s agree with visible envelope `links`.
//!
//! **Non-durable warning:** [`EncryptionCodec::DRAFT_AEAD_V1`] and
//! [`CompressionCodec::DRAFT_V1`] live strictly in the unstable draft namespace
//! (`0x80..=0xFE`), are rejected by [`FormatPolicy::DurableOnly`], and exist
//! solely for Stage 1–2 deterministic simulation until audited Step 3 formats
//! freeze under durable identifiers.

use alloc::borrow::Cow;
use alloc::vec::Vec;
use core::fmt;

use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use zeroize::Zeroize;

use crate::access::{ACCESS_ENVELOPE_V1, AccessEnvelope, ObjectKey, ObjectRef};
use crate::cid::{Cid, CidVersion, HashAlgorithm};
use crate::codec::{
    CompressionCodec, EncryptionCodec, PayloadCodecHeader, PayloadCodecVersion, SerializationCodec,
};
use crate::entity::CoreFormat;
use crate::envelope::{EnvelopeVersion, ObjectEnvelope, validate_canonical_links};
use crate::error::{BoundKind, CodecStage, ObjectBounds, ObjectError, UnsupportedCodecReason};
use crate::id::FormatPolicy;
use crate::wire::{
    append_envelope_prefix, decode_access_envelope, decode_access_envelope_fields,
    decode_envelope_with_offset, decode_payload_codec_header, decode_uvarint,
    encode_access_envelope, encode_uvarint, envelope_prefix_encoded_len, uvarint_encoded_len,
};

/// Nonce length in bytes for the Stage 1 draft stand-in AEAD (`DRAFT_AEAD_V1`).
pub const DRAFT_AEAD_NONCE_LEN: usize = 16;

/// Key-commitment tag length in bytes for `DRAFT_AEAD_V1`.
pub const DRAFT_AEAD_COMMIT_TAG_LEN: usize = 32;

/// Authentication tag length in bytes for `DRAFT_AEAD_V1`.
pub const DRAFT_AEAD_AUTH_TAG_LEN: usize = 32;

/// Total framing overhead in bytes for `DRAFT_AEAD_V1`:
/// `nonce (16) + commitment_tag (32) + auth_tag (32) = 80`.
pub const DRAFT_AEAD_OVERHEAD: usize =
    DRAFT_AEAD_NONCE_LEN + DRAFT_AEAD_COMMIT_TAG_LEN + DRAFT_AEAD_AUTH_TAG_LEN;

const DRAFT_AEAD_COMMIT_DOMAIN: &[u8] = b"collective-draft-aead-v1-commit\x00";
const DRAFT_AEAD_STREAM_DOMAIN: &[u8] = b"collective-draft-aead-v1-stream\x00";
const DRAFT_AEAD_MAC_DOMAIN: &[u8] = b"collective-draft-aead-v1-mac\x00";

const MAX_RLE_LITERAL_RUN: usize = 128;
const MAX_RLE_REPEAT_RUN: usize = 129;
const MAX_INITIAL_DECOMPRESS_ALLOC: usize = 64 * 1024;

/// Write-side encryption configuration for [`encode_object`] (ADR 0009, ADR 0010).
///
/// All writer randomness (keys and nonces) is supplied explicitly by the caller;
/// `collective-object` never reads ambient OS entropy.
#[derive(Clone, Copy, Debug)]
pub enum WriteEncryption<'a> {
    /// Store payload unencrypted (`EncryptionCodec::NONE`).
    None,
    /// Encrypt payload with the non-durable Stage 1 placeholder key-committing
    /// AEAD (`EncryptionCodec::DRAFT_AEAD_V1`) using an explicitly injected key
    /// and nonce.
    DraftAeadV1 {
        key: &'a ObjectKey,
        nonce: [u8; DRAFT_AEAD_NONCE_LEN],
    },
}

/// An encoded immutable stored object pairing its raw-byte [`Cid`] with its
/// exact canonical stored bytes.
///
/// Holds only a bare [`Cid`] (never an [`ObjectKey`]), so it can cross safely
/// into host storage and transport layers (ADR 0003, ADR 0010).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedObject {
    cid: Cid,
    raw_bytes: Vec<u8>,
}

impl EncodedObject {
    /// Returns the content identifier computed over [`Self::raw_bytes`].
    #[must_use]
    pub const fn cid(&self) -> &Cid {
        &self.cid
    }

    /// Returns the exact canonical raw stored object bytes.
    #[must_use]
    pub fn raw_bytes(&self) -> &[u8] {
        &self.raw_bytes
    }

    /// Builds an [`ObjectRef::Public`] referencing this object's bare [`Cid`].
    #[must_use]
    pub fn public_ref(&self) -> ObjectRef {
        ObjectRef::public(self.cid.clone())
    }

    /// Consumes this encoded object and returns `(cid, raw_bytes)`.
    #[must_use]
    pub fn into_parts(self) -> (Cid, Vec<u8>) {
        (self.cid, self.raw_bytes)
    }
}

/// Verified, decrypted, and decompressed output of Steps 1–5 of the ADR 0009
/// decoding pipeline, ready for Step 6 entity deserialization and link
/// cross-checking.
///
/// Its [`fmt::Debug`] implementation redacts both decrypted `entity_bytes`
/// (which may contain serialized [`ObjectRef::Keyed`] child decryption keys per
/// ADR 0010) and the envelope's opaque `payload_section`, reporting only safe
/// metadata and byte lengths.
#[derive(Clone, PartialEq, Eq)]
pub struct DecodedObject {
    envelope: ObjectEnvelope,
    codec_header: PayloadCodecHeader,
    entity_bytes: Vec<u8>,
}

impl fmt::Debug for DecodedObject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DecodedObject")
            .field("envelope_version", &self.envelope.version())
            .field("links", &self.envelope.links())
            .field(
                "payload_section_len",
                &self.envelope.payload_section().len(),
            )
            .field("codec_header", &self.codec_header)
            .field("entity_bytes_len", &self.entity_bytes.len())
            .finish()
    }
}

impl DecodedObject {
    pub(crate) const fn from_parts(
        envelope: ObjectEnvelope,
        codec_header: PayloadCodecHeader,
        entity_bytes: Vec<u8>,
    ) -> Self {
        Self {
            envelope,
            codec_header,
            entity_bytes,
        }
    }

    /// Returns the verified host-readable [`ObjectEnvelope`].
    #[must_use]
    pub const fn envelope(&self) -> &ObjectEnvelope {
        &self.envelope
    }

    /// Returns the verified canonical visible child [`Cid`] links.
    #[must_use]
    pub fn links(&self) -> &[Cid] {
        self.envelope.links()
    }

    /// Returns the validated [`PayloadCodecHeader`].
    #[must_use]
    pub const fn codec_header(&self) -> PayloadCodecHeader {
        self.codec_header
    }

    /// Returns the decoded serialized application entity bytes (ready for
    /// Step 6 schema deserialization).
    #[must_use]
    pub fn entity_bytes(&self) -> &[u8] {
        &self.entity_bytes
    }

    /// Runs Step 6 of ADR 0009: verifies that visible `links` match the exact
    /// set of required child CIDs declared by the decoded application entity.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::LinkMismatch`] listing any missing or extra CIDs
    /// in canonical sorted order.
    pub fn verify_required_links<'a>(
        &self,
        required_cids: impl IntoIterator<Item = &'a Cid>,
    ) -> Result<(), ObjectError> {
        self.envelope.verify_required_links(required_cids)
    }

    /// Runs Step 6 of ADR 0009 / ADR 0010: verifies that visible `links` match
    /// the bare CIDs of all required [`ObjectRef`] child references inside the
    /// decoded application entity.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::LinkMismatch`] listing any missing or extra CIDs.
    pub fn verify_required_refs<'a>(
        &self,
        required_refs: impl IntoIterator<Item = &'a ObjectRef>,
    ) -> Result<(), ObjectError> {
        self.envelope.verify_required_refs(required_refs)
    }

    /// Consumes this decoded object and returns only the serialized entity bytes.
    #[must_use]
    pub fn into_entity_bytes(self) -> Vec<u8> {
        self.entity_bytes
    }

    /// Consumes this decoded object and returns
    /// `(envelope, codec_header, entity_bytes)`.
    #[must_use]
    pub fn into_parts(self) -> (ObjectEnvelope, PayloadCodecHeader, Vec<u8>) {
        (self.envelope, self.codec_header, self.entity_bytes)
    }
}

/// Executes Steps 1–2 of the ADR 0009 pipeline for hosts: verifies `raw_bytes`
/// against `expected_cid` within `bounds.max_raw_object_bytes`, then parses
/// and validates the host-readable [`ObjectEnvelope`] without inspecting the
/// opaque `payload_section`.
///
/// # Errors
///
/// - Step 1 peer faults: [`ObjectError::RawObjectTooLarge`],
///   [`ObjectError::CidMismatch`].
/// - Step 1 unverifiable CID: [`ObjectError::UnsupportedCidVersion`],
///   [`ObjectError::UnsupportedHashAlgorithm`].
/// - Step 2 post-CID writer faults: [`ObjectError::UnknownEnvelopeVersion`],
///   [`ObjectError::MalformedEncoding`], [`ObjectError::BoundsExceeded`],
///   [`ObjectError::UnsortedOrDuplicateLinks`].
pub fn verify_and_decode_envelope(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<ObjectEnvelope, ObjectError> {
    expected_cid.verify_raw_bytes_within_bounds(raw_bytes, bounds, policy)?;
    decode_envelope_with_offset(raw_bytes, bounds, policy).map(|(envelope, _)| envelope)
}

/// Encodes an immutable stored object following ADR 0009's write pipeline
/// (`compress -> encrypt -> object envelope -> raw-byte CID`) with the original
/// [`SerializationCodec::DRAFT_CANONICAL_V1`] layout.
///
/// `links` must already be canonically sorted and duplicate-free (use
/// [`crate::canonicalize_links`] or [`crate::canonical_links_from_refs`]);
/// non-canonical lists are rejected rather than silently repaired.
///
/// # Errors
///
/// Returns [`ObjectError::UnsupportedCidVersion`],
/// [`ObjectError::UnknownEnvelopeVersion`], [`ObjectError::UnsupportedCodec`],
/// [`ObjectError::UnsortedOrDuplicateLinks`], or [`ObjectError::BoundsExceeded`].
pub fn encode_object(
    links: &[Cid],
    entity_bytes: &[u8],
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    encode_object_with_serialization(
        links,
        entity_bytes,
        SerializationCodec::DRAFT_CANONICAL_V1,
        compression,
        encryption,
        bounds,
        policy,
    )
}

/// Like [`encode_object`], but declares the caller's serialization in the
/// codec header before encryption and CID computation. The caller owns the
/// entity layout and supplies its canonical bytes and required links.
pub fn encode_object_with_serialization(
    links: &[Cid],
    entity_bytes: &[u8],
    serialization: SerializationCodec,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    if !policy.allows_draft() {
        return Err(ObjectError::UnsupportedCidVersion {
            version: CidVersion::DRAFT_V1,
        });
    }

    let encryption_codec = match encryption {
        WriteEncryption::None => EncryptionCodec::NONE,
        WriteEncryption::DraftAeadV1 { .. } => EncryptionCodec::DRAFT_AEAD_V1,
    };
    let codec_header = PayloadCodecHeader::new_with_policy(
        PayloadCodecVersion::DRAFT_V1,
        serialization,
        compression,
        encryption_codec,
        policy,
    )?;

    if links.len() > bounds.max_links {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: links.len(),
            limit: bounds.max_links,
        });
    }
    validate_canonical_links(links)?;

    if entity_bytes.len() > bounds.max_decompressed_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: entity_bytes.len(),
            limit: bounds.max_decompressed_bytes,
        });
    }

    let compressed: Cow<'_, [u8]> = match compression {
        CompressionCodec::NONE => Cow::Borrowed(entity_bytes),
        CompressionCodec::DRAFT_V1 => Cow::Owned(compress_draft_v1(entity_bytes)),
        other => {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Compression,
                id: other.as_u8(),
                reason: UnsupportedCodecReason::Unknown,
            });
        }
    };

    let env_prefix_len = envelope_prefix_encoded_len(links).ok_or(ObjectError::BoundsExceeded {
        kind: BoundKind::RawObjectBytes,
        actual: usize::MAX,
        limit: bounds.max_raw_object_bytes,
    })?;
    let ad_len = env_prefix_len
        .checked_add(PayloadCodecHeader::WIRE_LEN)
        .ok_or(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: usize::MAX,
            limit: bounds.max_raw_object_bytes,
        })?;
    let payload_wire_len = match encryption {
        WriteEncryption::None => compressed.len(),
        WriteEncryption::DraftAeadV1 { .. } => compressed
            .len()
            .checked_add(DRAFT_AEAD_OVERHEAD)
            .ok_or(ObjectError::BoundsExceeded {
                kind: BoundKind::RawObjectBytes,
                actual: usize::MAX,
                limit: bounds.max_raw_object_bytes,
            })?,
    };
    let total_raw_len =
        ad_len
            .checked_add(payload_wire_len)
            .ok_or(ObjectError::BoundsExceeded {
                kind: BoundKind::RawObjectBytes,
                actual: usize::MAX,
                limit: bounds.max_raw_object_bytes,
            })?;
    if total_raw_len > bounds.max_raw_object_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: total_raw_len,
            limit: bounds.max_raw_object_bytes,
        });
    }

    let mut raw_bytes = Vec::with_capacity(total_raw_len);
    append_envelope_prefix(EnvelopeVersion::DRAFT_V1, links, &mut raw_bytes);
    raw_bytes.extend_from_slice(&codec_header.to_bytes());

    match encryption {
        WriteEncryption::None => raw_bytes.extend_from_slice(&compressed),
        WriteEncryption::DraftAeadV1 { key, nonce } => {
            let encrypted = encrypt_draft_aead_v1(key, nonce, &raw_bytes, &compressed)?;
            raw_bytes.extend_from_slice(&encrypted);
        }
    }

    let cid = Cid::from_raw_bytes(
        CidVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA256,
        &raw_bytes,
    )?;
    Ok(EncodedObject { cid, raw_bytes })
}

/// Executes Steps 1–5 of the ADR 0009 verification and decoding pipeline
/// for the original [`SerializationCodec::DRAFT_CANONICAL_V1`] layout:
///
/// 1. Raw-byte CID hash verification within `bounds.max_raw_object_bytes`.
/// 2. `ObjectEnvelope` parsing, bounds check, and canonical link check.
/// 3. `PayloadCodecHeader` parsing and validation under `policy`.
/// 4. ADR 0010 reference/codec agreement check and key-committing AEAD
///    decryption binding `envelope_version || link_count || links || payload_codec`.
/// 5. Bounded decompression within `bounds.max_decompressed_bytes`.
///
/// Call [`DecodedObject::verify_required_links`] or
/// [`DecodedObject::verify_required_refs`] after entity deserialization to
/// complete Step 6.
///
/// # Errors
///
/// Returns the exact [`ObjectError`] variant and [`crate::FaultAttribution`]
/// defined by ADR 0009 and ADR 0010.
pub fn decode_object(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    key: Option<&ObjectKey>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<DecodedObject, ObjectError> {
    decode_object_with_serialization(
        expected_cid,
        raw_bytes,
        key,
        SerializationCodec::DRAFT_CANONICAL_V1,
        bounds,
        policy,
    )
}

/// Like [`decode_object`], but requires the application decoder's exact
/// serialization at Step 3. Never infer a layout from the entity's first byte.
pub fn decode_object_with_serialization(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    key: Option<&ObjectKey>,
    serialization: SerializationCodec,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<DecodedObject, ObjectError> {
    decode_object_with_serializations(
        expected_cid,
        raw_bytes,
        key,
        &[serialization],
        bounds,
        policy,
    )
}

/// Like [`decode_object_with_serialization`], but accept any serialization
/// in `supported` at step 3. Dispatch on the returned object's checked
/// [`DecodedObject::codec_header`], never by retrying a failed decode.
pub fn decode_object_with_serializations(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    key: Option<&ObjectKey>,
    supported: &[SerializationCodec],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<DecodedObject, ObjectError> {
    // Step 1: CID verification over exact raw received bytes (peer/unverifiable faults).
    expected_cid.verify_raw_bytes_within_bounds(raw_bytes, bounds, policy)?;

    // Step 2: Host-readable ObjectEnvelope parse (post-CID faults from here onward).
    let (envelope, payload_section_offset) =
        decode_envelope_with_offset(raw_bytes, bounds, policy)?;

    // Step 3: PayloadCodecHeader parse and policy/support validation (before Step 4 key checks).
    let (codec_header, payload_bytes) = decode_payload_codec_header(envelope.payload_section())?;
    codec_header.validate_for_serializations(supported, policy)?;

    // Step 4: Reference/codec agreement and key-committing AEAD decryption.
    codec_header.check_key_agreement(key.is_some())?;
    let ad_end = payload_section_offset + PayloadCodecHeader::WIRE_LEN;
    let associated_data = &raw_bytes[..ad_end];
    let decrypted: Cow<'_, [u8]> = match codec_header.encryption() {
        EncryptionCodec::NONE => Cow::Borrowed(payload_bytes),
        EncryptionCodec::DRAFT_AEAD_V1 => {
            let decryption_key = key.ok_or(ObjectError::MissingPermission)?;
            Cow::Owned(decrypt_draft_aead_v1(
                decryption_key,
                associated_data,
                payload_bytes,
            )?)
        }
        other => {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Encryption,
                id: other.as_u8(),
                reason: UnsupportedCodecReason::Unknown,
            });
        }
    };

    // Step 5: Bounded decompression.
    let entity_bytes = match codec_header.compression() {
        CompressionCodec::NONE => {
            if decrypted.len() > bounds.max_decompressed_bytes {
                return Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::DecompressedBytes,
                    actual: decrypted.len(),
                    limit: bounds.max_decompressed_bytes,
                });
            }
            decrypted.into_owned()
        }
        CompressionCodec::DRAFT_V1 => {
            decompress_draft_v1(&decrypted, bounds.max_decompressed_bytes)?
        }
        other => {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Compression,
                id: other.as_u8(),
                reason: UnsupportedCodecReason::Unknown,
            });
        }
    };

    Ok(DecodedObject {
        envelope,
        codec_header,
        entity_bytes,
    })
}

/// Convenience wrapper around [`decode_object`] taking a tagged [`ObjectRef`].
///
/// Passes `reference.cid()` as `expected_cid` and `reference.key()` as `key`,
/// enforcing ADR 0010's reference/codec agreement rules automatically.
///
/// # Errors
///
/// Returns the same [`ObjectError`] variants as [`decode_object`].
pub fn decode_object_for_ref(
    reference: &ObjectRef,
    raw_bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<DecodedObject, ObjectError> {
    decode_object(reference.cid(), raw_bytes, reference.key(), bounds, policy)
}

/// Encodes an [`AccessEnvelope`] in its selected layout with no outer
/// encryption and exactly [`AccessEnvelope::required_links`] (ADR 0010).
///
/// # Errors
///
/// Returns [`ObjectError`] if bounds or format policy checks fail.
pub fn encode_access_envelope_object(
    envelope: &AccessEnvelope,
    compression: CompressionCodec,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    let links = envelope.required_links();
    let entity_bytes = encode_access_envelope(envelope);
    encode_object_with_serialization(
        &links,
        &entity_bytes,
        envelope.format().serialization(),
        compression,
        WriteEncryption::None,
        bounds,
        policy,
    )
}

/// Reads the original layout only. Use [`CoreFormat::decode_access_envelope_object`]
/// for mixed citations. Executes all six ADR 0009 steps plus ADR 0010 invariants
/// (`encryption = none`, 1-based nesting `depth <= 2`, and Step 6 visible-link
/// cross-check against [`AccessEnvelope::required_links`]).
///
/// # Errors
///
/// Returns [`ObjectError`] on any Step 1–6, outer-codec, or nesting-depth
/// violation.
pub fn decode_access_envelope_object(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    depth: usize,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, AccessEnvelope), ObjectError> {
    CoreFormat::Legacy.decode_access_envelope_object(expected_cid, raw_bytes, depth, bounds, policy)
}

impl CoreFormat {
    /// Verify a single access envelope before consulting any grant resolver.
    /// Reject outer encryption immediately after checking codec support, not
    /// as missing permission. `depth` is 1 for a root and 2 for a subgroup.
    pub fn decode_access_envelope_object(
        self,
        expected_cid: &Cid,
        raw_bytes: &[u8],
        depth: usize,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<(DecodedObject, AccessEnvelope), ObjectError> {
        let envelope = verify_and_decode_envelope(expected_cid, raw_bytes, bounds, policy)?;
        let (header, payload) = decode_payload_codec_header(envelope.payload_section())?;
        header.validate_for_serializations(self.supported(), policy)?;
        AccessEnvelope::validate_outer_codec(&header)?;
        let bytes = decompress_stage(header.compression(), payload, bounds.max_decompressed_bytes)?;
        let access = match header.serialization() {
            SerializationCodec::DRAFT_CANONICAL_V1 => {
                decode_access_envelope(&bytes, bounds, policy)?
            }
            SerializationCodec::DRAFT_NAMESPACED_V1 => decode_access_envelope_fields(
                Self::NamespacedV1,
                ACCESS_ENVELOPE_V1.fields(expected_cid, &bytes)?,
                bounds,
            )?,
            _ => unreachable!("serialization checked at step 3"),
        };
        access.validate_at_depth(depth)?;
        envelope.verify_required_links(access.required_links().iter())?;
        Ok((DecodedObject::from_parts(envelope, header, bytes), access))
    }
}

pub(crate) fn decompress_stage(
    compression: CompressionCodec,
    input: &[u8],
    max_decompressed_bytes: usize,
) -> Result<Vec<u8>, ObjectError> {
    match compression {
        CompressionCodec::NONE => {
            if input.len() > max_decompressed_bytes {
                return Err(ObjectError::BoundsExceeded {
                    kind: BoundKind::DecompressedBytes,
                    actual: input.len(),
                    limit: max_decompressed_bytes,
                });
            }
            Ok(input.to_vec())
        }
        CompressionCodec::DRAFT_V1 => decompress_draft_v1(input, max_decompressed_bytes),
        other => Err(ObjectError::UnsupportedCodec {
            stage: CodecStage::Compression,
            id: other.as_u8(),
            reason: UnsupportedCodecReason::Unknown,
        }),
    }
}

/// Compresses `input` with the unstable Stage 1 draft RLE codec
/// (`CompressionCodec::DRAFT_V1 = 0x81`).
///
/// Wire format: `uvarint(decompressed_len) || packet*`, where each packet is:
/// - `ctrl in 0x00..=0x7F`: `ctrl + 1` literal bytes (`1..=128`);
/// - `ctrl in 0x80..=0xFF`: `(ctrl - 0x80) + 2` copies of the next byte (`2..=129`).
#[must_use]
pub fn compress_draft_v1(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(uvarint_encoded_len(input.len() as u64) + input.len());
    encode_uvarint(input.len() as u64, &mut out);

    let mut i = 0;
    while i < input.len() {
        let byte = input[i];
        let mut run = 1;
        while i + run < input.len() && run < MAX_RLE_REPEAT_RUN && input[i + run] == byte {
            run += 1;
        }
        if run >= 2 {
            out.push(0x80 + (run - 2) as u8);
            out.push(byte);
            i += run;
        } else {
            let lit_start = i;
            i += 1;
            while i < input.len() && (i - lit_start) < MAX_RLE_LITERAL_RUN {
                if i + 1 < input.len() && input[i] == input[i + 1] {
                    break;
                }
                i += 1;
            }
            let lit_len = i - lit_start;
            out.push((lit_len - 1) as u8);
            out.extend_from_slice(&input[lit_start..i]);
        }
    }

    out
}

/// Decompresses a `CompressionCodec::DRAFT_V1` stream while enforcing
/// `max_decompressed_bytes` before allocating full output buffers.
///
/// # Errors
///
/// - [`ObjectError::BoundsExceeded`] with [`BoundKind::DecompressedBytes`] if
///   the declared or produced output exceeds `max_decompressed_bytes`.
/// - [`ObjectError::DecompressionFailed`] if the stream header or packets are
///   non-canonical, truncated, or disagree with the declared decompressed length.
pub fn decompress_draft_v1(
    input: &[u8],
    max_decompressed_bytes: usize,
) -> Result<Vec<u8>, ObjectError> {
    let (declared_len_u64, mut remaining) =
        decode_uvarint(input).map_err(|_| ObjectError::DecompressionFailed)?;
    if declared_len_u64 > max_decompressed_bytes as u64 {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: usize::try_from(declared_len_u64).unwrap_or(usize::MAX),
            limit: max_decompressed_bytes,
        });
    }
    let declared_len = declared_len_u64 as usize;
    let initial_cap = declared_len.min(MAX_INITIAL_DECOMPRESS_ALLOC);
    let mut out = Vec::with_capacity(initial_cap);

    while !remaining.is_empty() {
        let ctrl = remaining[0];
        remaining = &remaining[1..];
        if ctrl <= 0x7F {
            let count = usize::from(ctrl) + 1;
            if remaining.len() < count {
                return Err(ObjectError::DecompressionFailed);
            }
            let new_len = out
                .len()
                .checked_add(count)
                .ok_or(ObjectError::DecompressionFailed)?;
            if new_len > declared_len {
                return Err(ObjectError::DecompressionFailed);
            }
            out.extend_from_slice(&remaining[..count]);
            remaining = &remaining[count..];
        } else {
            let count = usize::from(ctrl - 0x80) + 2;
            let (&val, rest) = remaining
                .split_first()
                .ok_or(ObjectError::DecompressionFailed)?;
            let new_len = out
                .len()
                .checked_add(count)
                .ok_or(ObjectError::DecompressionFailed)?;
            if new_len > declared_len {
                return Err(ObjectError::DecompressionFailed);
            }
            out.resize(new_len, val);
            remaining = rest;
        }
    }

    if out.len() != declared_len {
        return Err(ObjectError::DecompressionFailed);
    }
    Ok(out)
}

/// Encrypts `plaintext` with the unstable Stage 1 placeholder key-committing
/// AEAD (`EncryptionCodec::DRAFT_AEAD_V1 = 0x81`).
///
/// **Warning:** Non-durable simulation stand-in only (ADR 0009, ADR 0010).
/// Never use for real confidentiality; Step 3 replaces this stage with an
/// audited key-committing AEAD under a durable identifier.
///
/// Framing: `nonce (16 B) || commitment_tag (32 B) || ciphertext (N B) || auth_tag (32 B)`.
///
/// # Errors
///
/// Returns [`ObjectError::BoundsExceeded`] if `plaintext` requires more than
/// `u32::MAX` 32-byte keystream blocks.
pub fn encrypt_draft_aead_v1(
    key: &ObjectKey,
    nonce: [u8; DRAFT_AEAD_NONCE_LEN],
    associated_data: &[u8],
    plaintext: &[u8],
) -> Result<Vec<u8>, ObjectError> {
    let block_count = plaintext.len().div_ceil(32);
    if u32::try_from(block_count).is_err() {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual: plaintext.len(),
            limit: (u32::MAX as usize).saturating_mul(32),
        });
    }

    let commitment_tag = compute_draft_commitment_tag(key, &nonce);

    let mut out = Vec::with_capacity(DRAFT_AEAD_OVERHEAD + plaintext.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&commitment_tag);

    let ciphertext_start = out.len();
    out.extend_from_slice(plaintext);
    xor_draft_keystream(key, &nonce, &mut out[ciphertext_start..]);

    let auth_tag = compute_draft_auth_tag(
        key,
        &nonce,
        &commitment_tag,
        associated_data,
        &out[ciphertext_start..],
    );
    out.extend_from_slice(&auth_tag);
    Ok(out)
}

/// Verifies key commitment and authentication tag in constant time and decrypts
/// a `DRAFT_AEAD_V1` payload.
///
/// # Errors
///
/// Returns [`ObjectError::DecryptionFailed`] if `payload_bytes` is shorter than
/// [`DRAFT_AEAD_OVERHEAD`], if the key-commitment tag fails, or if the
/// authentication tag over `(key, nonce, commitment_tag, associated_data, ciphertext)`
/// fails.
pub fn decrypt_draft_aead_v1(
    key: &ObjectKey,
    associated_data: &[u8],
    payload_bytes: &[u8],
) -> Result<Vec<u8>, ObjectError> {
    if payload_bytes.len() < DRAFT_AEAD_OVERHEAD {
        return Err(ObjectError::DecryptionFailed);
    }

    let nonce_end = DRAFT_AEAD_NONCE_LEN;
    let commit_end = nonce_end + DRAFT_AEAD_COMMIT_TAG_LEN;
    let ciphertext_end = payload_bytes.len() - DRAFT_AEAD_AUTH_TAG_LEN;

    let mut nonce = [0u8; DRAFT_AEAD_NONCE_LEN];
    nonce.copy_from_slice(&payload_bytes[..nonce_end]);
    let commitment_tag = &payload_bytes[nonce_end..commit_end];
    let ciphertext = &payload_bytes[commit_end..ciphertext_end];
    let auth_tag = &payload_bytes[ciphertext_end..];

    let expected_commitment = compute_draft_commitment_tag(key, &nonce);
    let expected_auth =
        compute_draft_auth_tag(key, &nonce, commitment_tag, associated_data, ciphertext);

    let tags_valid = expected_commitment.ct_eq(commitment_tag) & expected_auth.ct_eq(auth_tag);
    if !bool::from(tags_valid) {
        return Err(ObjectError::DecryptionFailed);
    }

    let block_count = ciphertext.len().div_ceil(32);
    if u32::try_from(block_count).is_err() {
        return Err(ObjectError::DecryptionFailed);
    }

    let mut plaintext = ciphertext.to_vec();
    xor_draft_keystream(key, &nonce, &mut plaintext);
    Ok(plaintext)
}

fn compute_draft_commitment_tag(
    key: &ObjectKey,
    nonce: &[u8; DRAFT_AEAD_NONCE_LEN],
) -> [u8; DRAFT_AEAD_COMMIT_TAG_LEN] {
    let mut hasher = Sha256::new();
    hasher.update(DRAFT_AEAD_COMMIT_DOMAIN);
    hasher.update((key.len() as u64).to_be_bytes());
    hasher.update(key.as_bytes());
    hasher.update(nonce);
    hasher.finalize().into()
}

fn compute_draft_auth_tag(
    key: &ObjectKey,
    nonce: &[u8; DRAFT_AEAD_NONCE_LEN],
    commitment_tag: &[u8],
    associated_data: &[u8],
    ciphertext: &[u8],
) -> [u8; DRAFT_AEAD_AUTH_TAG_LEN] {
    let mut hasher = Sha256::new();
    hasher.update(DRAFT_AEAD_MAC_DOMAIN);
    hasher.update((key.len() as u64).to_be_bytes());
    hasher.update(key.as_bytes());
    hasher.update(nonce);
    hasher.update(commitment_tag);
    hasher.update((associated_data.len() as u64).to_be_bytes());
    hasher.update(associated_data);
    hasher.update((ciphertext.len() as u64).to_be_bytes());
    hasher.update(ciphertext);
    hasher.finalize().into()
}

fn xor_draft_keystream(key: &ObjectKey, nonce: &[u8; DRAFT_AEAD_NONCE_LEN], buffer: &mut [u8]) {
    let mut ks_block = [0u8; 32];
    for (block_idx, chunk) in buffer.chunks_mut(32).enumerate() {
        let mut hasher = Sha256::new();
        hasher.update(DRAFT_AEAD_STREAM_DOMAIN);
        hasher.update((key.len() as u64).to_be_bytes());
        hasher.update(key.as_bytes());
        hasher.update(nonce);
        hasher.update((block_idx as u32).to_be_bytes());
        ks_block.copy_from_slice(&hasher.finalize());
        for (dst, &ks) in chunk.iter_mut().zip(ks_block.iter()) {
            *dst ^= ks;
        }
    }
    ks_block.zeroize();
}
