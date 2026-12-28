//! Explicit canonical binary wire codecs, signing transcripts, and object
//! encoders for `draft-collection-v0` and `draft-namespaced-policy-record-v0`
//! (ADRs 0004, 0009, 0013 and 0016).
//!
//! Draft format identifiers (`0x80..=0xFE`) are rejected under
//! [`FormatPolicy::DurableOnly`]. Namespaced versions are not format IDs.

use alloc::vec::Vec;
use core::borrow::Borrow;
use core::cmp::Ordering;

use crate::cid::{Cid, HashAlgorithm, compute_digest_parts};
use crate::codec::{CompressionCodec, EncryptionCodec, PayloadCodecHeader, PayloadCodecVersion};
use crate::collection::error::{
    COLLECTION_RECORD_HEADER_LEN, CollectionBoundKind, CollectionBounds, CollectionError,
    CollectionFormatField, CollectionKeyListField, CollectionRecordKind, ThresholdRole,
    UnsupportedFormatReason,
};
use crate::collection::head::{
    HeadHash, HeadVersion, SignedHead, SignedHeadParams, check_head_version_supported,
};
use crate::collection::id::{
    CollectionId, CollectionIdVersion, GENESIS_CID_FORMAT_WIRE_LEN, GenesisCidFormat,
    POLICY_FORMAT_SPEC_WIRE_LEN, PolicyFormatSpec, PolicySchema, PolicyVersion,
    check_hash_algorithm_supported, map_schema_error,
};
use crate::collection::policy::{
    EndorsementVersion, GENESIS_SALT_LEN, GovernancePublicKey, GovernanceSignature,
    PolicyEndorsement, PolicyLinkage, PolicyRecord, PolicyRecordParams, PublisherPublicKey,
    PublisherSignature, SignatureBytes, check_endorsement_version_supported,
};
use crate::entity::{CoreFormat, Schema};
use crate::envelope::EnvelopeVersion;
use crate::error::{LinkOrderViolation, ObjectBounds, ObjectError};
use crate::id::FormatPolicy;
use crate::wire::{
    append_envelope_prefix, decode_uvarint, encode_uvarint, envelope_prefix_encoded_len,
    uvarint_encoded_len,
};

/// Unstable draft entity-type identifier for immutable [`PolicyRecord`] stored
/// objects (`0x89`, distinct from `0x81..=0x88`).
pub const DRAFT_POLICY_RECORD_ENTITY_TYPE: u8 = 0x89;

/// Domain-separation prefix for standalone collection protocol records outside
/// the immutable DAG (`0x00 || ASCII "COLCOLL"`).
///
/// Byte 0 is `0x00` (`RESERVED_ZERO`), guaranteeing zero collision with
/// `ObjectEnvelope` (which rejects `0x00` as `UnknownEnvelopeVersion`) and
/// `draft-shard-v0` (`0x00 || "COLSHARD"`).
pub const COLLECTION_RECORD_DOMAIN_MAGIC: &[u8; 8] = b"\x00COLCOLL";

/// Domain-separation tag (ASCII + trailing NUL) for [`PolicyEndorsement`]
/// governance signatures (`spec/formats/draft-collection-v0.md`).
pub const POLICY_ENDORSEMENT_SIGNING_DOMAIN: &[u8] = b"collective.policy.v1\x00";

/// Domain-separation tag (ASCII + trailing NUL) for [`SignedHead`] publisher
/// signatures (`spec/formats/draft-collection-v0.md`).
pub const SIGNED_HEAD_SIGNING_DOMAIN: &[u8] = b"collective.head.v1\x00";

/// Domain-separation tag (ASCII + trailing NUL) for canonical epoch-pinned
/// [`SignedHead`] body hashes (`spec/formats/draft-collection-v0.md`).
pub const SIGNED_HEAD_HASH_DOMAIN: &[u8] = b"collective-draft-head-hash-v1\x00";

/// Canonical optional-field absence marker (`0x00`).
pub const OPTIONAL_FIELD_ABSENT: u8 = 0x00;

/// Canonical optional-field presence marker (`0x01`).
pub const OPTIONAL_FIELD_PRESENT: u8 = 0x01;

/// Encoded immutable `GenesisPolicy` (`policy_seq == 0`) pairing its derived
/// self-certifying [`CollectionId`], its canonical [`Cid`] under
/// `genesis_cid_format`, and exact raw stored object bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedGenesisPolicy {
    pub collection_id: CollectionId,
    pub policy_cid: Cid,
    pub raw_bytes: Vec<u8>,
}

/// Encoded immutable successor `PolicyRecord` (`policy_seq >= 1`) pairing its
/// canonical [`Cid`] under the mandated `PolicyFormatSpec` and exact raw stored
/// object bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedPolicyRecord {
    pub policy_cid: Cid,
    pub raw_bytes: Vec<u8>,
}

impl PolicyVersion {
    fn append_to(&self, out: &mut Vec<u8>) {
        match self {
            Self::Legacy(id) => out.push(*id),
            Self::Namespaced(schema) => schema
                .as_schema()
                .encode_prefix(out)
                .expect("validated policy schema"),
        }
    }

    fn decode_prefix(format: CoreFormat, bytes: &[u8]) -> Result<(Self, &[u8]), CollectionError> {
        match format {
            CoreFormat::Legacy => {
                let (&id, rest) =
                    bytes
                        .split_first()
                        .ok_or(CollectionError::MalformedEncoding {
                            detail: "missing legacy policy_version",
                        })?;
                Ok((Self::Legacy(id), rest))
            }
            CoreFormat::NamespacedV1 => {
                let (schema, rest) = Schema::decode_prefix(bytes).map_err(map_schema_error)?;
                Ok((Self::Namespaced(PolicySchema::new(schema)?), rest))
            }
        }
    }
}

impl PolicyFormatSpec {
    pub(super) fn append_to(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&[
            self.cid_version.as_u8(),
            self.hash_algorithm.as_u8(),
            self.envelope_version.as_u8(),
            self.payload_codec_version.as_u8(),
            self.serialization_codec.as_u8(),
        ]);
        self.policy_version.append_to(out);
    }

    fn decode_prefix(
        format: CoreFormat,
        bytes: &[u8],
        policy: FormatPolicy,
    ) -> Result<(Self, &[u8]), CollectionError> {
        let (ids, rest) = bytes
            .split_first_chunk()
            .ok_or(CollectionError::MalformedEncoding {
                detail: "truncated PolicyFormatSpec identifiers",
            })?;
        // The enclosing layout, not a possibly unknown scheduled codec, frames the pin.
        let (version, rest) = PolicyVersion::decode_prefix(format, rest)?;
        let spec = Self::from_parts(*ids, version);
        spec.validate_scheduled(policy)?;
        Ok((spec, rest))
    }
}

/// Encodes a legacy six-byte pin or a namespaced pin with its full schema.
#[must_use]
pub fn encode_policy_format_spec(spec: impl Borrow<PolicyFormatSpec>) -> Vec<u8> {
    spec.borrow().to_bytes()
}

/// Decodes a standalone canonical 6-byte [`PolicyFormatSpec`], validating
/// non-sentinel syntax and active [`FormatPolicy`] draft rules.
///
/// Unrecognized non-draft (or non-sentinel draft under `AllowDraft`) IDs are
/// permitted so scheduled future migrations decode cleanly on un-upgraded hosts;
/// call [`PolicyFormatSpec::validate_supported`] when activating the format.
///
/// # Errors
///
/// Returns [`CollectionError::MalformedEncoding`] on wrong length or reserved
/// `0x00`/`0xFF` bytes, or [`CollectionError::UnsupportedFormat`] if draft IDs
/// appear under [`FormatPolicy::DurableOnly`].
pub fn decode_policy_format_spec(
    bytes: &[u8],
    policy: FormatPolicy,
) -> Result<PolicyFormatSpec, CollectionError> {
    CoreFormat::Legacy.decode_policy_format_spec(bytes, policy)
}

impl CoreFormat {
    /// Decode one standalone pin in the specified enclosing layout.
    /// Unknown schedules are allowed until activation.
    pub fn decode_policy_format_spec(
        self,
        bytes: &[u8],
        policy: FormatPolicy,
    ) -> Result<PolicyFormatSpec, CollectionError> {
        if self == Self::Legacy && bytes.len() != POLICY_FORMAT_SPEC_WIRE_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "PolicyFormatSpec must be exactly 6 bytes",
            });
        }
        let (spec, rest) = PolicyFormatSpec::decode_prefix(self, bytes, policy)?;
        if !rest.is_empty() {
            return Err(CollectionError::MalformedEncoding {
                detail: "trailing bytes after PolicyFormatSpec",
            });
        }
        Ok(spec)
    }

    /// Decode an already verified entity in exactly this layout. Use
    /// [`Self::verify_policy_chain`] to authenticate raw objects and enforce pins.
    pub fn decode_policy_record_payload(
        self,
        bytes: &[u8],
        object_bounds: &ObjectBounds,
        collection_bounds: &CollectionBounds,
        policy: FormatPolicy,
    ) -> Result<PolicyRecord, CollectionError> {
        decode_policy_payload(self, bytes, None, object_bounds, collection_bounds, policy)
    }
}

/// Encodes a validated [`PolicyRecord`] in its original layout (signature-free).
#[must_use]
pub fn encode_policy_record_payload(record: &PolicyRecord) -> Vec<u8> {
    let mut out = Vec::new();
    if record.format() == CoreFormat::Legacy {
        out.push(DRAFT_POLICY_RECORD_ENTITY_TYPE);
    }
    record.policy_version().append_to(&mut out);
    encode_uvarint(record.policy_seq(), &mut out);

    match record.linkage() {
        PolicyLinkage::Genesis {
            genesis_salt,
            genesis_cid_format,
        } => {
            out.extend_from_slice(genesis_salt);
            out.extend_from_slice(&genesis_cid_format.to_bytes());
        }
        PolicyLinkage::Successor {
            collection_id,
            prev_policy_cid,
        } => {
            out.extend_from_slice(collection_id.as_canonical_bytes());
            record
                .format()
                .append_keyless_ref(prev_policy_cid, &mut out);
        }
    }

    record.next_policy_format().append_to(&mut out);

    encode_uvarint(u64::from(record.governance_threshold()), &mut out);
    encode_uvarint(record.governance_keys().len() as u64, &mut out);
    for key in record.governance_keys() {
        encode_len_prefixed_bytes(key.as_bytes(), &mut out);
    }

    encode_uvarint(u64::from(record.publisher_threshold()), &mut out);
    encode_uvarint(record.publisher_keys().len() as u64, &mut out);
    for key in record.publisher_keys() {
        encode_len_prefixed_bytes(key.as_bytes(), &mut out);
    }

    encode_uvarint(record.min_head_seq(), &mut out);
    out
}

/// Decodes a canonical `draft-collection-v0` [`PolicyRecord`] entity payload.
///
/// # Errors
///
/// Returns [`CollectionError`] on size bound violations, wrong entity type,
/// unsupported policy version, malformed fields, invalid thresholds, unsorted
/// or duplicate keys, `min_head_seq == 0`, or trailing bytes.
pub fn decode_policy_record_payload(
    bytes: &[u8],
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<PolicyRecord, CollectionError> {
    CoreFormat::Legacy.decode_policy_record_payload(bytes, object_bounds, collection_bounds, policy)
}

pub(super) fn decode_policy_payload(
    format: CoreFormat,
    bytes: &[u8],
    pin: Option<&PolicyVersion>,
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<PolicyRecord, CollectionError> {
    collection_bounds.validate()?;
    if bytes.len() > object_bounds.max_decompressed_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::DecompressedBytes,
            actual: bytes.len(),
            limit: object_bounds.max_decompressed_bytes,
        });
    }
    let bytes = match format {
        CoreFormat::Legacy => bytes
            .strip_prefix(&[DRAFT_POLICY_RECORD_ENTITY_TYPE])
            .ok_or(CollectionError::MalformedEncoding {
                detail: "PolicyRecord payload missing legacy entity_type",
            })?,
        CoreFormat::NamespacedV1 => bytes,
    };
    let (policy_version, rest) = PolicyVersion::decode_prefix(format, bytes)?;
    if let Some(expected) = pin {
        expected.check_actual(&policy_version)?;
    }
    policy_version.validate_supported(policy)?;

    let (policy_seq, rest) = decode_uvarint_coll(rest)?;

    let (linkage, rest) = if policy_seq == 0 {
        if rest.len() < GENESIS_SALT_LEN + GENESIS_CID_FORMAT_WIRE_LEN {
            return Err(CollectionError::MalformedEncoding {
                detail: "GenesisPolicy truncated before genesis_salt and genesis_cid_format",
            });
        }
        let mut genesis_salt = [0u8; GENESIS_SALT_LEN];
        genesis_salt.copy_from_slice(&rest[..GENESIS_SALT_LEN]);
        let fmt_bytes: [u8; GENESIS_CID_FORMAT_WIRE_LEN] = rest
            [GENESIS_SALT_LEN..GENESIS_SALT_LEN + GENESIS_CID_FORMAT_WIRE_LEN]
            .try_into()
            .expect("exact 2-byte slice");
        let genesis_cid_format = GenesisCidFormat::from_bytes(fmt_bytes);
        genesis_cid_format.validate_syntax(policy)?;
        (
            PolicyLinkage::Genesis {
                genesis_salt,
                genesis_cid_format,
            },
            &rest[GENESIS_SALT_LEN + GENESIS_CID_FORMAT_WIRE_LEN..],
        )
    } else {
        let (collection_id, rest) = CollectionId::decode_prefix(rest)?;
        let (prev_policy_cid, rest) = format
            .decode_keyless_ref(rest)
            .map_err(map_cid_decode_err)?;
        (
            PolicyLinkage::Successor {
                collection_id,
                prev_policy_cid,
            },
            rest,
        )
    };

    let (next_policy_format, rest) = PolicyFormatSpec::decode_prefix(format, rest, policy)?;

    let (governance_threshold, governance_keys, rest) = decode_canonical_key_list(
        rest,
        collection_bounds.max_governance_keys,
        collection_bounds,
        ThresholdRole::Governance,
        CollectionKeyListField::GovernanceKeys,
        CollectionBoundKind::GovernanceKeys,
        GovernancePublicKey::from_slice,
        GovernancePublicKey::as_bytes,
    )?;

    let (publisher_threshold, publisher_keys, rest) = decode_canonical_key_list(
        rest,
        collection_bounds.max_publisher_keys,
        collection_bounds,
        ThresholdRole::Publisher,
        CollectionKeyListField::PublisherKeys,
        CollectionBoundKind::PublisherKeys,
        PublisherPublicKey::from_slice,
        PublisherPublicKey::as_bytes,
    )?;

    let (min_head_seq, rest) = decode_uvarint_coll(rest)?;
    if min_head_seq == 0 {
        return Err(CollectionError::MalformedEncoding {
            detail: "PolicyRecord.min_head_seq must be at least 1",
        });
    }
    if !rest.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "trailing bytes after PolicyRecord payload",
        });
    }

    PolicyRecord::new(
        PolicyRecordParams {
            policy_version,
            policy_seq,
            linkage,
            next_policy_format,
            governance_threshold,
            governance_keys,
            publisher_threshold,
            publisher_keys,
            min_head_seq,
        },
        collection_bounds,
        policy,
    )
}

/// Encodes a `GenesisPolicy` (`policy_seq == 0`) as a canonical uncompressed,
/// unencrypted immutable stored object (`links = []`), deriving both its
/// self-certifying [`CollectionId`] and canonical [`Cid`] strictly from
/// `record.genesis_cid_format()` (independent of any host-local writer default).
///
/// # Errors
///
/// Returns [`CollectionError`] if `record` is not a valid genesis policy, uses
/// unsupported or policy-disallowed identifiers, or exceeds `object_bounds`.
pub fn encode_genesis_policy_object(
    record: &PolicyRecord,
    collection_id_version: CollectionIdVersion,
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<EncodedGenesisPolicy, CollectionError> {
    record.validate(collection_bounds, policy)?;
    let Some(genesis_cid_format) = record.genesis_cid_format() else {
        return Err(CollectionError::MalformedEncoding {
            detail: "encode_genesis_policy_object requires policy_seq == 0",
        });
    };
    genesis_cid_format.validate_supported(policy)?;

    let spec = PolicyFormatSpec {
        cid_version: genesis_cid_format.cid_version,
        hash_algorithm: genesis_cid_format.hash_algorithm,
        envelope_version: EnvelopeVersion::DRAFT_V1,
        payload_codec_version: PayloadCodecVersion::DRAFT_V1,
        serialization_codec: record.format().serialization(),
        policy_version: record.policy_version().clone(),
    };
    spec.validate_supported(policy)?;

    let encoded = encode_policy_object_with_spec(record, &spec, object_bounds, policy)?;
    let collection_id = CollectionId::from_genesis_policy_bytes(
        collection_id_version,
        genesis_cid_format.hash_algorithm,
        &encoded.raw_bytes,
        policy,
    )?;
    Ok(EncodedGenesisPolicy {
        collection_id,
        policy_cid: encoded.policy_cid,
        raw_bytes: encoded.raw_bytes,
    })
}

/// Encodes a successor [`PolicyRecord`] (`policy_seq >= 1`) as a canonical
/// uncompressed, unencrypted immutable stored object (`links = [prev_policy_cid]`)
/// strictly following `mandated_format` (`PolicyRecord(k - 1).next_policy_format`),
/// overriding any host-local writer default (ADR 0013).
///
/// # Errors
///
/// Rejects unsupported schedules before checking the record, and never
/// converts a record to another layout to satisfy a pin.
pub fn encode_successor_policy_object(
    record: &PolicyRecord,
    mandated_format: impl Borrow<PolicyFormatSpec>,
    object_bounds: &ObjectBounds,
    collection_bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<EncodedPolicyRecord, CollectionError> {
    let mandated_format = mandated_format.borrow();
    mandated_format.validate_supported(policy)?;
    record.validate(collection_bounds, policy)?;
    if record.is_genesis() {
        return Err(CollectionError::MalformedEncoding {
            detail: "encode_successor_policy_object requires policy_seq >= 1",
        });
    }
    mandated_format
        .policy_version
        .check_actual(record.policy_version())?;
    encode_policy_object_with_spec(record, mandated_format, object_bounds, policy)
}

fn encode_policy_object_with_spec(
    record: &PolicyRecord,
    spec: &PolicyFormatSpec,
    object_bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedPolicyRecord, CollectionError> {
    let links = record.required_links();
    if links.len() > object_bounds.max_links {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::LinkCount,
            actual: links.len(),
            limit: object_bounds.max_links,
        });
    }
    let payload = encode_policy_record_payload(record);
    if payload.len() > object_bounds.max_decompressed_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::DecompressedBytes,
            actual: payload.len(),
            limit: object_bounds.max_decompressed_bytes,
        });
    }

    let codec_header = PayloadCodecHeader::new_with_policy(
        spec.payload_codec_version,
        spec.serialization_codec,
        CompressionCodec::NONE,
        EncryptionCodec::NONE,
        policy,
    )
    .map_err(|_| CollectionError::UnsupportedFormat {
        field: CollectionFormatField::PayloadCodecVersion,
        id: spec.payload_codec_version.as_u8(),
        reason: UnsupportedFormatReason::Unknown,
    })?;

    let prefix_len =
        envelope_prefix_encoded_len(&links).ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::RawObjectBytes,
            actual: usize::MAX,
            limit: object_bounds.max_raw_object_bytes,
        })?;
    let total_len = prefix_len
        .checked_add(PayloadCodecHeader::WIRE_LEN)
        .and_then(|v| v.checked_add(payload.len()))
        .ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::RawObjectBytes,
            actual: usize::MAX,
            limit: object_bounds.max_raw_object_bytes,
        })?;
    if total_len > object_bounds.max_raw_object_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::RawObjectBytes,
            actual: total_len,
            limit: object_bounds.max_raw_object_bytes,
        });
    }

    let mut raw_bytes = Vec::with_capacity(total_len);
    append_envelope_prefix(spec.envelope_version, &links, &mut raw_bytes);
    raw_bytes.extend_from_slice(&codec_header.to_bytes());
    raw_bytes.extend_from_slice(&payload);

    let policy_cid = Cid::from_raw_bytes(spec.cid_version, spec.hash_algorithm, &raw_bytes)
        .map_err(|err| map_cid_compute_err(err, spec.cid_version, spec.hash_algorithm))?;
    Ok(EncodedPolicyRecord {
        policy_cid,
        raw_bytes,
    })
}

/// Builds the canonical domain-separated [`PolicyEndorsement`] signing
/// transcript covering `("collective.policy.v1", collection_id, policy_seq,
/// policy_cid)` (`spec/formats/draft-collection-v0.md`).
#[must_use]
pub fn policy_endorsement_signing_transcript(
    collection_id: &CollectionId,
    policy_seq: u64,
    policy_cid: &Cid,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        POLICY_ENDORSEMENT_SIGNING_DOMAIN.len()
            + collection_id.as_canonical_bytes().len()
            + 8
            + policy_cid.as_canonical_bytes().len(),
    );
    out.extend_from_slice(POLICY_ENDORSEMENT_SIGNING_DOMAIN);
    out.extend_from_slice(collection_id.as_canonical_bytes());
    out.extend_from_slice(&policy_seq.to_be_bytes());
    out.extend_from_slice(policy_cid.as_canonical_bytes());
    out
}

/// Computes the exact canonical embedded entry byte length of a
/// [`PolicyEndorsement`] (excluding the outer 9-byte `COLCOLL || record_kind`
/// prefix), or `None` on `usize` overflow.
#[must_use]
pub(crate) fn policy_endorsement_entry_encoded_len(
    endorsement: &PolicyEndorsement,
) -> Option<usize> {
    let mut total = 1usize
        .checked_add(endorsement.collection_id().as_canonical_bytes().len())?
        .checked_add(uvarint_encoded_len(endorsement.policy_seq()))?
        .checked_add(endorsement.policy_cid().as_canonical_bytes().len())?
        .checked_add(uvarint_encoded_len(
            endorsement.governance_signatures().len() as u64,
        ))?;
    for sig in endorsement.governance_signatures() {
        total = total
            .checked_add(uvarint_encoded_len(sig.public_key.len() as u64))?
            .checked_add(sig.public_key.len())?
            .checked_add(uvarint_encoded_len(sig.signature.len() as u64))?
            .checked_add(sig.signature.len())?;
    }
    Some(total)
}

/// Computes the exact canonical `draft-collection-v0` wire byte length of a
/// [`PolicyEndorsement`], or `None` on `usize` overflow.
#[must_use]
pub(crate) fn policy_endorsement_encoded_len(endorsement: &PolicyEndorsement) -> Option<usize> {
    (COLLECTION_RECORD_DOMAIN_MAGIC.len() + 1)
        .checked_add(policy_endorsement_entry_encoded_len(endorsement)?)
}

/// Computes the exact canonical embedded entry byte length of a [`SignedHead`]
/// (excluding the outer 9-byte `COLCOLL || record_kind` prefix), or `None` on
/// `usize` overflow.
#[must_use]
pub(crate) fn signed_head_entry_encoded_len(head: &SignedHead) -> Option<usize> {
    let mut total = 1usize
        .checked_add(head.collection_id().as_canonical_bytes().len())?
        .checked_add(uvarint_encoded_len(head.policy_seq()))?
        .checked_add(head.policy_cid().as_canonical_bytes().len())?
        .checked_add(uvarint_encoded_len(head.seq()))?
        .checked_add(head.target_cid().as_canonical_bytes().len())?;
    total = total.checked_add(1)?;
    if let Some(prev) = head.prev_head_hash() {
        total = total.checked_add(prev.as_canonical_bytes().len())?;
    }
    total = total.checked_add(1)?;
    if let Some(cid) = head.history_index() {
        total = total.checked_add(cid.as_canonical_bytes().len())?;
    }
    total = total.checked_add(if head.issued_at().is_some() { 9 } else { 1 })?;
    total = total.checked_add(if head.valid_until().is_some() { 9 } else { 1 })?;
    total = total.checked_add(uvarint_encoded_len(head.publisher_signatures().len() as u64))?;
    for sig in head.publisher_signatures() {
        total = total
            .checked_add(uvarint_encoded_len(sig.public_key.len() as u64))?
            .checked_add(sig.public_key.len())?
            .checked_add(uvarint_encoded_len(sig.signature.len() as u64))?
            .checked_add(sig.signature.len())?;
    }
    Some(total)
}

/// Computes the exact canonical `draft-collection-v0` wire byte length of a
/// [`SignedHead`], or `None` on `usize` overflow.
#[must_use]
pub(crate) fn signed_head_encoded_len(head: &SignedHead) -> Option<usize> {
    (COLLECTION_RECORD_DOMAIN_MAGIC.len() + 1).checked_add(signed_head_entry_encoded_len(head)?)
}

/// Appends the embedded self-delimiting [`PolicyEndorsement`] entry (from
/// `endorsement_version` through `governance_signatures`, excluding the outer
/// `COLCOLL || record_kind` prefix) to `out`.
pub(crate) fn encode_policy_endorsement_entry_into(
    endorsement: &PolicyEndorsement,
    out: &mut Vec<u8>,
) {
    out.push(endorsement.endorsement_version().as_u8());
    out.extend_from_slice(endorsement.collection_id().as_canonical_bytes());
    encode_uvarint(endorsement.policy_seq(), out);
    out.extend_from_slice(endorsement.policy_cid().as_canonical_bytes());
    encode_uvarint(endorsement.governance_signatures().len() as u64, out);
    for sig in endorsement.governance_signatures() {
        encode_len_prefixed_bytes(sig.public_key.as_bytes(), out);
        encode_len_prefixed_bytes(sig.signature.as_bytes(), out);
    }
}

/// Decodes one embedded self-delimiting [`PolicyEndorsement`] entry prefix
/// starting at `endorsement_version`.
pub(crate) fn decode_policy_endorsement_entry_prefix<'a>(
    bytes: &'a [u8],
    bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<(PolicyEndorsement, &'a [u8]), CollectionError> {
    let (&version_byte, rest) = bytes
        .split_first()
        .ok_or(CollectionError::MalformedEncoding {
            detail: "truncated PolicyEndorsement entry before endorsement_version",
        })?;
    decode_policy_endorsement_body_prefix(version_byte, rest, bounds, policy)
}

fn decode_policy_endorsement_body_prefix<'a>(
    version_byte: u8,
    rest: &'a [u8],
    bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<(PolicyEndorsement, &'a [u8]), CollectionError> {
    let endorsement_version = EndorsementVersion::from_u8(version_byte);
    check_endorsement_version_supported(endorsement_version, policy)?;

    let (collection_id, rest) = CollectionId::decode_prefix(rest)?;
    let (policy_seq, rest) = decode_uvarint_coll(rest)?;
    if policy_seq == 0 {
        return Err(CollectionError::MalformedEncoding {
            detail: "PolicyEndorsement requires policy_seq >= 1",
        });
    }
    let (policy_cid, rest) = Cid::decode_prefix(rest).map_err(map_cid_decode_err)?;

    let (governance_signatures, rest) = decode_canonical_signature_list(
        rest,
        bounds.max_governance_keys,
        bounds,
        CollectionKeyListField::GovernanceSignatures,
        CollectionBoundKind::GovernanceKeys,
        |pk, sig| GovernanceSignature {
            public_key: pk,
            signature: sig,
        },
        GovernancePublicKey::from_slice,
        |s| s.public_key.as_bytes(),
    )?;

    let endorsement = PolicyEndorsement::new(
        endorsement_version,
        collection_id,
        policy_seq,
        policy_cid,
        governance_signatures,
        bounds,
        policy,
    )?;
    Ok((endorsement, rest))
}

/// Encodes a validated [`PolicyEndorsement`] into its canonical domain-separated
/// wire bytes (`0x00 || "COLCOLL" || 0x81 || ...`).
///
/// # Errors
///
/// Returns [`CollectionError`] if validation fails or encoded size exceeds
/// `bounds.max_endorsement_bytes`.
pub fn encode_policy_endorsement(
    endorsement: &PolicyEndorsement,
    bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<Vec<u8>, CollectionError> {
    endorsement.validate(bounds, policy)?;
    let expected_len =
        policy_endorsement_encoded_len(endorsement).ok_or(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EndorsementBytes,
            actual: usize::MAX,
            limit: bounds.max_endorsement_bytes,
        })?;
    let mut out = Vec::with_capacity(expected_len);
    out.extend_from_slice(COLLECTION_RECORD_DOMAIN_MAGIC);
    out.push(CollectionRecordKind::DRAFT_POLICY_ENDORSEMENT);
    encode_policy_endorsement_entry_into(endorsement, &mut out);
    debug_assert_eq!(out.len(), expected_len);
    if out.len() > bounds.max_endorsement_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EndorsementBytes,
            actual: out.len(),
            limit: bounds.max_endorsement_bytes,
        });
    }
    Ok(out)
}

/// Decodes a canonical domain-separated [`PolicyEndorsement`] from `bytes`.
///
/// # Errors
///
/// Returns [`CollectionError`] on size overflow, bad domain magic, wrong record
/// kind, unsupported/draft version, `policy_seq == 0`, malformed or unsorted
/// signatures, or trailing bytes.
pub fn decode_policy_endorsement(
    bytes: &[u8],
    bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<PolicyEndorsement, CollectionError> {
    bounds.validate()?;
    if bytes.len() > bounds.max_endorsement_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::EndorsementBytes,
            actual: bytes.len(),
            limit: bounds.max_endorsement_bytes,
        });
    }
    let (version_byte, rest) =
        decode_record_header(bytes, CollectionRecordKind::PolicyEndorsement)?;
    let (endorsement, rest) =
        decode_policy_endorsement_body_prefix(version_byte, rest, bounds, policy)?;
    if !rest.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "trailing bytes after PolicyEndorsement encoding",
        });
    }
    Ok(endorsement)
}

/// Appends the canonical [`SignedHead`] body (all fields except
/// `publisher_signatures`, starting with `head_version`) to `out`.
pub fn encode_signed_head_body_into(head: &SignedHead, out: &mut Vec<u8>) {
    out.push(head.head_version().as_u8());
    out.extend_from_slice(head.collection_id().as_canonical_bytes());
    encode_uvarint(head.policy_seq(), out);
    out.extend_from_slice(head.policy_cid().as_canonical_bytes());
    encode_uvarint(head.seq(), out);
    out.extend_from_slice(head.target_cid().as_canonical_bytes());

    match head.prev_head_hash() {
        None => out.push(OPTIONAL_FIELD_ABSENT),
        Some(prev) => {
            out.push(OPTIONAL_FIELD_PRESENT);
            out.extend_from_slice(prev.as_canonical_bytes());
        }
    }
    match head.history_index() {
        None => out.push(OPTIONAL_FIELD_ABSENT),
        Some(cid) => {
            out.push(OPTIONAL_FIELD_PRESENT);
            out.extend_from_slice(cid.as_canonical_bytes());
        }
    }
    match head.issued_at() {
        None => out.push(OPTIONAL_FIELD_ABSENT),
        Some(ts) => {
            out.push(OPTIONAL_FIELD_PRESENT);
            out.extend_from_slice(&ts.to_be_bytes());
        }
    }
    match head.valid_until() {
        None => out.push(OPTIONAL_FIELD_ABSENT),
        Some(ts) => {
            out.push(OPTIONAL_FIELD_PRESENT);
            out.extend_from_slice(&ts.to_be_bytes());
        }
    }
}

/// Returns the canonical [`SignedHead`] body bytes (all fields excluding
/// `publisher_signatures`).
#[must_use]
pub fn encode_signed_head_body(head: &SignedHead) -> Vec<u8> {
    let mut out = Vec::new();
    encode_signed_head_body_into(head, &mut out);
    out
}

/// Builds the canonical domain-separated [`SignedHead`] publisher signing
/// transcript (`"collective.head.v1\0" || signed_head_body`).
#[must_use]
pub fn signed_head_signing_transcript(head: &SignedHead) -> Vec<u8> {
    let mut out = Vec::with_capacity(SIGNED_HEAD_SIGNING_DOMAIN.len() + 128);
    out.extend_from_slice(SIGNED_HEAD_SIGNING_DOMAIN);
    encode_signed_head_body_into(head, &mut out);
    out
}

/// Computes the canonical epoch-pinned [`HeadHash`] over `head`'s body using
/// the active epoch's `hash_algorithm` (ADR 0013).
///
/// # Errors
///
/// Returns [`CollectionError::UnsupportedFormat`] or
/// [`CollectionError::MalformedEncoding`] if `hash_algorithm` is unsupported or
/// disallowed under `policy`.
pub fn compute_signed_head_hash(
    head: &SignedHead,
    hash_algorithm: HashAlgorithm,
    policy: FormatPolicy,
) -> Result<HeadHash, CollectionError> {
    check_hash_algorithm_supported(hash_algorithm, policy)?;
    let body = encode_signed_head_body(head);
    let digest =
        compute_digest_parts(hash_algorithm, &[SIGNED_HEAD_HASH_DOMAIN, &body]).map_err(|_| {
            CollectionError::UnsupportedFormat {
                field: CollectionFormatField::HashAlgorithm,
                id: hash_algorithm.as_u8(),
                reason: UnsupportedFormatReason::Unknown,
            }
        })?;
    HeadHash::from_parts(hash_algorithm, &digest)
}

/// Appends the embedded self-delimiting [`SignedHead`] entry (`signed_head_body`
/// followed by `publisher_signatures`, excluding the outer `COLCOLL ||
/// record_kind` prefix) to `out`.
pub(crate) fn encode_signed_head_entry_into(head: &SignedHead, out: &mut Vec<u8>) {
    encode_signed_head_body_into(head, out);
    encode_uvarint(head.publisher_signatures().len() as u64, out);
    for sig in head.publisher_signatures() {
        encode_len_prefixed_bytes(sig.public_key.as_bytes(), out);
        encode_len_prefixed_bytes(sig.signature.as_bytes(), out);
    }
}

/// Decodes one embedded self-delimiting [`SignedHead`] entry prefix starting at
/// `head_version`, returning `(head, exact_body_slice, remaining_bytes)`.
pub(crate) fn decode_signed_head_entry_prefix<'a>(
    bytes: &'a [u8],
    bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<(SignedHead, &'a [u8], &'a [u8]), CollectionError> {
    let (&version_byte, rest) = bytes
        .split_first()
        .ok_or(CollectionError::MalformedEncoding {
            detail: "truncated SignedHead entry before head_version",
        })?;
    let (head, body_len, remaining) =
        decode_signed_head_body_prefix(version_byte, rest, bounds, policy)?;
    Ok((head, &bytes[..body_len], remaining))
}

fn decode_signed_head_body_prefix<'a>(
    version_byte: u8,
    rest_after_version: &'a [u8],
    bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<(SignedHead, usize, &'a [u8]), CollectionError> {
    let head_version = HeadVersion::from_u8(version_byte);
    check_head_version_supported(head_version, policy)?;

    let (collection_id, rest) = CollectionId::decode_prefix(rest_after_version)?;
    let (policy_seq, rest) = decode_uvarint_coll(rest)?;
    let (policy_cid, rest) = Cid::decode_prefix(rest).map_err(map_cid_decode_err)?;
    let (seq, rest) = decode_uvarint_coll(rest)?;
    if seq == 0 {
        return Err(CollectionError::MalformedEncoding {
            detail: "SignedHead.seq must be at least 1",
        });
    }
    let (target_cid, rest) = Cid::decode_prefix(rest).map_err(map_cid_decode_err)?;

    let (prev_head_hash, rest) = decode_opt(rest, "prev_head_hash", HeadHash::decode_prefix)?;
    let (history_index, rest) = decode_opt(rest, "history_index", |b| {
        Cid::decode_prefix(b).map_err(map_cid_decode_err)
    })?;
    let (issued_at, rest) = decode_opt_u64_be(rest, "issued_at")?;
    let (valid_until, rest) = decode_opt_u64_be(rest, "valid_until")?;

    let body_len = 1 + (rest_after_version.len() - rest.len());

    let (publisher_signatures, rest) = decode_canonical_signature_list(
        rest,
        bounds.max_publisher_keys,
        bounds,
        CollectionKeyListField::PublisherSignatures,
        CollectionBoundKind::PublisherKeys,
        |pk, sig| PublisherSignature {
            public_key: pk,
            signature: sig,
        },
        PublisherPublicKey::from_slice,
        |s| s.public_key.as_bytes(),
    )?;

    let head = SignedHead::new(
        SignedHeadParams {
            head_version,
            collection_id,
            policy_seq,
            policy_cid,
            seq,
            target_cid,
            prev_head_hash,
            history_index,
            issued_at,
            valid_until,
            publisher_signatures,
        },
        bounds,
        policy,
    )?;
    Ok((head, body_len, rest))
}

/// Encodes a validated [`SignedHead`] into its canonical domain-separated wire
/// bytes (`0x00 || "COLCOLL" || 0x82 || signed_head_body || publisher_signatures`).
///
/// # Errors
///
/// Returns [`CollectionError`] if validation fails or encoded size exceeds
/// `bounds.max_signed_head_bytes`.
pub fn encode_signed_head(
    head: &SignedHead,
    bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<Vec<u8>, CollectionError> {
    head.validate(bounds, policy)?;
    let expected_len = signed_head_encoded_len(head).ok_or(CollectionError::BoundsExceeded {
        kind: CollectionBoundKind::SignedHeadBytes,
        actual: usize::MAX,
        limit: bounds.max_signed_head_bytes,
    })?;
    let mut out = Vec::with_capacity(expected_len);
    out.extend_from_slice(COLLECTION_RECORD_DOMAIN_MAGIC);
    out.push(CollectionRecordKind::DRAFT_SIGNED_HEAD);
    encode_signed_head_entry_into(head, &mut out);
    debug_assert_eq!(out.len(), expected_len);
    if out.len() > bounds.max_signed_head_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::SignedHeadBytes,
            actual: out.len(),
            limit: bounds.max_signed_head_bytes,
        });
    }
    Ok(out)
}

/// Decodes a canonical domain-separated [`SignedHead`] from `bytes` (clock-free).
///
/// # Errors
///
/// Returns [`CollectionError`] on size overflow, bad domain magic, wrong record
/// kind, unsupported/draft version, `seq == 0`, inconsistent timestamps,
/// malformed or unsorted signatures, or trailing bytes.
pub fn decode_signed_head(
    bytes: &[u8],
    bounds: &CollectionBounds,
    policy: FormatPolicy,
) -> Result<SignedHead, CollectionError> {
    bounds.validate()?;
    if bytes.len() > bounds.max_signed_head_bytes {
        return Err(CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::SignedHeadBytes,
            actual: bytes.len(),
            limit: bounds.max_signed_head_bytes,
        });
    }
    let (version_byte, rest) = decode_record_header(bytes, CollectionRecordKind::SignedHead)?;
    let (head, _, rest) = decode_signed_head_body_prefix(version_byte, rest, bounds, policy)?;
    if !rest.is_empty() {
        return Err(CollectionError::MalformedEncoding {
            detail: "trailing bytes after SignedHead encoding",
        });
    }
    Ok(head)
}

// --- Internal wire helpers ---

fn encode_len_prefixed_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    encode_uvarint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}

pub(crate) fn decode_uvarint_coll(bytes: &[u8]) -> Result<(u64, &[u8]), CollectionError> {
    decode_uvarint(bytes).map_err(|err| match err {
        ObjectError::MalformedEncoding { detail } => CollectionError::MalformedEncoding { detail },
        _ => CollectionError::MalformedEncoding {
            detail: "malformed uvarint",
        },
    })
}

pub(crate) fn decode_record_header(
    bytes: &[u8],
    expected_kind: CollectionRecordKind,
) -> Result<(u8, &[u8]), CollectionError> {
    if bytes.len() < COLLECTION_RECORD_HEADER_LEN {
        return Err(CollectionError::MalformedEncoding {
            detail: "collection protocol record shorter than 10-byte domain header",
        });
    }
    if &bytes[..COLLECTION_RECORD_DOMAIN_MAGIC.len()] != COLLECTION_RECORD_DOMAIN_MAGIC {
        return Err(CollectionError::MalformedEncoding {
            detail: "invalid collection record domain magic prefix",
        });
    }
    let raw_kind = bytes[COLLECTION_RECORD_DOMAIN_MAGIC.len()];
    let actual_kind =
        CollectionRecordKind::from_u8(raw_kind).ok_or(CollectionError::MalformedEncoding {
            detail: "unknown collection protocol record_kind byte",
        })?;
    if actual_kind != expected_kind {
        return Err(CollectionError::UnexpectedRecordKind {
            expected: expected_kind,
            actual: actual_kind,
        });
    }
    let version_byte = bytes[COLLECTION_RECORD_DOMAIN_MAGIC.len() + 1];
    Ok((version_byte, &bytes[COLLECTION_RECORD_HEADER_LEN..]))
}

fn decode_opt<'a, T>(
    bytes: &'a [u8],
    _name: &'static str,
    parse: impl FnOnce(&'a [u8]) -> Result<(T, &'a [u8]), CollectionError>,
) -> Result<(Option<T>, &'a [u8]), CollectionError> {
    let (&flag, rest) = bytes
        .split_first()
        .ok_or(CollectionError::MalformedEncoding {
            detail: "truncated optional presence flag in SignedHead",
        })?;
    match flag {
        OPTIONAL_FIELD_ABSENT => Ok((None, rest)),
        OPTIONAL_FIELD_PRESENT => {
            let (val, rest) = parse(rest)?;
            Ok((Some(val), rest))
        }
        _ => Err(CollectionError::MalformedEncoding {
            detail: "invalid optional presence flag byte in SignedHead",
        }),
    }
}

fn decode_opt_u64_be<'a>(
    bytes: &'a [u8],
    name: &'static str,
) -> Result<(Option<u64>, &'a [u8]), CollectionError> {
    decode_opt(bytes, name, |rest| {
        if rest.len() < 8 {
            return Err(CollectionError::MalformedEncoding {
                detail: "truncated 8-byte u64_be timestamp in SignedHead",
            });
        }
        let raw: [u8; 8] = rest[..8].try_into().expect("exact 8-byte slice");
        Ok((u64::from_be_bytes(raw), &rest[8..]))
    })
}

#[allow(clippy::too_many_arguments)]
fn decode_canonical_key_list<'a, K>(
    bytes: &'a [u8],
    max_keys: usize,
    bounds: &CollectionBounds,
    role: ThresholdRole,
    field: CollectionKeyListField,
    bound_kind: CollectionBoundKind,
    make_key: impl Fn(&[u8], &CollectionBounds) -> Result<K, CollectionError>,
    key_bytes: impl Fn(&K) -> &[u8],
) -> Result<(u16, Vec<K>, &'a [u8]), CollectionError> {
    let (threshold_u64, rest) = decode_uvarint_coll(bytes)?;
    let (count_u64, mut rest) = decode_uvarint_coll(rest)?;
    if count_u64 > max_keys as u64 {
        return Err(CollectionError::BoundsExceeded {
            kind: bound_kind,
            actual: usize::try_from(count_u64).unwrap_or(usize::MAX),
            limit: max_keys,
        });
    }
    let count = count_u64 as usize;
    if count == 0
        || threshold_u64 == 0
        || threshold_u64 > count_u64
        || threshold_u64 > u64::from(u16::MAX)
    {
        return Err(CollectionError::InvalidThreshold {
            role,
            threshold: threshold_u64,
            key_count: count,
        });
    }
    let threshold = threshold_u64 as u16;
    let safe_cap = count.min(rest.len() / 2);
    let mut keys = Vec::with_capacity(safe_cap);
    for idx in 0..count {
        let (key_len_u64, after_len) = decode_uvarint_coll(rest)?;
        if key_len_u64 == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "public key must not be empty",
            });
        }
        if key_len_u64 > bounds.max_public_key_bytes as u64 {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::PublicKeyBytes,
                actual: usize::try_from(key_len_u64).unwrap_or(usize::MAX),
                limit: bounds.max_public_key_bytes,
            });
        }
        let key_len = key_len_u64 as usize;
        if after_len.len() < key_len {
            return Err(CollectionError::MalformedEncoding {
                detail: "public key bytes truncated before declared length",
            });
        }
        let key = make_key(&after_len[..key_len], bounds)?;
        if idx > 0 {
            match key_bytes(&keys[idx - 1]).cmp(key_bytes(&key)) {
                Ordering::Less => {}
                Ordering::Equal => {
                    return Err(CollectionError::UnsortedOrDuplicateKeys {
                        field,
                        index: idx,
                        kind: LinkOrderViolation::Duplicate,
                    });
                }
                Ordering::Greater => {
                    return Err(CollectionError::UnsortedOrDuplicateKeys {
                        field,
                        index: idx,
                        kind: LinkOrderViolation::Unsorted,
                    });
                }
            }
        }
        keys.push(key);
        rest = &after_len[key_len..];
    }
    Ok((threshold, keys, rest))
}

#[allow(clippy::too_many_arguments)]
fn decode_canonical_signature_list<'a, K, S>(
    bytes: &'a [u8],
    max_sigs: usize,
    bounds: &CollectionBounds,
    field: CollectionKeyListField,
    bound_kind: CollectionBoundKind,
    make_sig: impl Fn(K, SignatureBytes) -> S,
    make_key: impl Fn(&[u8], &CollectionBounds) -> Result<K, CollectionError>,
    sig_key_bytes: impl Fn(&S) -> &[u8],
) -> Result<(Vec<S>, &'a [u8]), CollectionError> {
    let (count_u64, mut rest) = decode_uvarint_coll(bytes)?;
    if count_u64 == 0 {
        return Err(CollectionError::MalformedEncoding {
            detail: "signature list must contain at least one signature",
        });
    }
    if count_u64 > max_sigs as u64 {
        return Err(CollectionError::BoundsExceeded {
            kind: bound_kind,
            actual: usize::try_from(count_u64).unwrap_or(usize::MAX),
            limit: max_sigs,
        });
    }
    let count = count_u64 as usize;
    let safe_cap = count.min(rest.len() / 4);
    let mut sigs = Vec::with_capacity(safe_cap);
    for idx in 0..count {
        let (pk_len_u64, after_pk_len) = decode_uvarint_coll(rest)?;
        if pk_len_u64 == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "signer public key must not be empty",
            });
        }
        if pk_len_u64 > bounds.max_public_key_bytes as u64 {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::PublicKeyBytes,
                actual: usize::try_from(pk_len_u64).unwrap_or(usize::MAX),
                limit: bounds.max_public_key_bytes,
            });
        }
        let pk_len = pk_len_u64 as usize;
        if after_pk_len.len() < pk_len {
            return Err(CollectionError::MalformedEncoding {
                detail: "signer public key truncated before declared length",
            });
        }
        let pk = make_key(&after_pk_len[..pk_len], bounds)?;
        let after_pk = &after_pk_len[pk_len..];

        let (sig_len_u64, after_sig_len) = decode_uvarint_coll(after_pk)?;
        if sig_len_u64 == 0 {
            return Err(CollectionError::MalformedEncoding {
                detail: "signature must not be empty",
            });
        }
        if sig_len_u64 > bounds.max_signature_bytes as u64 {
            return Err(CollectionError::BoundsExceeded {
                kind: CollectionBoundKind::SignatureBytes,
                actual: usize::try_from(sig_len_u64).unwrap_or(usize::MAX),
                limit: bounds.max_signature_bytes,
            });
        }
        let sig_len = sig_len_u64 as usize;
        if after_sig_len.len() < sig_len {
            return Err(CollectionError::MalformedEncoding {
                detail: "signature bytes truncated before declared length",
            });
        }
        let sig = SignatureBytes::from_slice(&after_sig_len[..sig_len], bounds)?;
        let entry = make_sig(pk, sig);

        if idx > 0 {
            match sig_key_bytes(&sigs[idx - 1]).cmp(sig_key_bytes(&entry)) {
                Ordering::Less => {}
                Ordering::Equal => {
                    return Err(CollectionError::UnsortedOrDuplicateKeys {
                        field,
                        index: idx,
                        kind: LinkOrderViolation::Duplicate,
                    });
                }
                Ordering::Greater => {
                    return Err(CollectionError::UnsortedOrDuplicateKeys {
                        field,
                        index: idx,
                        kind: LinkOrderViolation::Unsorted,
                    });
                }
            }
        }
        sigs.push(entry);
        rest = &after_sig_len[sig_len..];
    }
    Ok((sigs, rest))
}

pub(crate) fn map_cid_decode_err(err: ObjectError) -> CollectionError {
    match err {
        ObjectError::MalformedEncoding { detail } => CollectionError::MalformedEncoding { detail },
        ObjectError::KeyInPlaintext
        | ObjectError::BoundsExceeded {
            kind: crate::BoundKind::KeyBytes,
            ..
        } => CollectionError::MalformedEncoding {
            detail: "previous policy must be a public reference",
        },
        ObjectError::BoundsExceeded { actual, limit, .. } => CollectionError::BoundsExceeded {
            kind: CollectionBoundKind::DigestBytes,
            actual,
            limit,
        },
        _ => CollectionError::MalformedEncoding {
            detail: "malformed CID encoding",
        },
    }
}

fn map_cid_compute_err(
    err: ObjectError,
    cid_version: crate::cid::CidVersion,
    hash_algorithm: HashAlgorithm,
) -> CollectionError {
    match err {
        ObjectError::UnsupportedCidVersion { .. } => CollectionError::UnsupportedFormat {
            field: CollectionFormatField::CidVersion,
            id: cid_version.as_u8(),
            reason: UnsupportedFormatReason::Unknown,
        },
        ObjectError::UnsupportedHashAlgorithm { .. } => CollectionError::UnsupportedFormat {
            field: CollectionFormatField::HashAlgorithm,
            id: hash_algorithm.as_u8(),
            reason: UnsupportedFormatReason::Unknown,
        },
        _ => CollectionError::MalformedEncoding {
            detail: "failed to compute policy CID",
        },
    }
}
