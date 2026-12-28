//! Offline `candidate-public-object-v1` conformance codec (ADR 0027).
//! Only compiled into this crate's unit tests. Never teach the draft or
//! durable registries about the private bindings in the vector suite.

use alloc::vec::Vec;
use sha2::{Digest, Sha256};

use crate::envelope::verify_required_links;
use crate::wire::{append_envelope_prefix, envelope_prefix_encoded_len};
use crate::{
    BoundKind, Cid, CidVersion, CodecStage, ENVELOPE_VERSION_LEN, EnvelopeVersion,
    FaultAttribution, HashAlgorithm, MIN_CID_WIRE_LEN, MIN_LINK_COUNT_FRAMING_LEN,
    OBJECT_REF_TAG_KEYED, OBJECT_REF_TAG_PUBLIC, ObjectBounds, ObjectError, ObjectRef,
    PayloadCodecHeader, SHA256_DIGEST_LEN, Schema, UnsupportedCodecReason,
    canonical_links_from_refs, decode_payload_codec_header, decode_uvarint, encode_object_ref_into,
    is_draft_id, is_durable_id, validate_canonical_links,
};

mod example;
mod history;
mod vectors;

const CID: CidVersion = CidVersion::from_u8(0xf1);
const SHA256: HashAlgorithm = HashAlgorithm::from_u8(0xf2);
const ENVELOPE: EnvelopeVersion = EnvelopeVersion::from_u8(0xf3);
const HEADER: PayloadCodecHeader = PayloadCodecHeader::from_bytes([0xf4, 0xf5, 0, 0]);
const BOUNDS: ObjectBounds = ObjectBounds {
    max_decompressed_bytes: ObjectBounds::DRAFT_DEFAULT.max_raw_object_bytes
        - ENVELOPE_VERSION_LEN
        - MIN_LINK_COUNT_FRAMING_LEN
        - PayloadCodecHeader::WIRE_LEN,
    ..ObjectBounds::DRAFT_DEFAULT
};

#[derive(Debug, PartialEq, Eq)]
enum Error {
    Wire(ObjectError),
    DraftNotAllowed(u8),
    ResourceLimit { actual: usize, limit: usize },
    WrongEntityType,
}

impl From<ObjectError> for Error {
    fn from(value: ObjectError) -> Self {
        Self::Wire(value)
    }
}

type WireResult<T> = Result<T, Error>;

#[derive(Debug, PartialEq, Eq)]
struct Failure(u8, Error);

impl Failure {
    fn fault_attribution(&self) -> FaultAttribution {
        match self {
            Self(1, Error::Wire(error)) if error.is_peer_fault() => FaultAttribution::Peer,
            Self(1, _) => FaultAttribution::Unverifiable,
            _ => FaultAttribution::PostCid,
        }
    }
}

fn malformed(detail: &'static str) -> Error {
    ObjectError::MalformedEncoding { detail }.into()
}

// An unfamiliar non-draft identifier can be framed without being supported.
fn check_id(id: u8, binding: u8) -> WireResult<()> {
    if id == binding || is_durable_id(id) {
        Ok(())
    } else if is_draft_id(id) {
        Err(Error::DraftNotAllowed(id))
    } else {
        Err(malformed("reserved format identifier"))
    }
}

fn check_cid_header(bytes: &[u8]) -> WireResult<()> {
    let &[version, hash, len, ..] = bytes else {
        return Err(malformed("short CID header"));
    };
    check_id(version, CID.as_u8())?;
    check_id(hash, SHA256.as_u8())?;
    if hash == SHA256.as_u8() && usize::from(len) != SHA256_DIGEST_LEN {
        return Err(malformed("wrong SHA-256 digest length"));
    }
    Ok(())
}

fn cid_prefix(bytes: &[u8]) -> WireResult<(Cid, &[u8])> {
    check_cid_header(bytes)?;
    Ok(Cid::decode_prefix(bytes)?)
}

fn binary_cid(bytes: &[u8]) -> WireResult<Cid> {
    check_cid_header(bytes)?;
    Ok(Cid::from_canonical_bytes(bytes)?)
}

fn text_cid(text: &str) -> WireResult<Cid> {
    binary_cid(&Cid::decode_text_bytes(text)?)
}

fn hash_object(raw: &[u8]) -> WireResult<Cid> {
    if raw.len() > BOUNDS.max_raw_object_bytes {
        return Err(ObjectError::RawObjectTooLarge {
            actual: raw.len(),
            limit: BOUNDS.max_raw_object_bytes,
        }
        .into());
    }
    Ok(Cid::from_parts(CID, SHA256, &Sha256::digest(raw))?)
}

fn verify(expected: &Cid, raw: &[u8]) -> WireResult<()> {
    check_cid_header(expected.as_canonical_bytes())?;
    if expected.version() != CID {
        return Err(ObjectError::UnsupportedCidVersion {
            version: expected.version(),
        }
        .into());
    }
    if expected.hash_algorithm() != SHA256 {
        return Err(ObjectError::UnsupportedHashAlgorithm {
            algorithm: expected.hash_algorithm(),
        }
        .into());
    }
    let actual = hash_object(raw)?;
    if actual != *expected {
        return Err(ObjectError::CidMismatch {
            expected: expected.clone(),
            actual,
        }
        .into());
    }
    Ok(())
}

struct Envelope<'a> {
    links: Vec<Cid>,
    payload: &'a [u8],
}

/// Host boundary: only a bare CID, links and opaque bytes.
fn verify_envelope<'a>(expected: &Cid, raw: &'a [u8]) -> Result<Envelope<'a>, Failure> {
    verify(expected, raw).map_err(|e| Failure(1, e))?;
    parse_envelope(raw).map_err(|e| Failure(2, e))
}

fn bounded(count: u64, kind: BoundKind, limit: usize) -> WireResult<usize> {
    if count > limit as u64 {
        return Err(ObjectError::BoundsExceeded {
            kind,
            actual: usize::try_from(count).unwrap_or(usize::MAX),
            limit,
        }
        .into());
    }
    Ok(count as usize)
}

fn parse_envelope(raw: &[u8]) -> WireResult<Envelope<'_>> {
    let (&version, rest) = raw.split_first().ok_or(malformed("missing envelope"))?;
    check_id(version, ENVELOPE.as_u8())?;
    if version != ENVELOPE.as_u8() {
        return Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(version),
        }
        .into());
    }
    let (count, mut rest) = decode_uvarint(rest)?;
    let count = bounded(count, BoundKind::LinkCount, BOUNDS.max_links)?;
    if count > rest.len() / MIN_CID_WIRE_LEN {
        return Err(malformed("truncated link list"));
    }
    let mut links = Vec::with_capacity(count);
    for _ in 0..count {
        let (cid, tail) = cid_prefix(rest)?;
        links.push(cid);
        rest = tail;
    }
    validate_canonical_links(&links)?;
    Ok(Envelope {
        links,
        payload: rest,
    })
}

fn codec(payload: &[u8]) -> WireResult<(PayloadCodecHeader, &[u8])> {
    let (header, entity) = decode_payload_codec_header(payload)?;
    let stages = [
        CodecStage::PayloadCodecVersion,
        CodecStage::Serialization,
        CodecStage::Compression,
        CodecStage::Encryption,
    ];
    for ((id, expected), stage) in header
        .to_bytes()
        .into_iter()
        .zip(HEADER.to_bytes())
        .zip(stages)
    {
        check_id(id, expected)?;
        if id != expected {
            return Err(ObjectError::UnsupportedCodec {
                stage,
                id,
                reason: UnsupportedCodecReason::Unknown,
            }
            .into());
        }
    }
    Ok((header, entity))
}

fn checked_raw_len(links: &[Cid], actual: usize) -> WireResult<usize> {
    let overhead = envelope_prefix_encoded_len(links)
        .and_then(|n| n.checked_add(PayloadCodecHeader::WIRE_LEN))
        .ok_or(malformed("header length overflow"))?;
    let limit = BOUNDS
        .max_raw_object_bytes
        .checked_sub(overhead)
        .ok_or(malformed("envelope exceeds raw budget"))?;
    if actual > limit {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual,
            limit,
        }
        .into());
    }
    Ok(overhead + actual)
}

fn check_uuid(uuid: &[u8; 16]) -> WireResult<()> {
    if uuid[6] >> 4 != 4 || uuid[8] >> 6 != 2 {
        return Err(malformed("namespace must be a UUIDv4"));
    }
    Ok(())
}

struct Entity<'a> {
    schema: Schema<'a>,
    fields: &'a [u8],
    links: Vec<Cid>,
}

/// The application still has to select the exact schema and finish the read.
fn decode<'a>(
    reference: &ObjectRef,
    raw: &'a [u8],
    output_limit: usize,
) -> Result<Entity<'a>, Failure> {
    let envelope = verify_envelope(reference.cid(), raw)?;
    let (header, entity) = codec(envelope.payload).map_err(|e| Failure(3, e))?;
    header
        .check_object_ref(reference)
        .map_err(|e| Failure(4, e.into()))?;
    checked_raw_len(&envelope.links, entity.len()).map_err(|e| Failure(5, e))?;
    if entity.len() > output_limit {
        return Err(Failure(
            5,
            Error::ResourceLimit {
                actual: entity.len(),
                limit: output_limit,
            },
        ));
    }
    let (schema, fields) = Schema::decode_prefix(entity).map_err(|e| Failure(6, e.into()))?;
    check_uuid(&schema.namespace_uuid).map_err(|e| Failure(6, e))?;
    Ok(Entity {
        schema,
        fields,
        links: envelope.links,
    })
}

impl Entity<'_> {
    fn finish(&self, rest: &[u8], required: &[ObjectRef]) -> WireResult<()> {
        if !rest.is_empty() {
            return Err(malformed("trailing entity fields"));
        }
        verify_required_links(&self.links, required.iter().map(ObjectRef::cid))?;
        Ok(())
    }
}

fn reference_prefix(bytes: &[u8]) -> WireResult<(ObjectRef, &[u8])> {
    match bytes.split_first() {
        Some((&OBJECT_REF_TAG_PUBLIC, rest)) => {
            let (cid, tail) = cid_prefix(rest)?;
            Ok((ObjectRef::public(cid), tail))
        }
        Some((&OBJECT_REF_TAG_KEYED, _)) => Err(ObjectError::KeyInPlaintext.into()),
        _ => Err(malformed("missing or invalid reference tag")),
    }
}

fn check_public(reference: &ObjectRef) -> WireResult<()> {
    if reference.is_keyed() {
        return Err(ObjectError::KeyInPlaintext.into());
    }
    check_cid_header(reference.cid().as_canonical_bytes())
}

fn append_reference(reference: &ObjectRef, out: &mut Vec<u8>) -> WireResult<()> {
    check_public(reference)?;
    let len = 1 + reference.cid().as_canonical_bytes().len();
    checked_raw_len(&[], out.len().saturating_add(len))?;
    encode_object_ref_into(reference, out);
    Ok(())
}

/// The schema writer supplies canonical fields and every required occurrence,
/// not a precomputed link list. Mentions never contribute links.
fn encode(schema: Schema<'_>, fields: &[u8], required: &[ObjectRef]) -> WireResult<(Cid, Vec<u8>)> {
    check_uuid(&schema.namespace_uuid)?;
    let mut prefix = Vec::new();
    schema.encode_prefix(&mut prefix)?;
    let len = prefix
        .len()
        .checked_add(fields.len())
        .ok_or(malformed("entity too large"))?;
    checked_raw_len(&[], len)?;
    if required.len() > fields.len() / (1 + MIN_CID_WIRE_LEN) {
        return Err(malformed("references cannot fit in fields"));
    }
    for reference in required {
        check_public(reference)?;
    }
    let links = canonical_links_from_refs(required);
    bounded(links.len() as u64, BoundKind::LinkCount, BOUNDS.max_links)?;
    let mut raw = Vec::with_capacity(checked_raw_len(&links, len)?);
    append_envelope_prefix(ENVELOPE, &links, &mut raw);
    raw.extend_from_slice(&HEADER.to_bytes());
    raw.extend_from_slice(&prefix);
    raw.extend_from_slice(fields);
    Ok((hash_object(&raw)?, raw))
}
