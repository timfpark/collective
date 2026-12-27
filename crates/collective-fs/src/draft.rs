//! Non-durable `draft-entity-v0` framing and application field codecs.
//! See [`directory`] and [`mod@file`] for individual objects, [`reader`] for
//! verified paths and [`snapshot`] for building a public filesystem in memory.

use std::collections::BTreeMap;

use collective_object::{
    CidVersion, CompressionCodec, EncodedObject, FormatPolicy, ObjectBounds, ObjectError,
    ObjectRef, SerializationCodec, WriteEncryption, canonical_links_from_refs,
    decode_object_with_serialization, decode_uvarint, encode_object_with_serialization,
    encode_uvarint,
};
use zeroize::Zeroizing;

use crate::{EntityError, RequiredRefs, Schema};

pub mod catalog;
pub mod directory;
pub mod file;
pub mod file_index;
pub mod reader;
pub mod snapshot;

/// Shared by the draft filesystem schemas, not other applications.
pub const FS_NAMESPACE_UUID: [u8; 16] = 0xe37cce6b_9a64_4e45_b790_f50720473168_u128.to_be_bytes();

pub const MAX_PATH_BYTES: usize = 4_096;
pub const MAX_PATH_COMPONENTS: usize = 64;

const SERIALIZATION: SerializationCodec = SerializationCodec::DRAFT_NAMESPACED_V1;

/// Check a nonempty relative path in full before returning its first name.
/// Callers can use this before selecting a reader or contacting a peer.
pub fn path_components(path: &str) -> Result<impl Iterator<Item = &str>, ObjectError> {
    if path.len() > MAX_PATH_BYTES {
        return Err(ObjectError::MalformedEncoding {
            detail: "relative path exceeds 4096 bytes",
        });
    }
    let names = path.split('/');
    for (depth, name) in names.clone().enumerate() {
        if depth >= MAX_PATH_COMPONENTS {
            return Err(ObjectError::MalformedEncoding {
                detail: "relative path exceeds 64 components",
            });
        }
        directory::validate_name(name)?;
    }
    Ok(names)
}

/// Writers own the canonical field encoding. Retaining an older decoder
/// does not require retaining its writer.
pub trait EncodeEntity: RequiredRefs {
    fn schema(&self) -> Schema<'_>;

    /// Validate field bounds and append just the fields after the prefix.
    fn encode_fields(&self, out: &mut Vec<u8>) -> Result<(), ObjectError>;
}

/// Check field bounds and canonical encodings, then return the original
/// fields and the unconsumed input. Do not fetch or verify children here.
pub type FieldDecoder<T> = fn(&[u8]) -> Result<(T, &[u8]), ObjectError>;

/// One built-in decoder. Convert to a newer application view only after
/// [`decode_entity`] has verified the original fields' required links.
pub struct Decoder<T> {
    pub schema: Schema<'static>,
    pub decode_fields: FieldDecoder<T>,
}

// A known but misplaced schema is a writer error, not an unknown schema.
fn wrong_kind<T>(schema: Schema<'static>) -> Decoder<T> {
    Decoder {
        schema,
        decode_fields: |_| {
            Err(ObjectError::MalformedEncoding {
                detail: "filesystem object does not match the required kind",
            })
        },
    }
}

fn require_draft(policy: FormatPolicy) -> Result<(), ObjectError> {
    if !policy.allows_draft() {
        return Err(ObjectError::UnsupportedCidVersion {
            version: CidVersion::DRAFT_V1,
        });
    }
    Ok(())
}

/// Encode one entity, preserving field order and multiplicity in the payload
/// but exposing only sorted, distinct bare CIDs in the envelope.
pub fn encode_entity(
    entity: &impl EncodeEntity,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    require_draft(policy)?;
    let schema = entity.schema();
    schema.validate()?;
    check_refs(entity, !matches!(encryption, WriteEncryption::None))?;
    let links = canonical_links_from_refs(entity.required_refs());

    let mut bytes = Zeroizing::new(Vec::new());
    bytes.extend_from_slice(&schema.namespace_uuid);
    encode_uvarint(schema.entity_type.len() as u64, &mut bytes);
    bytes.extend_from_slice(schema.entity_type.as_bytes());
    encode_uvarint(schema.schema_version, &mut bytes);
    entity.encode_fields(&mut bytes)?;
    encode_object_with_serialization(
        &links,
        &bytes,
        SERIALIZATION,
        compression,
        encryption,
        &ObjectBounds::DRAFT_DEFAULT,
        policy,
    )
}

/// Verify the expected object before reading its schema. Select one exact
/// decoder, with no fallback to another namespace, version or serialization.
/// No child fetches are needed to check the decoded references.
pub fn decode_entity<T: RequiredRefs>(
    reference: &ObjectRef,
    raw_bytes: &[u8],
    decoders: &[Decoder<T>],
    policy: FormatPolicy,
) -> Result<T, EntityError> {
    decode_bounded(
        reference,
        raw_bytes,
        decoders,
        &ObjectBounds::DRAFT_DEFAULT,
        policy,
    )
}

fn decode_bounded<T: RequiredRefs>(
    reference: &ObjectRef,
    raw_bytes: &[u8],
    decoders: &[Decoder<T>],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<T, EntityError> {
    let decoded = decode_object_with_serialization(
        reference.cid(),
        raw_bytes,
        reference.key(),
        SERIALIZATION,
        bounds,
        policy,
    )?;
    let (envelope, header, bytes) = decoded.into_parts();
    let bytes = Zeroizing::new(bytes);
    let (schema, fields) = decode_prefix(&bytes)?;
    let mut matching = decoders.iter().filter(|decoder| decoder.schema == schema);
    let Some(decoder) = matching.next() else {
        return Err(EntityError::UnsupportedSchema {
            cid: reference.cid().clone(),
            namespace_uuid: schema.namespace_uuid,
            entity_type: schema.entity_type.to_owned(),
            schema_version: schema.schema_version,
        });
    };
    if matching.next().is_some() {
        return Err(EntityError::ConflictingDecoders {
            schema: decoder.schema,
        });
    }

    let (entity, remaining) = (decoder.decode_fields)(fields)?;
    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after entity fields",
        }
        .into());
    }
    check_refs(&entity, header.is_encrypted())?;
    envelope.verify_required_refs(entity.required_refs())?;
    Ok(entity)
}

fn decode_prefix(bytes: &[u8]) -> Result<(Schema<'_>, &[u8]), ObjectError> {
    let (uuid, rest) = bytes
        .split_first_chunk()
        .ok_or(ObjectError::MalformedEncoding {
            detail: "truncated namespace UUID",
        })?;
    let (len, rest) = decode_uvarint(rest)?;
    if !(1..=Schema::MAX_TYPE_BYTES as u64).contains(&len) {
        return Err(ObjectError::MalformedEncoding {
            detail: "entity type length must be 1 to 64 bytes",
        });
    }
    let (name, rest) =
        rest.split_at_checked(len as usize)
            .ok_or(ObjectError::MalformedEncoding {
                detail: "truncated entity type",
            })?;
    let (schema_version, fields) = decode_uvarint(rest)?;
    let schema = Schema {
        namespace_uuid: *uuid,
        entity_type: str::from_utf8(name).map_err(|_| ObjectError::MalformedEncoding {
            detail: "entity type is not ASCII",
        })?,
        schema_version,
    };
    schema.validate()?;
    Ok((schema, fields))
}

fn check_refs(entity: &impl RequiredRefs, encrypted: bool) -> Result<(), ObjectError> {
    let mut seen = BTreeMap::new();
    for child in entity.required_refs() {
        if !encrypted && child.is_keyed() {
            return Err(ObjectError::KeyInPlaintext);
        }
        if encrypted
            && let Some(previous) = seen.insert(child.cid(), child)
            && previous != child
        {
            return Err(ObjectError::MalformedEncoding {
                detail: "references to the same CID disagree on tag or key",
            });
        }
    }
    Ok(())
}
