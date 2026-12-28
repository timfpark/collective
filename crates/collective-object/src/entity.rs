//! Shared `draft-entity-v0` framing. Applications select their own decoders
//! and check the required children only after an exact schema match.

use alloc::boxed::Box;
use alloc::vec::Vec;

use crate::{
    Cid, CodecStage, ObjectError, SerializationCodec, UnsupportedCodecReason, UnsupportedSchema,
    decode_uvarint, encode_uvarint,
};

/// Collective's core draft namespace, in network byte order. Not a codec ID.
pub const CORE_NAMESPACE_UUID: [u8; 16] = 0xd767acf7_bf5c_45e5_885c_6dc4fd70e5d7_u128.to_be_bytes();

/// Draft layout for one family of core entities. The newer reader also
/// understands original citations. A child never inherits its parent's layout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CoreFormat {
    /// Original one-byte entity and version tags.
    #[default]
    Legacy,
    /// Exact core namespace, type name and schema version.
    NamespacedV1,
}

impl CoreFormat {
    #[must_use]
    pub const fn serialization(self) -> SerializationCodec {
        match self {
            Self::Legacy => SerializationCodec::DRAFT_CANONICAL_V1,
            Self::NamespacedV1 => SerializationCodec::DRAFT_NAMESPACED_V1,
        }
    }

    pub(crate) const fn supported(self) -> &'static [SerializationCodec] {
        match self {
            Self::Legacy => &[SerializationCodec::DRAFT_CANONICAL_V1],
            Self::NamespacedV1 => &[
                SerializationCodec::DRAFT_CANONICAL_V1,
                SerializationCodec::DRAFT_NAMESPACED_V1,
            ],
        }
    }

    /// Check an explicitly constructed value before saving it. Never change
    /// its format under an existing citation or author assertion.
    pub fn check_supported(self, format: Self) -> Result<(), ObjectError> {
        if !self.supported().contains(&format.serialization()) {
            return Err(ObjectError::UnsupportedCodec {
                stage: CodecStage::Serialization,
                id: format.serialization().as_u8(),
                reason: UnsupportedCodecReason::Unknown,
            });
        }
        Ok(())
    }
}

/// An application's exact decoder identity, independent of storage codecs.
/// Generate one UUIDv4 per namespace, not per object or application release.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Schema<'a> {
    pub namespace_uuid: [u8; 16],
    pub entity_type: &'a str,
    pub schema_version: u64,
}

impl<'a> Schema<'a> {
    /// Inclusive limit on the local ASCII name, not the namespace's display name.
    pub const MAX_TYPE_BYTES: usize = 64;

    /// Require `[a-z][a-z0-9-]*` and a positive version. Never normalize names
    /// or interpret UUID octets or version numbers as serialization identifiers.
    pub fn validate(&self) -> Result<(), ObjectError> {
        let name = self.entity_type.as_bytes();
        if !(1..=Self::MAX_TYPE_BYTES).contains(&name.len())
            || !name[0].is_ascii_lowercase()
            || !name
                .iter()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-'))
        {
            return Err(ObjectError::MalformedEncoding {
                detail: "entity type must match [a-z][a-z0-9-]{0,63}",
            });
        }
        if self.schema_version == 0 {
            return Err(ObjectError::MalformedEncoding {
                detail: "schema version must be positive",
            });
        }
        Ok(())
    }

    /// Validate and append the canonical prefix, without any entity fields.
    pub fn encode_prefix(&self, out: &mut Vec<u8>) -> Result<(), ObjectError> {
        self.validate()?;
        out.extend_from_slice(&self.namespace_uuid);
        encode_uvarint(self.entity_type.len() as u64, out);
        out.extend_from_slice(self.entity_type.as_bytes());
        encode_uvarint(self.schema_version, out);
        Ok(())
    }

    /// Parse just the bounded prefix of an already verified namespaced entity.
    pub fn decode_prefix(bytes: &'a [u8]) -> Result<(Self, &'a [u8]), ObjectError> {
        let (uuid, rest) = bytes
            .split_first_chunk()
            .ok_or(ObjectError::MalformedEncoding {
                detail: "truncated namespace UUID",
            })?;
        let (len, rest) = decode_uvarint(rest)?;
        if !(1..=Self::MAX_TYPE_BYTES as u64).contains(&len) {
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
        let schema = Self {
            namespace_uuid: *uuid,
            entity_type: str::from_utf8(name).map_err(|_| ObjectError::MalformedEncoding {
                detail: "entity type is not ASCII",
            })?,
            schema_version,
        };
        schema.validate()?;
        Ok((schema, fields))
    }

    /// Return fields only for this exact schema. Never inspect an unknown body.
    pub fn fields<'b>(&self, cid: &Cid, bytes: &'b [u8]) -> Result<&'b [u8], ObjectError> {
        let (actual, fields) = Schema::decode_prefix(bytes)?;
        if actual != *self {
            return Err(actual.unsupported(cid));
        }
        Ok(fields)
    }

    /// Report the full verified identity when no application decoder matches.
    #[must_use]
    pub fn unsupported(self, cid: &Cid) -> ObjectError {
        ObjectError::UnsupportedSchema(Box::new(UnsupportedSchema {
            cid: cid.clone(),
            namespace_uuid: self.namespace_uuid,
            entity_type: self.entity_type.into(),
            schema_version: self.schema_version,
        }))
    }
}
