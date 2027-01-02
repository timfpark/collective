//! Application-side entity contracts for the read-only filesystem.
//!
//! Callers supply exact object bytes by CID to [`draft::reader`] or in-memory
//! entries for [`draft::snapshot`] construction. Only applications know which
//! schemas they understand and which references are required (ADR 0016).

use std::fmt;

use collective_object::{Cid, FaultAttribution, ObjectError, ObjectRef};

pub mod draft;
#[cfg(test)]
mod public_v1;

pub use collective_object::Schema;

/// Enumerate all required child fields, including repeated and nested
/// references. Exclude bare CID mentions. A leaf returns an empty iterator.
pub trait RequiredRefs {
    fn required_refs(&self) -> impl Iterator<Item = &ObjectRef>;
}

/// Reading an unsupported schema is distinct from a malformed encoding or
/// a disagreement between the decoded references and the visible links.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntityError {
    Object(ObjectError),
    UnsupportedSchema {
        cid: Cid,
        namespace_uuid: [u8; 16],
        entity_type: String,
        schema_version: u64,
    },
    /// The application supplied more than one decoder for the same triple.
    ConflictingDecoders {
        schema: Schema<'static>,
    },
}

impl EntityError {
    #[must_use]
    pub fn fault_attribution(&self) -> FaultAttribution {
        match self {
            Self::Object(error) => error.fault_attribution(),
            Self::UnsupportedSchema { .. } | Self::ConflictingDecoders { .. } => {
                FaultAttribution::PostCid
            }
        }
    }
}

impl From<ObjectError> for EntityError {
    fn from(error: ObjectError) -> Self {
        Self::Object(error)
    }
}

impl fmt::Display for EntityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Object(error) => error.fmt(f),
            Self::UnsupportedSchema {
                cid,
                namespace_uuid,
                entity_type,
                schema_version,
            } => write!(
                f,
                "unsupported schema for {cid}: {:032x}/{entity_type} v{schema_version}",
                u128::from_be_bytes(*namespace_uuid)
            ),
            Self::ConflictingDecoders { schema } => {
                write!(f, "conflicting decoders for {schema:?}")
            }
        }
    }
}

impl std::error::Error for EntityError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Object(error) => Some(error),
            _ => None,
        }
    }
}
