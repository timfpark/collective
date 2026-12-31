//! History identities and draft head target dispatch (ADRs 0013, 0016 and 0027).

use super::wire::{decode_commit_fields, decode_history_index_fields};
use super::{
    Commit, CommitBounds, HistoryIndex, verify_commit_codec, verify_commit_links,
    verify_history_index_links,
};
use crate::wire::decode_access_envelope_fields;
use crate::{
    ACCESS_ENVELOPE_V1, AccessEnvelope, CORE_NAMESPACE_UUID, Cid, DURABLE_CORE_NAMESPACE_UUID,
    FormatPolicy, ObjectBounds, ObjectEnvelope, ObjectError, Schema, SerializationCodec,
    decode_object_with_serialization,
};

/// Simulation draft, not the public v1 identity.
pub const COMMIT_V1: Schema<'static> = Schema {
    namespace_uuid: CORE_NAMESPACE_UUID,
    entity_type: "commit",
    schema_version: 1,
};

/// Simulation draft, not the public v1 identity.
pub const HISTORY_INDEX_V1: Schema<'static> = Schema {
    namespace_uuid: CORE_NAMESPACE_UUID,
    entity_type: "history-index",
    schema_version: 1,
};

/// Frozen public commit, with no time or author.
pub const PUBLIC_COMMIT_V1: Schema<'static> = Schema {
    namespace_uuid: DURABLE_CORE_NAMESPACE_UUID,
    entity_type: "commit",
    schema_version: 1,
};

/// Frozen public archive page, separate from commit ancestry.
pub const PUBLIC_HISTORY_INDEX_V1: Schema<'static> = Schema {
    namespace_uuid: DURABLE_CORE_NAMESPACE_UUID,
    entity_type: "history-index",
    schema_version: 1,
};

pub(super) enum PublicHistory {
    Commit(Commit),
    Index(HistoryIndex),
}

impl PublicHistory {
    // Check the object's actual schema, fields and links before checking
    // the requested role. A malformed page is not a valid misplaced page.
    pub(super) fn decode(
        cid: &Cid,
        bytes: &[u8],
        envelope: Option<&ObjectEnvelope>,
        object_bounds: &ObjectBounds,
        commit_bounds: &CommitBounds,
    ) -> Result<Self, ObjectError> {
        let policy = FormatPolicy::DurableOnly;
        commit_bounds.validate()?;
        if cid.is_draft() {
            return Err(ObjectError::MalformedEncoding {
                detail: "draft CID for a public history entity",
            });
        }
        object_bounds.check_entity_size(bytes.len(), 0, policy)?;
        let (schema, fields) = Schema::decode_public_prefix(bytes)?;
        match schema {
            PUBLIC_COMMIT_V1 => {
                let commit = decode_commit_fields(fields, commit_bounds, policy)?;
                if let Some(envelope) = envelope {
                    verify_commit_links(envelope, &commit)?;
                }
                Ok(Self::Commit(commit))
            }
            PUBLIC_HISTORY_INDEX_V1 => {
                let index =
                    decode_history_index_fields(fields, object_bounds, commit_bounds, policy)?;
                if let Some(envelope) = envelope {
                    verify_history_index_links(envelope, &index)?;
                }
                Ok(Self::Index(index))
            }
            other => Err(other.unsupported(cid)),
        }
    }

    pub(super) fn into_commit(self) -> Result<Commit, ObjectError> {
        match self {
            Self::Commit(commit) => Ok(commit),
            Self::Index(_) => Err(ObjectError::WrongEntityType),
        }
    }

    pub(super) fn into_index(self) -> Result<HistoryIndex, ObjectError> {
        match self {
            Self::Index(index) => Ok(index),
            Self::Commit(_) => Err(ObjectError::WrongEntityType),
        }
    }
}

/// A verified, keyless head target. A wrapped commit still requires a grant
/// for the exact target CID and independent verification of the commit.
pub enum HeadTarget {
    Commit(Commit),
    AccessEnvelope(AccessEnvelope),
}

/// Verify a draft head target without knowing its kind or holding a reader key.
/// For public collection v1, use [`crate::public_collection::Reader`] instead.
/// Check the serialization before permissions, then select one
/// field decoder. An encrypted outer object yields [`ObjectError::MissingPermission`];
/// a well-formed but unknown triple yields [`ObjectError::UnsupportedSchema`].
/// As with [`super::decode_commit_object`], verify author assertions separately.
pub fn decode_head_target_object(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<HeadTarget, ObjectError> {
    let decoded = decode_object_with_serialization(
        expected_cid,
        raw_bytes,
        None,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        object_bounds,
        policy,
    )?;
    let (schema, fields) = Schema::decode_prefix(decoded.entity_bytes())?;
    match schema {
        COMMIT_V1 => {
            commit_bounds.validate()?;
            let commit = decode_commit_fields(fields, commit_bounds, policy)?;
            verify_commit_codec(&decoded.codec_header(), &commit)?;
            verify_commit_links(decoded.envelope(), &commit)?;
            Ok(HeadTarget::Commit(commit))
        }
        ACCESS_ENVELOPE_V1 => {
            let access = decode_access_envelope_fields(fields, object_bounds)?;
            access.validate_at_depth(1)?;
            decoded.verify_required_links(access.required_links().iter())?;
            Ok(HeadTarget::AccessEnvelope(access))
        }
        _ => Err(schema.unsupported(expected_cid)),
    }
}
