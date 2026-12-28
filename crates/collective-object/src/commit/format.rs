//! Draft history identities and head target dispatch (ADRs 0013 and 0016).

use super::wire::{DRAFT_COMMIT_ENTITY_TYPE, DRAFT_COMMIT_SCHEMA_VERSION_V1, decode_commit_fields};
use super::{Commit, CommitBounds, verify_commit_codec, verify_commit_links};
use crate::pipeline::decode_object_with_serializations;
use crate::wire::{
    DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE, DRAFT_ACCESS_ENVELOPE_SCHEMA_VERSION,
    decode_access_envelope_fields,
};
use crate::{
    ACCESS_ENVELOPE_V1, AccessEnvelope, CORE_NAMESPACE_UUID, Cid, CoreFormat, DecodedObject,
    FormatPolicy, ObjectBounds, ObjectError, ObjectRef, Schema, SerializationCodec,
};

/// Layout selection for commits and history indexes.
pub use crate::entity::CoreFormat as HistoryFormat;

pub const COMMIT_V1: Schema<'static> = Schema {
    namespace_uuid: CORE_NAMESPACE_UUID,
    entity_type: "commit",
    schema_version: 1,
};

pub const HISTORY_INDEX_V1: Schema<'static> = Schema {
    namespace_uuid: CORE_NAMESPACE_UUID,
    entity_type: "history-index",
    schema_version: 1,
};

impl HistoryFormat {
    /// Check steps 1-5 for the referenced data root, including key agreement.
    /// Only the application can check the root's schema and required links.
    pub fn decode_data_root(
        self,
        root: &ObjectRef,
        raw_bytes: &[u8],
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<DecodedObject, ObjectError> {
        decode_object_with_serializations(
            root.cid(),
            raw_bytes,
            root.key(),
            self.supported(),
            bounds,
            policy,
        )
    }
}

/// A verified, keyless head target. A wrapped commit still requires a grant
/// for the exact target CID and independent verification of the commit.
pub enum HeadTarget {
    Commit(Commit),
    AccessEnvelope(AccessEnvelope),
}

/// Verify a head target without knowing its kind or holding a reader key.
/// `history` and `access` enable their respective schemas independently.
/// Check their supported serializations before permissions, then select one
/// field decoder. An encrypted outer object yields [`ObjectError::MissingPermission`];
/// a well-formed but disabled or unknown triple yields [`ObjectError::UnsupportedSchema`].
/// As with [`super::decode_commit_object`], verify author assertions separately.
pub fn decode_head_target_object(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    history: HistoryFormat,
    access: CoreFormat,
    object_bounds: &ObjectBounds,
    commit_bounds: &CommitBounds,
    policy: FormatPolicy,
) -> Result<HeadTarget, ObjectError> {
    let reader = match (history, access) {
        (CoreFormat::Legacy, CoreFormat::Legacy) => CoreFormat::Legacy,
        _ => CoreFormat::NamespacedV1,
    };
    let decoded = decode_object_with_serializations(
        expected_cid,
        raw_bytes,
        None,
        reader.supported(),
        object_bounds,
        policy,
    )?;
    let commit = |format, fields: &[u8]| {
        commit_bounds.validate()?;
        let value = decode_commit_fields(format, fields, commit_bounds)?;
        verify_commit_codec(&decoded.codec_header(), &value)?;
        verify_commit_links(decoded.envelope(), &value)?;
        Ok(HeadTarget::Commit(value))
    };
    let envelope = |format, fields: &[u8]| {
        let value = decode_access_envelope_fields(format, fields, object_bounds)?;
        value.validate_at_depth(1)?;
        decoded.verify_required_links(value.required_links().iter())?;
        Ok(HeadTarget::AccessEnvelope(value))
    };
    let bytes = decoded.entity_bytes();
    match decoded.codec_header().serialization() {
        SerializationCodec::DRAFT_CANONICAL_V1 => match bytes {
            [
                DRAFT_COMMIT_ENTITY_TYPE,
                DRAFT_COMMIT_SCHEMA_VERSION_V1,
                fields @ ..,
            ] => commit(CoreFormat::Legacy, fields),
            [
                DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE,
                DRAFT_ACCESS_ENVELOPE_SCHEMA_VERSION,
                fields @ ..,
            ] => envelope(CoreFormat::Legacy, fields),
            _ => Err(ObjectError::MalformedEncoding {
                detail: "expected a legacy Commit or AccessEnvelope header",
            }),
        },
        SerializationCodec::DRAFT_NAMESPACED_V1 => {
            let (schema, fields) = Schema::decode_prefix(bytes)?;
            match schema {
                COMMIT_V1 if history == CoreFormat::NamespacedV1 => commit(history, fields),
                ACCESS_ENVELOPE_V1 if access == CoreFormat::NamespacedV1 => {
                    envelope(access, fields)
                }
                _ => Err(schema.unsupported(expected_cid)),
            }
        }
        _ => unreachable!("serialization checked at step 3"),
    }
}
