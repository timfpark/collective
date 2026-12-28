//! Draft history identities and head target dispatch (ADRs 0013 and 0016).

use super::wire::decode_commit_fields;
use super::{Commit, CommitBounds, verify_commit_codec, verify_commit_links};
use crate::wire::decode_access_envelope_fields;
use crate::{
    ACCESS_ENVELOPE_V1, AccessEnvelope, CORE_NAMESPACE_UUID, Cid, FormatPolicy, ObjectBounds,
    ObjectError, Schema, decode_object,
};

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

/// A verified, keyless head target. A wrapped commit still requires a grant
/// for the exact target CID and independent verification of the commit.
pub enum HeadTarget {
    Commit(Commit),
    AccessEnvelope(AccessEnvelope),
}

/// Verify a head target without knowing its kind or holding a reader key.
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
    let decoded = decode_object(expected_cid, raw_bytes, None, object_bounds, policy)?;
    let (schema, fields) = Schema::decode_prefix(decoded.entity_bytes())?;
    match schema {
        COMMIT_V1 => {
            commit_bounds.validate()?;
            let commit = decode_commit_fields(fields, commit_bounds)?;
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
