//! Draft history identities and reader compatibility (ADR 0016).

use crate::pipeline::decode_object_with_serializations;
use crate::{
    CORE_NAMESPACE_UUID, CodecStage, DecodedObject, FormatPolicy, ObjectBounds, ObjectError,
    ObjectRef, Schema, SerializationCodec, UnsupportedCodecReason,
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

/// One draft layout for new commits and index pages. As a reader, the newer
/// format also understands original citations. Each object selects its own
/// layout from its verified codec header, not the format of the referring object.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HistoryFormat {
    /// Original one-byte entity tags and signing transcript.
    #[default]
    Legacy,
    /// Core namespace, `commit` v1 and `history-index` v1.
    NamespacedV1,
}

impl HistoryFormat {
    #[must_use]
    pub const fn serialization(self) -> SerializationCodec {
        match self {
            Self::Legacy => SerializationCodec::DRAFT_CANONICAL_V1,
            Self::NamespacedV1 => SerializationCodec::DRAFT_NAMESPACED_V1,
        }
    }

    pub(super) const fn supported(self) -> &'static [SerializationCodec] {
        match self {
            Self::Legacy => &[SerializationCodec::DRAFT_CANONICAL_V1],
            Self::NamespacedV1 => &[
                SerializationCodec::DRAFT_CANONICAL_V1,
                SerializationCodec::DRAFT_NAMESPACED_V1,
            ],
        }
    }

    /// Check an explicitly constructed value before saving it. Never change
    /// its format under an existing author assertion.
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
