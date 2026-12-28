//! Original citations are confined to `library-replay`. Select the layout
//! per verified object and share the field codecs with the Stage 1 fixture.

use collective_object::{
    CompressionCodec, DecodedObject, EncodedObject, FormatPolicy, ObjectBounds, ObjectError,
    ObjectRef, SerializationCodec as Codec, WriteEncryption, canonical_links_from_refs,
    decode_object_with_serializations, encode_object_with_serialization,
};

use crate::fixture::{
    LibraryEntity, decode_book_fields, decode_collection_fields, decode_library_entity,
    decode_page_fields,
};

const PAGE_TAGS: [u8; 2] = [0x82, 0x81];
const BOOK_TAGS: [u8; 2] = [0x83, 0x81];
const COLLECTION_TAGS: [u8; 2] = [0x84, 0x81];

/// Select the writer layout independently for each fixture object.
#[derive(Clone, Copy)]
pub(crate) enum LibraryFormat {
    Legacy,
    NamespacedV1,
}

impl LibraryFormat {
    pub(crate) fn encode_object(
        self,
        entity: &LibraryEntity,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        if let Self::NamespacedV1 = self {
            return entity.encode_object(compression, encryption, bounds, policy);
        }
        let refs = entity.checked_refs(!matches!(encryption, WriteEncryption::None))?;
        let tags = match entity {
            LibraryEntity::Page(_) => PAGE_TAGS,
            LibraryEntity::Book(_) => BOOK_TAGS,
            LibraryEntity::Collection(_) => COLLECTION_TAGS,
        };
        let mut bytes = tags.to_vec();
        entity.encode_fields(&mut bytes);
        encode_object_with_serialization(
            &canonical_links_from_refs(refs),
            &bytes,
            Codec::DRAFT_CANONICAL_V1,
            compression,
            encryption,
            bounds,
            policy,
        )
    }
}

impl LibraryEntity {
    /// The opt-in reader retains original citations. Only the declared,
    /// verified layout selects which identity to check.
    pub(crate) fn decode_object(
        reference: &ObjectRef,
        raw: &[u8],
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<(DecodedObject, Self), ObjectError> {
        let decoded = decode_object_with_serializations(
            reference.cid(),
            raw,
            reference.key(),
            &[Codec::DRAFT_CANONICAL_V1, Codec::DRAFT_NAMESPACED_V1],
            bounds,
            policy,
        )?;
        let header = decoded.codec_header();
        let entity = match header.serialization() {
            Codec::DRAFT_NAMESPACED_V1 => decode_library_entity(reference.cid(), &decoded, bounds)?,
            Codec::DRAFT_CANONICAL_V1 => {
                let entity = match decoded.entity_bytes().split_first_chunk::<2>() {
                    Some((&PAGE_TAGS, fields)) => Self::Page(decode_page_fields(fields)?),
                    Some((&BOOK_TAGS, fields)) => Self::Book(decode_book_fields(fields, bounds)?),
                    Some((&COLLECTION_TAGS, fields)) => {
                        Self::Collection(decode_collection_fields(fields, bounds)?)
                    }
                    _ => {
                        return Err(ObjectError::MalformedEncoding {
                            detail: "expected an original library type and version",
                        });
                    }
                };
                decoded.verify_required_refs(entity.checked_refs(header.is_encrypted())?)?;
                entity
            }
            _ => unreachable!("serialization checked before decryption"),
        };
        Ok((decoded, entity))
    }
}
