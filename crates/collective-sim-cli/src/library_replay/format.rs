//! Opt-in `draft-namespaced-library-v0`. A layout belongs to one object,
//! not to its parent, an entire collection or the simulation seed.
//!
//! Bootstrap evidence hashes `fixture.rs` itself. Its typed codecs own the
//! common fields but take a two-byte header. Adapt that interface in memory
//! only, after exact dispatch. Never hash or store the adapted reader input.

use std::collections::BTreeMap;

use collective_object::{
    CompressionCodec, DecodedObject, EncodedObject, FormatPolicy, ObjectBounds, ObjectError,
    ObjectRef, Schema, SerializationCodec as Codec, WriteEncryption, canonical_links_from_refs,
    decode_object_with_serializations, encode_object_with_serialization,
};

use crate::fixture::{
    Book, Collection, DRAFT_BOOK_ENTITY_TYPE, DRAFT_BOOK_SCHEMA_VERSION_V1,
    DRAFT_COLLECTION_ENTITY_TYPE, DRAFT_COLLECTION_SCHEMA_VERSION_V1, DRAFT_PAGE_ENTITY_TYPE,
    DRAFT_PAGE_SCHEMA_VERSION_V1, Page, decode_book, decode_collection, decode_page, encode_book,
    encode_collection, encode_page,
};

const PAGE_TAGS: [u8; 2] = [DRAFT_PAGE_ENTITY_TYPE, DRAFT_PAGE_SCHEMA_VERSION_V1];
const BOOK_TAGS: [u8; 2] = [DRAFT_BOOK_ENTITY_TYPE, DRAFT_BOOK_SCHEMA_VERSION_V1];
const COLLECTION_TAGS: [u8; 2] = [
    DRAFT_COLLECTION_ENTITY_TYPE,
    DRAFT_COLLECTION_SCHEMA_VERSION_V1,
];

const fn schema(entity_type: &'static str) -> Schema<'static> {
    Schema {
        namespace_uuid: 0xed9d3adb_e0e5_496f_a443_bbbeb834887c_u128.to_be_bytes(),
        entity_type,
        schema_version: 1,
    }
}

const PAGE_V1: Schema<'static> = schema("page");
const BOOK_V1: Schema<'static> = schema("book");
const COLLECTION_V1: Schema<'static> = schema("collection");

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LibraryEntity {
    Page(Page),
    Book(Book),
    Collection(Collection),
}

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
        let refs = entity.required_refs();
        check_capabilities(&refs, !matches!(encryption, WriteEncryption::None))?;
        let (schema, tags, original) = match entity {
            LibraryEntity::Page(page) => (PAGE_V1, PAGE_TAGS, encode_page(page)),
            LibraryEntity::Book(book) => (BOOK_V1, BOOK_TAGS, encode_book(book)),
            LibraryEntity::Collection(collection) => (
                COLLECTION_V1,
                COLLECTION_TAGS,
                encode_collection(collection),
            ),
        };
        let (codec, bytes) = match self {
            Self::Legacy => (Codec::DRAFT_CANONICAL_V1, original),
            Self::NamespacedV1 => {
                let fields =
                    original
                        .strip_prefix(&tags)
                        .ok_or(ObjectError::MalformedEncoding {
                            detail: "unexpected library field codec header",
                        })?;
                let mut bytes = Vec::new();
                schema.encode_prefix(&mut bytes)?;
                bytes.extend_from_slice(fields);
                (Codec::DRAFT_NAMESPACED_V1, bytes)
            }
        };
        encode_object_with_serialization(
            &canonical_links_from_refs(refs),
            &bytes,
            codec,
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
        let bytes = decoded.entity_bytes();
        let entity = match header.serialization() {
            Codec::DRAFT_CANONICAL_V1 => match bytes.split_first_chunk::<2>() {
                Some((&PAGE_TAGS, _)) => Self::Page(decode_page(bytes, bounds, policy)?),
                Some((&BOOK_TAGS, _)) => Self::Book(decode_book(bytes, bounds, policy)?),
                Some((&COLLECTION_TAGS, _)) => {
                    Self::Collection(decode_collection(bytes, bounds, policy)?)
                }
                _ => {
                    return Err(ObjectError::MalformedEncoding {
                        detail: "expected an original library type and version",
                    });
                }
            },
            Codec::DRAFT_NAMESPACED_V1 => {
                let (schema, fields) = Schema::decode_prefix(bytes)?;
                let typed = |tags: &[u8; 2]| [tags.as_slice(), fields].concat();
                match schema {
                    PAGE_V1 => Self::Page(decode_page(&typed(&PAGE_TAGS), bounds, policy)?),
                    BOOK_V1 => Self::Book(decode_book(&typed(&BOOK_TAGS), bounds, policy)?),
                    COLLECTION_V1 => Self::Collection(decode_collection(
                        &typed(&COLLECTION_TAGS),
                        bounds,
                        policy,
                    )?),
                    _ => return Err(schema.unsupported(reference.cid())),
                }
            }
            _ => unreachable!("serialization checked before decryption"),
        };
        let refs = entity.required_refs();
        check_capabilities(&refs, header.is_encrypted())?;
        decoded.verify_required_refs(refs)?;
        Ok((decoded, entity))
    }

    fn required_refs(&self) -> Vec<&ObjectRef> {
        match self {
            Self::Page(_) => Vec::new(),
            Self::Book(book) => book.pages().values().collect(),
            Self::Collection(collection) => collection.books().values().collect(),
        }
    }
}

fn check_capabilities(refs: &[&ObjectRef], encrypted: bool) -> Result<(), ObjectError> {
    let mut seen = BTreeMap::new();
    for &child in refs {
        if !encrypted && child.is_keyed() {
            return Err(ObjectError::KeyInPlaintext);
        }
        if encrypted
            && let Some(previous) = seen.insert(child.cid(), child)
            && previous != child
        {
            return Err(ObjectError::MalformedEncoding {
                detail: "references to the same library child disagree on tag or key",
            });
        }
    }
    Ok(())
}
