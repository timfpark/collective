//! Internal Stage 1 library workload fixture (`Collection` -> `Book` -> `Page`)
//! layered on top of `collective-host`'s schema-agnostic Merkle DAG APIs
//! (ADRs 0003, 0008, 0009, and 0010).
//!
//! All Stage 1 entity type and schema version identifiers live strictly in the
//! unstable/draft namespace (`0x80..=0xFE`, distinct from
//! `DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE = 0x81`) and are rejected under
//! [`FormatPolicy::DurableOnly`]. Every navigable child reference uses tagged
//! [`ObjectRef`] (`Public` or `Keyed`) inside opaque entity payloads, while
//! visible object `links` contain strictly the canonically sorted,
//! duplicate-free bare [`Cid`] values extracted via `.cid()` — never
//! decryption keys and never non-required `Book` mentions.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use collective_host::{
    AccessGrantResolver, DagPathOutcome, DagPathStep, DagTraversalError, Host, ObjectEncryption,
    PublishAccessEnvelope, PublishError, PublishOptions, PublishedAccessEnvelope, ReadTelemetry,
    StepError,
};
use collective_object::{
    BoundKind, Cid, CompressionCodec, DecodedObject, EncodedObject, FormatPolicy, MIN_CID_WIRE_LEN,
    ObjectBounds, ObjectError, ObjectRef, canonical_links_from_refs, canonicalize_links,
    decode_object_ref_prefix, decode_uvarint, encode_object_ref_into, encode_uvarint,
    uvarint_encoded_len, validate_canonical_links,
};
#[cfg(test)]
use collective_object::{WriteEncryption, decode_object_for_ref, encode_object};
use collective_runtime::CancellationToken;

/// Unstable Stage 1 draft entity-type identifier for [`Page`] (`0x80..=0xFE`
/// draft namespace; distinct from `AccessEnvelope = 0x81`).
pub const DRAFT_PAGE_ENTITY_TYPE: u8 = 0x82;

/// Unstable Stage 1 draft schema version v1 for [`Page`].
pub const DRAFT_PAGE_SCHEMA_VERSION_V1: u8 = 0x81;

/// Unstable Stage 1 draft entity-type identifier for [`Book`] (`0x80..=0xFE`
/// draft namespace).
pub const DRAFT_BOOK_ENTITY_TYPE: u8 = 0x83;

/// Unstable Stage 1 draft schema version v1 for [`Book`].
pub const DRAFT_BOOK_SCHEMA_VERSION_V1: u8 = 0x81;

/// Unstable Stage 1 draft entity-type identifier for [`Collection`]
/// (`0x80..=0xFE` draft namespace).
pub const DRAFT_COLLECTION_ENTITY_TYPE: u8 = 0x84;

/// Unstable Stage 1 draft schema version v1 for [`Collection`].
pub const DRAFT_COLLECTION_SCHEMA_VERSION_V1: u8 = 0x81;

/// Minimum wire length of a `Book` page entry:
/// 1-byte `uvarint` page number + 1-byte `ObjectRef` tag + [`MIN_CID_WIRE_LEN`].
const MIN_BOOK_PAGE_ENTRY_BYTES: usize = 1 + 1 + MIN_CID_WIRE_LEN;

/// Minimum wire length of a `Collection` catalog entry:
/// 1-byte `uvarint` title length + 1-byte `ObjectRef` tag + [`MIN_CID_WIRE_LEN`].
const MIN_COLLECTION_ENTRY_BYTES: usize = 1 + 1 + MIN_CID_WIRE_LEN;

/// Stage 1 leaf page fixture entity carrying page text/bytes and zero required
/// child links (ADR 0003).
///
/// Canonical wire layout:
/// ```text
/// page_payload := entity_type (u8 = 0x82)
///              || schema_version (u8 = 0x81)
///              || content_len (uvarint)
///              || content_octets[content_len]
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    content: Vec<u8>,
}

impl Page {
    /// Construct a [`Page`] from raw page bytes.
    #[must_use]
    pub fn new(content: impl Into<Vec<u8>>) -> Self {
        Self {
            content: content.into(),
        }
    }

    /// Construct a [`Page`] from UTF-8 page text.
    #[cfg(test)]
    #[must_use]
    pub fn from_text(text: impl Into<String>) -> Self {
        Self {
            content: text.into().into_bytes(),
        }
    }

    /// Borrow the raw page bytes.
    #[must_use]
    pub fn content(&self) -> &[u8] {
        &self.content
    }

    /// Interpret the page bytes as UTF-8 text.
    ///
    /// # Errors
    ///
    /// Returns [`std::str::Utf8Error`] if the page bytes are not valid UTF-8.
    #[cfg(test)]
    pub fn as_utf8(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(&self.content)
    }

    /// Encode this page as a complete content-addressed `collective-object`
    /// stored object with empty visible `links`.
    #[cfg(test)]
    pub fn encode_object(
        &self,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        encode_page_object(self, compression, encryption, bounds, policy)
    }

    /// Convenience wrapper encoding this page using Stage 1 draft defaults.
    #[cfg(test)]
    pub fn encode_draft_object(
        &self,
        encryption: WriteEncryption<'_>,
    ) -> Result<EncodedObject, ObjectError> {
        self.encode_object(
            CompressionCodec::NONE,
            encryption,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
    }
}

/// Stage 1 book fixture entity with a UTF-8 title, ordered page number ->
/// [`ObjectRef`] map, and optional non-required bare-[`Cid`] mentions excluded
/// from visible object `links` (ADR 0003, ADR 0010).
///
/// Canonical wire layout:
/// ```text
/// book_payload := entity_type (u8 = 0x83)
///              || schema_version (u8 = 0x81)
///              || title_len (uvarint) || title_utf8[title_len]
///              || page_count (uvarint)
///              || (page_number (uvarint) || page_ref (object_ref))*[page_count]
///              || mention_count (uvarint)
///              || mentions[0] (cid_bytes) || ... || mentions[mention_count - 1] (cid_bytes)
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Book {
    title: String,
    pages: BTreeMap<u64, ObjectRef>,
    mentions: Vec<Cid>,
}

impl Book {
    /// Construct a [`Book`] with `title` and ordered `pages` (and no optional
    /// non-required mentions).
    #[must_use]
    pub fn new(title: impl Into<String>, pages: BTreeMap<u64, ObjectRef>) -> Self {
        Self {
            title: title.into(),
            pages,
            mentions: Vec::new(),
        }
    }

    /// Insert or replace a page entry on this book builder.
    #[cfg(test)]
    #[must_use]
    pub fn with_page(mut self, page_number: u64, page_ref: ObjectRef) -> Self {
        self.pages.insert(page_number, page_ref);
        self
    }

    /// Attach non-required bare-[`Cid`] mentions (canonicalized in sorted,
    /// duplicate-free order and strictly excluded from visible object `links`).
    #[must_use]
    pub fn with_mentions(mut self, mentions: impl IntoIterator<Item = Cid>) -> Self {
        self.mentions = canonicalize_links(self.mentions.into_iter().chain(mentions));
        self
    }

    /// Attach a single non-required bare-[`Cid`] mention.
    #[cfg(test)]
    #[must_use]
    pub fn with_mention(self, mention: Cid) -> Self {
        self.with_mentions(std::iter::once(mention))
    }

    /// Borrow the ordered map of page numbers to required [`ObjectRef`] child
    /// references.
    #[must_use]
    pub const fn pages(&self) -> &BTreeMap<u64, ObjectRef> {
        &self.pages
    }

    /// Look up the [`ObjectRef`] for `page_number`.
    #[must_use]
    pub fn page(&self, page_number: u64) -> Option<&ObjectRef> {
        self.pages.get(&page_number)
    }

    /// Borrow the canonically sorted, duplicate-free optional non-required
    /// bare-[`Cid`] mentions (excluded from visible object `links`).
    #[cfg(test)]
    #[must_use]
    pub fn mentions(&self) -> &[Cid] {
        &self.mentions
    }

    /// Return the canonically sorted, duplicate-free required visible [`Cid`]
    /// links derived strictly from `self.pages` via `ObjectRef::cid()`.
    #[must_use]
    pub fn required_links(&self) -> Vec<Cid> {
        canonical_links_from_refs(self.pages.values())
    }

    /// Encode this book as a complete content-addressed `collective-object`
    /// stored object whose visible `links` equal [`Self::required_links`].
    #[cfg(test)]
    pub fn encode_object(
        &self,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        encode_book_object(self, compression, encryption, bounds, policy)
    }

    /// Convenience wrapper encoding this book using Stage 1 draft defaults.
    #[cfg(test)]
    pub fn encode_draft_object(
        &self,
        encryption: WriteEncryption<'_>,
    ) -> Result<EncodedObject, ObjectError> {
        self.encode_object(
            CompressionCodec::NONE,
            encryption,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
    }
}

/// Stage 1 collection root fixture entity holding an ordered catalog of UTF-8
/// book titles to [`ObjectRef`] child capabilities (ADR 0003, ADR 0010).
///
/// Canonical wire layout:
/// ```text
/// collection_payload := entity_type (u8 = 0x84)
///                    || schema_version (u8 = 0x81)
///                    || entry_count (uvarint)
///                    || (title_len (uvarint) || title_utf8[title_len]
///                        || book_ref (object_ref))*[entry_count]
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Collection {
    books: BTreeMap<String, ObjectRef>,
}

impl Collection {
    /// Construct a [`Collection`] from an ordered title -> [`ObjectRef`] map.
    #[must_use]
    pub const fn new(books: BTreeMap<String, ObjectRef>) -> Self {
        Self { books }
    }

    /// Construct an empty [`Collection`].
    #[cfg(test)]
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            books: BTreeMap::new(),
        }
    }

    /// Insert or replace a catalog entry on this collection builder.
    #[cfg(test)]
    #[must_use]
    pub fn with_book(mut self, title: impl Into<String>, book_ref: ObjectRef) -> Self {
        self.books.insert(title.into(), book_ref);
        self
    }

    /// Borrow the ordered catalog mapping book titles to [`ObjectRef`]s.
    #[must_use]
    pub const fn books(&self) -> &BTreeMap<String, ObjectRef> {
        &self.books
    }

    /// Look up the [`ObjectRef`] for `title`.
    #[must_use]
    pub fn book(&self, title: &str) -> Option<&ObjectRef> {
        self.books.get(title)
    }

    /// Return the canonically sorted, duplicate-free required visible [`Cid`]
    /// links derived from `self.books` via `ObjectRef::cid()`.
    #[must_use]
    pub fn required_links(&self) -> Vec<Cid> {
        canonical_links_from_refs(self.books.values())
    }

    /// Encode this collection as a complete content-addressed
    /// `collective-object` stored object whose visible `links` equal
    /// [`Self::required_links`].
    #[cfg(test)]
    pub fn encode_object(
        &self,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        encode_collection_object(self, compression, encryption, bounds, policy)
    }

    /// Convenience wrapper encoding this collection using Stage 1 draft defaults.
    #[cfg(test)]
    pub fn encode_draft_object(
        &self,
        encryption: WriteEncryption<'_>,
    ) -> Result<EncodedObject, ObjectError> {
        self.encode_object(
            CompressionCodec::NONE,
            encryption,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
    }
}

/// Tagged union of all Stage 1 library fixture entities.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LibraryEntity {
    /// Leaf page entity (`entity_type = 0x82`).
    Page(Page),
    /// Book entity (`entity_type = 0x83`).
    Book(Book),
    /// Collection catalog entity (`entity_type = 0x84`).
    Collection(Collection),
}

#[cfg(test)]
impl LibraryEntity {
    /// Encode this entity as a complete content-addressed `collective-object`
    /// stored object.
    pub fn encode_object(
        &self,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        encode_library_entity_object(self, compression, encryption, bounds, policy)
    }

    /// Convenience wrapper encoding this entity using Stage 1 draft defaults.
    pub fn encode_draft_object(
        &self,
        encryption: WriteEncryption<'_>,
    ) -> Result<EncodedObject, ObjectError> {
        self.encode_object(
            CompressionCodec::NONE,
            encryption,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
    }
}

fn check_decompressed_bound(bytes: &[u8], bounds: &ObjectBounds) -> Result<(), ObjectError> {
    if bytes.len() > bounds.max_decompressed_bytes {
        return Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: bytes.len(),
            limit: bounds.max_decompressed_bytes,
        });
    }
    Ok(())
}

fn decode_entity_header(
    bytes: &[u8],
    expected_type: u8,
    expected_version: u8,
    policy: FormatPolicy,
) -> Result<&[u8], ObjectError> {
    if bytes.len() < 2 {
        return Err(ObjectError::MalformedEncoding {
            detail: "entity payload shorter than entity type and schema version header",
        });
    }
    let entity_type = bytes[0];
    let schema_version = bytes[1];
    if entity_type != expected_type {
        return Err(ObjectError::MalformedEncoding {
            detail: "unexpected library entity type identifier",
        });
    }
    if schema_version != expected_version {
        return Err(ObjectError::MalformedEncoding {
            detail: "unsupported library entity schema version identifier",
        });
    }
    if !policy.allows_draft() {
        return Err(ObjectError::MalformedEncoding {
            detail: "draft library entity rejected under durable format policy",
        });
    }
    Ok(&bytes[2..])
}

fn encode_bytes_field(data: &[u8], out: &mut Vec<u8>) {
    encode_uvarint(data.len() as u64, out);
    out.extend_from_slice(data);
}

fn decode_bytes_field<'a>(
    input: &'a [u8],
    truncated_detail: &'static str,
) -> Result<(&'a [u8], &'a [u8]), ObjectError> {
    let (len_u64, rest) = decode_uvarint(input)?;
    if len_u64 > rest.len() as u64 {
        return Err(ObjectError::MalformedEncoding {
            detail: truncated_detail,
        });
    }
    let len = len_u64 as usize;
    Ok((&rest[..len], &rest[len..]))
}

fn decode_utf8_field<'a>(
    input: &'a [u8],
    truncated_detail: &'static str,
    utf8_detail: &'static str,
) -> Result<(&'a str, &'a [u8]), ObjectError> {
    let (raw, rest) = decode_bytes_field(input, truncated_detail)?;
    let text = std::str::from_utf8(raw).map_err(|_| ObjectError::MalformedEncoding {
        detail: utf8_detail,
    })?;
    Ok((text, rest))
}

/// Encode a [`Page`] into its canonical Stage 1 entity payload bytes.
#[must_use]
pub fn encode_page(page: &Page) -> Vec<u8> {
    let mut out =
        Vec::with_capacity(2 + uvarint_encoded_len(page.content.len() as u64) + page.content.len());
    out.push(DRAFT_PAGE_ENTITY_TYPE);
    out.push(DRAFT_PAGE_SCHEMA_VERSION_V1);
    encode_bytes_field(&page.content, &mut out);
    out
}

/// Decode and validate a [`Page`] from canonical Stage 1 entity payload bytes.
pub fn decode_page(
    bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<Page, ObjectError> {
    check_decompressed_bound(bytes, bounds)?;
    let rest = decode_entity_header(
        bytes,
        DRAFT_PAGE_ENTITY_TYPE,
        DRAFT_PAGE_SCHEMA_VERSION_V1,
        policy,
    )?;
    let (content, remaining) =
        decode_bytes_field(rest, "Page content length extends past end of input")?;
    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after Page payload",
        });
    }
    Ok(Page::new(content.to_vec()))
}

/// Encode a [`Book`] into its canonical Stage 1 entity payload bytes.
#[must_use]
pub fn encode_book(book: &Book) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(DRAFT_BOOK_ENTITY_TYPE);
    out.push(DRAFT_BOOK_SCHEMA_VERSION_V1);
    encode_bytes_field(book.title.as_bytes(), &mut out);

    encode_uvarint(book.pages.len() as u64, &mut out);
    for (&page_number, page_ref) in &book.pages {
        encode_uvarint(page_number, &mut out);
        encode_object_ref_into(page_ref, &mut out);
    }

    encode_uvarint(book.mentions.len() as u64, &mut out);
    for mention in &book.mentions {
        out.extend_from_slice(mention.as_canonical_bytes());
    }

    out
}

/// Decode and validate a [`Book`] from canonical Stage 1 entity payload bytes.
pub fn decode_book(
    bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<Book, ObjectError> {
    check_decompressed_bound(bytes, bounds)?;
    let rest = decode_entity_header(
        bytes,
        DRAFT_BOOK_ENTITY_TYPE,
        DRAFT_BOOK_SCHEMA_VERSION_V1,
        policy,
    )?;

    let (title, rest) = decode_utf8_field(
        rest,
        "Book title length extends past end of input",
        "Book title is not valid UTF-8",
    )?;

    let (page_count_u64, mut remaining) = decode_uvarint(rest)?;
    if page_count_u64 > (remaining.len() / MIN_BOOK_PAGE_ENTRY_BYTES) as u64 {
        return Err(ObjectError::MalformedEncoding {
            detail: "declared Book page count extends past end of input",
        });
    }
    let page_count = page_count_u64 as usize;

    let mut pages = BTreeMap::new();
    let mut unique_required_cids: BTreeSet<Cid> = BTreeSet::new();
    let mut last_page_number: Option<u64> = None;
    for _ in 0..page_count {
        let (page_number, after_num) = decode_uvarint(remaining)?;
        if let Some(prev) = last_page_number
            && page_number <= prev
        {
            return Err(ObjectError::MalformedEncoding {
                detail: "Book page numbers are not strictly ascending",
            });
        }
        last_page_number = Some(page_number);

        let (page_ref, after_ref) = decode_object_ref_prefix(after_num)?;
        unique_required_cids.insert(page_ref.cid().clone());
        if unique_required_cids.len() > bounds.max_links {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::LinkCount,
                actual: unique_required_cids.len(),
                limit: bounds.max_links,
            });
        }
        pages.insert(page_number, page_ref);
        remaining = after_ref;
    }

    let (mention_count_u64, mut remaining) = decode_uvarint(remaining)?;
    if mention_count_u64 > (remaining.len() / MIN_CID_WIRE_LEN) as u64 {
        return Err(ObjectError::MalformedEncoding {
            detail: "declared Book mention count extends past end of input",
        });
    }
    let mention_count = mention_count_u64 as usize;
    let mut mentions = Vec::with_capacity(mention_count);
    for _ in 0..mention_count {
        let (cid, after_cid) = Cid::decode_prefix(remaining)?;
        mentions.push(cid);
        remaining = after_cid;
    }
    validate_canonical_links(&mentions)?;

    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after Book payload",
        });
    }

    Ok(Book {
        title: title.to_owned(),
        pages,
        mentions,
    })
}

/// Encode a [`Collection`] into its canonical Stage 1 entity payload bytes.
#[must_use]
pub fn encode_collection(collection: &Collection) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(DRAFT_COLLECTION_ENTITY_TYPE);
    out.push(DRAFT_COLLECTION_SCHEMA_VERSION_V1);

    encode_uvarint(collection.books.len() as u64, &mut out);
    for (title, book_ref) in &collection.books {
        encode_bytes_field(title.as_bytes(), &mut out);
        encode_object_ref_into(book_ref, &mut out);
    }

    out
}

/// Decode and validate a [`Collection`] from canonical Stage 1 entity payload
/// bytes.
pub fn decode_collection(
    bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<Collection, ObjectError> {
    check_decompressed_bound(bytes, bounds)?;
    let rest = decode_entity_header(
        bytes,
        DRAFT_COLLECTION_ENTITY_TYPE,
        DRAFT_COLLECTION_SCHEMA_VERSION_V1,
        policy,
    )?;

    let (entry_count_u64, mut remaining) = decode_uvarint(rest)?;
    if entry_count_u64 > (remaining.len() / MIN_COLLECTION_ENTRY_BYTES) as u64 {
        return Err(ObjectError::MalformedEncoding {
            detail: "declared Collection entry count extends past end of input",
        });
    }
    let entry_count = entry_count_u64 as usize;

    let mut books = BTreeMap::new();
    let mut unique_required_cids: BTreeSet<Cid> = BTreeSet::new();
    let mut last_title: Option<&str> = None;
    for _ in 0..entry_count {
        let (title, after_title) = decode_utf8_field(
            remaining,
            "Collection title length extends past end of input",
            "Collection book title is not valid UTF-8",
        )?;
        if let Some(prev) = last_title
            && title.as_bytes() <= prev.as_bytes()
        {
            return Err(ObjectError::MalformedEncoding {
                detail: "Collection titles are not strictly ascending in canonical UTF-8 byte order",
            });
        }
        last_title = Some(title);

        let (book_ref, after_ref) = decode_object_ref_prefix(after_title)?;
        unique_required_cids.insert(book_ref.cid().clone());
        if unique_required_cids.len() > bounds.max_links {
            return Err(ObjectError::BoundsExceeded {
                kind: BoundKind::LinkCount,
                actual: unique_required_cids.len(),
                limit: bounds.max_links,
            });
        }
        books.insert(title.to_owned(), book_ref);
        remaining = after_ref;
    }

    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after Collection payload",
        });
    }

    Ok(Collection::new(books))
}

/// Decode and dispatch any Stage 1 [`LibraryEntity`] from canonical entity
/// payload bytes based on its leading `entity_type` byte.
#[cfg(test)]
pub fn decode_library_entity(
    bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<LibraryEntity, ObjectError> {
    check_decompressed_bound(bytes, bounds)?;
    let (&entity_type, _) = bytes.split_first().ok_or(ObjectError::MalformedEncoding {
        detail: "entity payload shorter than entity type and schema version header",
    })?;
    match entity_type {
        DRAFT_PAGE_ENTITY_TYPE => decode_page(bytes, bounds, policy).map(LibraryEntity::Page),
        DRAFT_BOOK_ENTITY_TYPE => decode_book(bytes, bounds, policy).map(LibraryEntity::Book),
        DRAFT_COLLECTION_ENTITY_TYPE => {
            decode_collection(bytes, bounds, policy).map(LibraryEntity::Collection)
        }
        _ => Err(ObjectError::MalformedEncoding {
            detail: "unknown library entity type identifier",
        }),
    }
}

fn reject_unencrypted_keyed_children<'a>(
    refs: impl IntoIterator<Item = &'a ObjectRef>,
    is_unencrypted: bool,
) -> Result<(), ObjectError> {
    if is_unencrypted && refs.into_iter().any(ObjectRef::is_keyed) {
        return Err(ObjectError::MalformedEncoding {
            detail: "unencrypted parent object cannot contain keyed child references",
        });
    }
    Ok(())
}

/// Construct a complete content-addressed `collective-object` stored object
/// for a [`Page`] (with zero visible `links`).
#[cfg(test)]
pub fn encode_page_object(
    page: &Page,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    let payload = encode_page(page);
    encode_object(&[], &payload, compression, encryption, bounds, policy)
}

/// Construct a complete content-addressed `collective-object` stored object
/// for a [`Book`], preserving ADR 0010's blind-host boundary.
#[cfg(test)]
pub fn encode_book_object(
    book: &Book,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    reject_unencrypted_keyed_children(
        book.pages().values(),
        matches!(encryption, WriteEncryption::None),
    )?;
    let links = book.required_links();
    let payload = encode_book(book);
    encode_object(&links, &payload, compression, encryption, bounds, policy)
}

/// Construct a complete content-addressed `collective-object` stored object
/// for a [`Collection`], preserving ADR 0010's blind-host boundary.
#[cfg(test)]
pub fn encode_collection_object(
    collection: &Collection,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    reject_unencrypted_keyed_children(
        collection.books().values(),
        matches!(encryption, WriteEncryption::None),
    )?;
    let links = collection.required_links();
    let payload = encode_collection(collection);
    encode_object(&links, &payload, compression, encryption, bounds, policy)
}

/// Construct a complete content-addressed `collective-object` stored object
/// for any [`LibraryEntity`].
#[cfg(test)]
pub fn encode_library_entity_object(
    entity: &LibraryEntity,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    match entity {
        LibraryEntity::Page(page) => {
            encode_page_object(page, compression, encryption, bounds, policy)
        }
        LibraryEntity::Book(book) => {
            encode_book_object(book, compression, encryption, bounds, policy)
        }
        LibraryEntity::Collection(collection) => {
            encode_collection_object(collection, compression, encryption, bounds, policy)
        }
    }
}

/// Execute all six ADR 0009 / ADR 0010 verification and decoding steps for a
/// [`Page`] object addressed by `reference`.
#[cfg(test)]
pub fn decode_page_object(
    reference: &ObjectRef,
    raw_bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, Page), ObjectError> {
    let decoded = decode_object_for_ref(reference, raw_bytes, bounds, policy)?;
    let page = decode_page(decoded.entity_bytes(), bounds, policy)?;
    decoded.verify_required_links(std::iter::empty::<&Cid>())?;
    Ok((decoded, page))
}

/// Execute all six ADR 0009 / ADR 0010 verification and decoding steps for a
/// [`Book`] object addressed by `reference`.
#[cfg(test)]
pub fn decode_book_object(
    reference: &ObjectRef,
    raw_bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, Book), ObjectError> {
    let decoded = decode_object_for_ref(reference, raw_bytes, bounds, policy)?;
    let book = decode_book(decoded.entity_bytes(), bounds, policy)?;
    decoded.verify_required_refs(book.pages().values())?;
    Ok((decoded, book))
}

/// Execute all six ADR 0009 / ADR 0010 verification and decoding steps for a
/// [`Collection`] object addressed by `reference`.
#[cfg(test)]
pub fn decode_collection_object(
    reference: &ObjectRef,
    raw_bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, Collection), ObjectError> {
    let decoded = decode_object_for_ref(reference, raw_bytes, bounds, policy)?;
    let collection = decode_collection(decoded.entity_bytes(), bounds, policy)?;
    decoded.verify_required_refs(collection.books().values())?;
    Ok((decoded, collection))
}

/// Execute all six ADR 0009 / ADR 0010 verification and decoding steps for any
/// [`LibraryEntity`] object addressed by `reference`.
#[cfg(test)]
pub fn decode_library_entity_object(
    reference: &ObjectRef,
    raw_bytes: &[u8],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<(DecodedObject, LibraryEntity), ObjectError> {
    let decoded = decode_object_for_ref(reference, raw_bytes, bounds, policy)?;
    let entity = decode_library_entity(decoded.entity_bytes(), bounds, policy)?;
    match &entity {
        LibraryEntity::Page(_) => decoded.verify_required_links(std::iter::empty::<&Cid>())?,
        LibraryEntity::Book(book) => decoded.verify_required_refs(book.pages().values())?,
        LibraryEntity::Collection(collection) => {
            decoded.verify_required_refs(collection.books().values())?;
        }
    }
    Ok((decoded, entity))
}

// ---------------------------------------------------------------------------
// Stage 1 library draft, publish, and path-walking helpers layered strictly
// on top of collective-host's generic Merkle DAG APIs
// ---------------------------------------------------------------------------

/// Draft book input for Stage 1 library fixture publishing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookDraft {
    pub title: String,
    pub pages: BTreeMap<u64, Vec<u8>>,
    pub mentions: Vec<Cid>,
}

impl BookDraft {
    #[must_use]
    pub fn new(title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            pages: BTreeMap::new(),
            mentions: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_page(mut self, page_number: u64, content: impl Into<Vec<u8>>) -> Self {
        self.pages.insert(page_number, content.into());
        self
    }

    #[cfg(test)]
    #[must_use]
    pub fn with_page_text(mut self, page_number: u64, text: impl Into<String>) -> Self {
        self.pages.insert(page_number, text.into().into_bytes());
        self
    }
}

/// Draft library collection input (`R1 -> [B1, A]`, `B1 -> [P1, Q]`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CollectionDraft {
    pub books: BTreeMap<String, BookDraft>,
}

impl CollectionDraft {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            books: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn with_book(mut self, book: BookDraft) -> Self {
        self.books.insert(book.title.clone(), book);
        self
    }
}

/// Encryption and access-envelope mode for Stage 1 library fixture publishing.
#[derive(Clone, Debug, Default)]
pub enum CollectionPublishMode {
    #[default]
    Public,
    Keyed {
        access_envelope: Option<PublishAccessEnvelope>,
    },
}

/// Options controlling [`publish_collection`].
#[derive(Clone, Debug)]
pub struct CollectionPublishOptions {
    pub mode: CollectionPublishMode,
    pub page_compression: CompressionCodec,
    pub pin_roots: Option<bool>,
}

impl Default for CollectionPublishOptions {
    fn default() -> Self {
        Self::public()
    }
}

impl CollectionPublishOptions {
    #[must_use]
    pub const fn public() -> Self {
        Self {
            mode: CollectionPublishMode::Public,
            page_compression: CompressionCodec::NONE,
            pin_roots: None,
        }
    }

    #[must_use]
    pub const fn keyed() -> Self {
        Self {
            mode: CollectionPublishMode::Keyed {
                access_envelope: None,
            },
            page_compression: CompressionCodec::NONE,
            pin_roots: None,
        }
    }

    #[must_use]
    pub const fn keyed_with_envelope(envelope: PublishAccessEnvelope) -> Self {
        Self {
            mode: CollectionPublishMode::Keyed {
                access_envelope: Some(envelope),
            },
            page_compression: CompressionCodec::NONE,
            pin_roots: None,
        }
    }

    #[must_use]
    pub const fn with_page_compression(mut self, compression: CompressionCodec) -> Self {
        self.page_compression = compression;
        self
    }

    #[must_use]
    pub const fn with_pin_roots(mut self, pin: bool) -> Self {
        self.pin_roots = Some(pin);
        self
    }
}

/// Durable result returned by [`publish_collection`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedCollection {
    pub root_ref: ObjectRef,
    pub access_envelope: Option<PublishedAccessEnvelope>,
    pub book_refs: BTreeMap<String, ObjectRef>,
    pub page_refs: BTreeMap<String, BTreeMap<u64, ObjectRef>>,
}

/// Verified outcome of a Stage 1 `R1 -> B1 -> P1` library fixture read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageReadOutcome {
    pub page: Page,
    pub root_cid: Cid,
    pub book_cid: Cid,
    pub page_cid: Cid,
    pub telemetry: ReadTelemetry,
}

impl PageReadOutcome {
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        self.page.content()
    }
}

/// Library fixture navigation error returned via [`DagTraversalError::Callback`]
/// when a verified `Collection` or `Book` lacks the requested entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LibraryNavError {
    BookNotInCollection {
        title: String,
        root_cid: Cid,
    },
    PageNotInBook {
        book_title: String,
        page_number: u64,
        book_cid: Cid,
    },
}

impl fmt::Display for LibraryNavError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BookNotInCollection { title, root_cid } => {
                write!(
                    f,
                    "book {title:?} not found in verified collection {root_cid}"
                )
            }
            Self::PageNotInBook {
                book_title,
                page_number,
                book_cid,
            } => write!(
                f,
                "page {page_number} not found in verified book {book_title:?} ({book_cid})"
            ),
        }
    }
}

impl std::error::Error for LibraryNavError {}

/// Publish a Stage 1 library collection bottom-up (`pages -> books -> root`)
/// using `host`'s schema-agnostic Merkle DAG APIs (`Host::encode_object` +
/// `Host::publish_dag`).
pub async fn publish_collection(
    host: &Host,
    draft: &CollectionDraft,
    options: &CollectionPublishOptions,
) -> Result<PublishedCollection, PublishError> {
    if host.is_shut_down() {
        return Err(PublishError::ShutDown);
    }

    let encryption = match options.mode {
        CollectionPublishMode::Public => ObjectEncryption::Public,
        CollectionPublishMode::Keyed { .. } => ObjectEncryption::Keyed,
    };
    let is_unencrypted = encryption == ObjectEncryption::Public;

    let mut ordered_objects: Vec<EncodedObject> = Vec::new();
    let mut seen_cids: BTreeSet<Cid> = BTreeSet::new();
    let mut book_refs: BTreeMap<String, ObjectRef> = BTreeMap::new();
    let mut page_refs: BTreeMap<String, BTreeMap<u64, ObjectRef>> = BTreeMap::new();

    for (catalog_title, book_draft) in &draft.books {
        let mut this_book_pages: BTreeMap<u64, ObjectRef> = BTreeMap::new();
        for (&page_number, content) in &book_draft.pages {
            let page = Page::new(content.clone());
            let payload = encode_page(&page);
            let (encoded, page_ref) =
                host.encode_object(&[], &payload, options.page_compression, encryption)?;
            if seen_cids.insert(encoded.cid().clone()) {
                ordered_objects.push(encoded);
            }
            this_book_pages.insert(page_number, page_ref);
        }

        let book = Book::new(book_draft.title.clone(), this_book_pages.clone())
            .with_mentions(book_draft.mentions.iter().cloned());
        reject_unencrypted_keyed_children(book.pages().values(), is_unencrypted)?;
        let book_links = book.required_links();
        let book_payload = encode_book(&book);
        let (encoded_book, book_ref) = host.encode_object(
            &book_links,
            &book_payload,
            CompressionCodec::NONE,
            encryption,
        )?;
        if seen_cids.insert(encoded_book.cid().clone()) {
            ordered_objects.push(encoded_book);
        }
        book_refs.insert(catalog_title.clone(), book_ref);
        page_refs.insert(catalog_title.clone(), this_book_pages);
    }

    let collection = Collection::new(book_refs.clone());
    reject_unencrypted_keyed_children(collection.books().values(), is_unencrypted)?;
    let root_links = collection.required_links();
    let root_payload = encode_collection(&collection);
    let (encoded_root, root_ref) = host.encode_object(
        &root_links,
        &root_payload,
        CompressionCodec::NONE,
        encryption,
    )?;
    if seen_cids.insert(encoded_root.cid().clone()) {
        ordered_objects.push(encoded_root);
    }

    let mut dag_options = PublishOptions::new();
    if let Some(pin) = options.pin_roots {
        dag_options = dag_options.with_pin_roots(pin);
    }
    if let CollectionPublishMode::Keyed {
        access_envelope: Some(spec),
    } = &options.mode
    {
        dag_options = dag_options.with_access_envelope(spec.clone());
    }

    let published = host
        .publish_dag(ordered_objects, root_ref, &dag_options)
        .await?;

    Ok(PublishedCollection {
        root_ref: published.root_ref,
        access_envelope: published.access_envelope,
        book_refs,
        page_refs,
    })
}

pub(crate) fn build_library_path_step<'a>(
    book_title: &'a str,
    page_number: u64,
    bounds: ObjectBounds,
    policy: FormatPolicy,
) -> impl FnMut(
    usize,
    &ObjectRef,
    DecodedObject,
) -> Result<DagPathStep<Page>, StepError<LibraryNavError>>
+ 'a {
    move |depth, node_ref, decoded| match depth {
        0 => {
            let collection = decode_collection(decoded.entity_bytes(), &bounds, policy)
                .map_err(StepError::InvalidObject)?;
            decoded
                .verify_required_refs(collection.books().values())
                .map_err(StepError::InvalidObject)?;
            let book_ref = collection
                .book(book_title)
                .ok_or_else(|| {
                    StepError::Application(LibraryNavError::BookNotInCollection {
                        title: book_title.to_owned(),
                        root_cid: node_ref.cid().clone(),
                    })
                })?
                .clone();
            Ok(DagPathStep::Next(book_ref))
        }
        1 => {
            let book = decode_book(decoded.entity_bytes(), &bounds, policy)
                .map_err(StepError::InvalidObject)?;
            decoded
                .verify_required_refs(book.pages().values())
                .map_err(StepError::InvalidObject)?;
            let page_ref = book
                .page(page_number)
                .ok_or_else(|| {
                    StepError::Application(LibraryNavError::PageNotInBook {
                        book_title: book_title.to_owned(),
                        page_number,
                        book_cid: node_ref.cid().clone(),
                    })
                })?
                .clone();
            Ok(DagPathStep::Next(page_ref))
        }
        2 => {
            let page = decode_page(decoded.entity_bytes(), &bounds, policy)
                .map_err(StepError::InvalidObject)?;
            decoded
                .verify_required_links(std::iter::empty::<&Cid>())
                .map_err(StepError::InvalidObject)?;
            Ok(DagPathStep::Done(page))
        }
        _ => unreachable!("library fixture traversal terminates at depth 2"),
    }
}

fn outcome_from_dag_path(outcome: DagPathOutcome<Page>) -> PageReadOutcome {
    debug_assert_eq!(outcome.path_cids.len(), 3);
    let mut cids = outcome.path_cids.into_iter();
    let root_cid = cids.next().expect("collection root CID");
    let book_cid = cids.next().expect("book CID");
    let page_cid = cids.next().expect("page CID");
    PageReadOutcome {
        page: outcome.value,
        root_cid,
        book_cid,
        page_cid,
        telemetry: outcome.telemetry,
    }
}

/// Local-first verified Stage 1 library page read (`R1 -> B1 -> P1`) layered
/// over [`Host::resolve_dag_path_with_cancel`].
pub async fn read_page_with_cancel(
    host: &Host,
    root: &ObjectRef,
    book_title: &str,
    page_number: u64,
    caller_cancel: CancellationToken,
) -> Result<PageReadOutcome, DagTraversalError<LibraryNavError>> {
    let bounds = host.config().bounds;
    let policy = host.config().policy;
    let outcome = host
        .resolve_dag_path_with_cancel(
            root,
            caller_cancel,
            build_library_path_step(book_title, page_number, bounds, policy),
        )
        .await?;
    Ok(outcome_from_dag_path(outcome))
}

/// Local-first verified Stage 1 library page read starting from an
/// [`collective_object::AccessEnvelope`] CID (`E1 -> R1 -> B1 -> P1`) layered
/// over [`Host::resolve_dag_path_via_envelope_with_cancel`].
pub async fn read_page_via_envelope_with_cancel(
    host: &Host,
    envelope_cid: &Cid,
    resolver: &dyn AccessGrantResolver,
    book_title: &str,
    page_number: u64,
    caller_cancel: CancellationToken,
) -> Result<PageReadOutcome, DagTraversalError<LibraryNavError>> {
    let bounds = host.config().bounds;
    let policy = host.config().policy;
    let outcome = host
        .resolve_dag_path_via_envelope_with_cancel(
            envelope_cid,
            resolver,
            caller_cancel,
            build_library_path_step(book_title, page_number, bounds, policy),
        )
        .await?;
    Ok(outcome_from_dag_path(outcome))
}
