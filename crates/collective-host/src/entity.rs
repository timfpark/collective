//! Stage 1 library application entities ([`Page`], [`Book`], [`Collection`],
//! and [`LibraryEntity`]) with explicit canonical wire encoding and full
//! ADR 0003 / ADR 0009 / ADR 0010 object encode/decode validation.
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

use collective_object::{
    BoundKind, Cid, CompressionCodec, DecodedObject, EncodedObject, FormatPolicy, MIN_CID_WIRE_LEN,
    ObjectBounds, ObjectError, ObjectRef, WriteEncryption, canonical_links_from_refs,
    canonicalize_links, decode_object_for_ref, decode_object_ref_prefix, decode_uvarint,
    encode_object, encode_object_ref_into, encode_uvarint, uvarint_encoded_len,
    validate_canonical_links,
};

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

/// Stage 1 leaf page entity carrying page text/bytes and zero required child
/// links (ADR 0003).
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
    pub fn as_utf8(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(&self.content)
    }

    /// Consume this page and return its owned bytes.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.content
    }

    /// Return the required visible child [`Cid`] links for this page (always
    /// empty).
    #[must_use]
    pub fn required_links(&self) -> Vec<Cid> {
        Vec::new()
    }

    /// Encode this page to its canonical serialized entity payload bytes.
    #[must_use]
    pub fn encode_payload(&self) -> Vec<u8> {
        encode_page(self)
    }

    /// Decode and validate a [`Page`] from canonical serialized entity payload
    /// bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] on bound, policy, header, or framing violations.
    pub fn decode_payload(
        bytes: &[u8],
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        decode_page(bytes, bounds, policy)
    }

    /// Encode this page as a complete content-addressed `collective-object`
    /// stored object with empty visible `links`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if bounds, codec, or policy checks fail.
    pub fn encode_object(
        &self,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        encode_page_object(self, compression, encryption, bounds, policy)
    }

    /// Convenience wrapper encoding this page using Stage 1 draft defaults
    /// (`CompressionCodec::NONE`, [`ObjectBounds::DRAFT_DEFAULT`],
    /// [`FormatPolicy::AllowDraft`]).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if encoding or bounds validation fails.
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

/// Stage 1 book entity with a UTF-8 title, ordered page number -> [`ObjectRef`]
/// map, and optional non-required bare-[`Cid`] mentions excluded from visible
/// object `links` (ADR 0003, ADR 0010).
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
///
/// `pages` entries are serialized in strictly ascending `page_number` order,
/// and `mentions` are serialized in strictly ascending, duplicate-free
/// canonical `Cid` unsigned-byte lexicographic order.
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
    #[must_use]
    pub fn with_page(mut self, page_number: u64, page_ref: ObjectRef) -> Self {
        self.pages.insert(page_number, page_ref);
        self
    }

    /// Attach non-required bare-[`Cid`] mentions (canonicalized in sorted,
    /// duplicate-free order and strictly excluded from visible object `links`
    /// per ADR 0003 and ADR 0010).
    #[must_use]
    pub fn with_mentions(mut self, mentions: impl IntoIterator<Item = Cid>) -> Self {
        self.mentions = canonicalize_links(self.mentions.into_iter().chain(mentions));
        self
    }

    /// Attach a single non-required bare-[`Cid`] mention.
    #[must_use]
    pub fn with_mention(self, mention: Cid) -> Self {
        self.with_mentions(std::iter::once(mention))
    }

    /// Borrow the UTF-8 book title.
    #[must_use]
    pub fn title(&self) -> &str {
        &self.title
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
    #[must_use]
    pub fn mentions(&self) -> &[Cid] {
        &self.mentions
    }

    /// Return the canonically sorted, duplicate-free required visible [`Cid`]
    /// links derived strictly from `self.pages` via `ObjectRef::cid()`.
    ///
    /// Non-required `self.mentions` are never included in visible links.
    #[must_use]
    pub fn required_links(&self) -> Vec<Cid> {
        canonical_links_from_refs(self.pages.values())
    }

    /// Encode this book to its canonical serialized entity payload bytes.
    #[must_use]
    pub fn encode_payload(&self) -> Vec<u8> {
        encode_book(self)
    }

    /// Decode and validate a [`Book`] from canonical serialized entity payload
    /// bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] on bound, policy, header, UTF-8, ordering, or
    /// framing violations.
    pub fn decode_payload(
        bytes: &[u8],
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        decode_book(bytes, bounds, policy)
    }

    /// Encode this book as a complete content-addressed `collective-object`
    /// stored object whose visible `links` equal [`Self::required_links`].
    ///
    /// Per ADR 0010, writers should default to `CompressionCodec::NONE` on
    /// encrypted metadata objects carrying `ObjectRef::Keyed` capabilities.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if bounds, codec, or policy checks fail.
    pub fn encode_object(
        &self,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        encode_book_object(self, compression, encryption, bounds, policy)
    }

    /// Convenience wrapper encoding this book using Stage 1 draft defaults
    /// (`CompressionCodec::NONE`, [`ObjectBounds::DRAFT_DEFAULT`],
    /// [`FormatPolicy::AllowDraft`]).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if encoding or bounds validation fails.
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

/// Stage 1 collection root entity holding an ordered catalog of UTF-8 book
/// titles to [`ObjectRef`] child capabilities (ADR 0003, ADR 0010).
///
/// Canonical wire layout:
/// ```text
/// collection_payload := entity_type (u8 = 0x84)
///                    || schema_version (u8 = 0x81)
///                    || entry_count (uvarint)
///                    || (title_len (uvarint) || title_utf8[title_len]
///                        || book_ref (object_ref))*[entry_count]
/// ```
///
/// Catalog entries are serialized in strictly ascending unsigned-byte
/// lexicographic order of UTF-8 `title` bytes.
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
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            books: BTreeMap::new(),
        }
    }

    /// Insert or replace a catalog entry on this collection builder.
    #[must_use]
    pub fn with_book(mut self, title: impl Into<String>, book_ref: ObjectRef) -> Self {
        self.books.insert(title.into(), book_ref);
        self
    }

    /// Insert or replace a catalog entry in place.
    pub fn insert_book(
        &mut self,
        title: impl Into<String>,
        book_ref: ObjectRef,
    ) -> Option<ObjectRef> {
        self.books.insert(title.into(), book_ref)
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

    /// Encode this collection to its canonical serialized entity payload bytes.
    #[must_use]
    pub fn encode_payload(&self) -> Vec<u8> {
        encode_collection(self)
    }

    /// Decode and validate a [`Collection`] from canonical serialized entity
    /// payload bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] on bound, policy, header, UTF-8, ordering, or
    /// framing violations.
    pub fn decode_payload(
        bytes: &[u8],
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        decode_collection(bytes, bounds, policy)
    }

    /// Encode this collection as a complete content-addressed
    /// `collective-object` stored object whose visible `links` equal
    /// [`Self::required_links`].
    ///
    /// Per ADR 0010, writers should default to `CompressionCodec::NONE` on
    /// encrypted metadata objects carrying `ObjectRef::Keyed` capabilities.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if bounds, codec, or policy checks fail.
    pub fn encode_object(
        &self,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        encode_collection_object(self, compression, encryption, bounds, policy)
    }

    /// Convenience wrapper encoding this collection using Stage 1 draft
    /// defaults (`CompressionCodec::NONE`, [`ObjectBounds::DRAFT_DEFAULT`],
    /// [`FormatPolicy::AllowDraft`]).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if encoding or bounds validation fails.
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

/// Tagged union of all Stage 1 library application entities.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LibraryEntity {
    /// Leaf page entity (`entity_type = 0x82`).
    Page(Page),
    /// Book entity (`entity_type = 0x83`).
    Book(Book),
    /// Collection catalog entity (`entity_type = 0x84`).
    Collection(Collection),
}

impl LibraryEntity {
    /// Return the draft entity-type byte for this entity variant.
    #[must_use]
    pub const fn entity_type(&self) -> u8 {
        match self {
            Self::Page(_) => DRAFT_PAGE_ENTITY_TYPE,
            Self::Book(_) => DRAFT_BOOK_ENTITY_TYPE,
            Self::Collection(_) => DRAFT_COLLECTION_ENTITY_TYPE,
        }
    }

    /// Return the draft schema-version byte for this entity variant.
    #[must_use]
    pub const fn schema_version(&self) -> u8 {
        match self {
            Self::Page(_) => DRAFT_PAGE_SCHEMA_VERSION_V1,
            Self::Book(_) => DRAFT_BOOK_SCHEMA_VERSION_V1,
            Self::Collection(_) => DRAFT_COLLECTION_SCHEMA_VERSION_V1,
        }
    }

    /// Return the canonically sorted, duplicate-free required visible [`Cid`]
    /// links for this entity.
    #[must_use]
    pub fn required_links(&self) -> Vec<Cid> {
        match self {
            Self::Page(page) => page.required_links(),
            Self::Book(book) => book.required_links(),
            Self::Collection(collection) => collection.required_links(),
        }
    }

    /// Encode this entity to its canonical serialized payload bytes.
    #[must_use]
    pub fn encode_payload(&self) -> Vec<u8> {
        encode_library_entity(self)
    }

    /// Decode and dispatch any Stage 1 [`LibraryEntity`] from canonical
    /// serialized entity payload bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] on bound, policy, header, or framing violations.
    pub fn decode_payload(
        bytes: &[u8],
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        decode_library_entity(bytes, bounds, policy)
    }

    /// Encode this entity as a complete content-addressed `collective-object`
    /// stored object.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if bounds, codec, or policy checks fail.
    pub fn encode_object(
        &self,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        encode_library_entity_object(self, compression, encryption, bounds, policy)
    }

    /// Convenience wrapper encoding this entity using Stage 1 draft defaults
    /// (`CompressionCodec::NONE`, [`ObjectBounds::DRAFT_DEFAULT`],
    /// [`FormatPolicy::AllowDraft`]).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if encoding or bounds validation fails.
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
///
/// # Errors
///
/// Returns [`ObjectError::BoundsExceeded`] if `bytes.len()` exceeds
/// `bounds.max_decompressed_bytes`, or [`ObjectError::MalformedEncoding`] on
/// invalid header, policy violation, truncation, or trailing bytes.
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
///
/// Enforces strictly ascending page numbers, canonical sorted duplicate-free
/// bare-`Cid` mentions, valid UTF-8 title, normative bounds, and zero trailing
/// bytes.
///
/// # Errors
///
/// Returns [`ObjectError::BoundsExceeded`],
/// [`ObjectError::UnsortedOrDuplicateLinks`], or
/// [`ObjectError::MalformedEncoding`].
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
///
/// Enforces strictly ascending unsigned-byte UTF-8 title order, normative
/// bounds, and zero trailing bytes.
///
/// # Errors
///
/// Returns [`ObjectError::BoundsExceeded`] or
/// [`ObjectError::MalformedEncoding`].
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

/// Encode any [`LibraryEntity`] to its canonical Stage 1 entity payload bytes.
#[must_use]
pub fn encode_library_entity(entity: &LibraryEntity) -> Vec<u8> {
    match entity {
        LibraryEntity::Page(page) => encode_page(page),
        LibraryEntity::Book(book) => encode_book(book),
        LibraryEntity::Collection(collection) => encode_collection(collection),
    }
}

/// Decode and dispatch any Stage 1 [`LibraryEntity`] from canonical entity
/// payload bytes based on its leading `entity_type` byte.
///
/// # Errors
///
/// Returns [`ObjectError`] on bound, policy, header, or framing violations.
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
    encryption: WriteEncryption<'_>,
) -> Result<(), ObjectError> {
    if matches!(encryption, WriteEncryption::None) && refs.into_iter().any(ObjectRef::is_keyed) {
        return Err(ObjectError::MalformedEncoding {
            detail: "unencrypted parent object cannot contain keyed child references",
        });
    }
    Ok(())
}

/// Construct a complete content-addressed `collective-object` stored object
/// for a [`Page`] (with zero visible `links`).
///
/// # Errors
///
/// Returns [`ObjectError`] if bounds, codec, or policy checks fail.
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
/// for a [`Book`], populating canonically sorted, duplicate-free visible
/// `links` strictly from `book.pages()` via `ObjectRef::cid()` (excluding
/// non-required `book.mentions()`).
///
/// Preserves ADR 0010's blind-host boundary by rejecting
/// [`WriteEncryption::None`] whenever any required page reference is
/// [`ObjectRef::Keyed`] before serializing payload bytes.
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`] if `encryption` is
/// [`WriteEncryption::None`] while any page reference is [`ObjectRef::Keyed`],
/// or another [`ObjectError`] if bounds, codec, or policy checks fail.
pub fn encode_book_object(
    book: &Book,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    reject_unencrypted_keyed_children(book.pages().values(), encryption)?;
    let links = book.required_links();
    let payload = encode_book(book);
    encode_object(&links, &payload, compression, encryption, bounds, policy)
}

/// Construct a complete content-addressed `collective-object` stored object
/// for a [`Collection`], populating canonically sorted, duplicate-free visible
/// `links` from `collection.books()` via `ObjectRef::cid()`.
///
/// Preserves ADR 0010's blind-host boundary by rejecting
/// [`WriteEncryption::None`] whenever any required book reference is
/// [`ObjectRef::Keyed`] before serializing payload bytes.
///
/// # Errors
///
/// Returns [`ObjectError::MalformedEncoding`] if `encryption` is
/// [`WriteEncryption::None`] while any book reference is [`ObjectRef::Keyed`],
/// or another [`ObjectError`] if bounds, codec, or policy checks fail.
pub fn encode_collection_object(
    collection: &Collection,
    compression: CompressionCodec,
    encryption: WriteEncryption<'_>,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<EncodedObject, ObjectError> {
    reject_unencrypted_keyed_children(collection.books().values(), encryption)?;
    let links = collection.required_links();
    let payload = encode_collection(collection);
    encode_object(&links, &payload, compression, encryption, bounds, policy)
}

/// Construct a complete content-addressed `collective-object` stored object
/// for any [`LibraryEntity`].
///
/// # Errors
///
/// Returns [`ObjectError`] if bounds, codec, or policy checks fail.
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
/// [`Page`] object addressed by `reference`, including ADR 0010 reference/codec
/// agreement and Step 6 visible-link cross-checking (confirming zero visible
/// links).
///
/// # Errors
///
/// Returns [`ObjectError`] on any Step 1–6 violation (including
/// [`ObjectError::ReferenceCodecMismatch`], [`ObjectError::MissingPermission`],
/// [`ObjectError::DecryptionFailed`], and [`ObjectError::LinkMismatch`]).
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
/// [`Book`] object addressed by `reference`, including ADR 0010 reference/codec
/// agreement and Step 6 visible-link cross-checking against `book.pages()`
/// (rejecting omitted required links as well as extra links or mentions leaked
/// into visible links).
///
/// # Errors
///
/// Returns [`ObjectError`] on any Step 1–6 violation.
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
/// [`Collection`] object addressed by `reference`, including ADR 0010
/// reference/codec agreement and Step 6 visible-link cross-checking against
/// `collection.books()`.
///
/// # Errors
///
/// Returns [`ObjectError`] on any Step 1–6 violation.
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
/// [`LibraryEntity`] object addressed by `reference`, dispatching by
/// `entity_type` and running Step 6 visible-link cross-checking for the decoded
/// variant.
///
/// # Errors
///
/// Returns [`ObjectError`] on any Step 1–6 violation.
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
