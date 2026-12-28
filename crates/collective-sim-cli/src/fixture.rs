//! Internal Stage 1 library workload fixture (`Collection` -> `Book` -> `Page`)
//! layered on top of `collective-host`'s schema-agnostic Merkle DAG APIs
//! (ADRs 0003, 0008, 0009, 0010, and 0016).
//!
//! `draft-namespaced-library-v0` uses serialization `0x82` and a library
//! namespace distinct from core entities. Only the mixed citation replay
//! supports the original tags. Every navigable child reference uses tagged
//! [`ObjectRef`] (`Public` or `Keyed`) inside opaque entity payloads, while
//! visible object `links` contain strictly the canonically sorted,
//! duplicate-free bare [`Cid`] values extracted via `.cid()` — never
//! decryption keys and never non-required `Book` mentions.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use collective_host::{
    AccessGrantResolver, DagPathOutcome, DagPathStep, DagTraversalError, Host,
    PublishAccessEnvelope, PublishError, PublishOptions, PublishedAccessEnvelope, ReadTelemetry,
    StepError,
};
use collective_object::{
    BoundKind, Cid, CodecStage, CompressionCodec, DecodedObject, EncodedObject, FormatPolicy,
    MIN_CID_WIRE_LEN, ObjectBounds, ObjectError, ObjectKey, ObjectRef, Schema, SerializationCodec,
    UnsupportedCodecReason, WriteEncryption, canonical_links_from_refs, canonicalize_links,
    decode_object_ref_prefix, decode_uvarint, encode_object_ref_into,
    encode_object_with_serialization, encode_uvarint, validate_canonical_links,
};
use collective_runtime::{CancellationToken, CryptoRngStream, DeterministicRngExt};

const fn schema(entity_type: &'static str) -> Schema<'static> {
    Schema {
        namespace_uuid: 0xed9d3adb_e0e5_496f_a443_bbbeb834887c_u128.to_be_bytes(),
        entity_type,
        schema_version: 1,
    }
}

pub(crate) const PAGE_V1: Schema<'static> = schema("page");
pub(crate) const BOOK_V1: Schema<'static> = schema("book");
pub(crate) const COLLECTION_V1: Schema<'static> = schema("collection");
const SERIALIZATION: SerializationCodec = SerializationCodec::DRAFT_NAMESPACED_V1;
const WRONG_KIND: ObjectError = ObjectError::MalformedEncoding {
    detail: "library object does not match the required kind",
};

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
/// page_payload := PAGE_V1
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

    /// Convenience wrapper encoding this page using Stage 1 draft defaults.
    #[cfg(test)]
    pub fn encode_draft_object(
        &self,
        encryption: WriteEncryption<'_>,
    ) -> Result<EncodedObject, ObjectError> {
        LibraryEntity::Page(self.clone()).encode_draft_object(encryption)
    }
}

/// Stage 1 book fixture entity with a UTF-8 title, ordered page number ->
/// [`ObjectRef`] map, and optional non-required bare-[`Cid`] mentions excluded
/// from visible object `links` (ADR 0003, ADR 0010).
///
/// Canonical wire layout:
/// ```text
/// book_payload := BOOK_V1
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

    /// Convenience wrapper encoding this book using Stage 1 draft defaults.
    #[cfg(test)]
    pub fn encode_draft_object(
        &self,
        encryption: WriteEncryption<'_>,
    ) -> Result<EncodedObject, ObjectError> {
        LibraryEntity::Book(self.clone()).encode_draft_object(encryption)
    }
}

/// Stage 1 collection root fixture entity holding an ordered catalog of UTF-8
/// book titles to [`ObjectRef`] child capabilities (ADR 0003, ADR 0010).
///
/// Canonical wire layout:
/// ```text
/// collection_payload := COLLECTION_V1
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

    /// Convenience wrapper encoding this collection using Stage 1 draft defaults.
    #[cfg(test)]
    pub fn encode_draft_object(
        &self,
        encryption: WriteEncryption<'_>,
    ) -> Result<EncodedObject, ObjectError> {
        LibraryEntity::Collection(self.clone()).encode_draft_object(encryption)
    }
}

/// Tagged union of all Stage 1 library fixture entities.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LibraryEntity {
    Page(Page),
    Book(Book),
    Collection(Collection),
}

impl LibraryEntity {
    pub(crate) fn encode_fields(&self, out: &mut Vec<u8>) {
        match self {
            Self::Page(page) => encode_bytes_field(page.content(), out),
            Self::Book(book) => {
                encode_bytes_field(book.title.as_bytes(), out);
                encode_uvarint(book.pages.len() as u64, out);
                for (&number, page) in &book.pages {
                    encode_uvarint(number, out);
                    encode_object_ref_into(page, out);
                }
                encode_uvarint(book.mentions.len() as u64, out);
                for mention in &book.mentions {
                    out.extend_from_slice(mention.as_canonical_bytes());
                }
            }
            Self::Collection(collection) => {
                encode_uvarint(collection.books.len() as u64, out);
                for (title, book) in &collection.books {
                    encode_bytes_field(title.as_bytes(), out);
                    encode_object_ref_into(book, out);
                }
            }
        }
    }

    pub(crate) fn payload(&self) -> Result<Vec<u8>, ObjectError> {
        let schema = match self {
            Self::Page(_) => PAGE_V1,
            Self::Book(_) => BOOK_V1,
            Self::Collection(_) => COLLECTION_V1,
        };
        let mut out = Vec::new();
        schema.encode_prefix(&mut out)?;
        self.encode_fields(&mut out);
        Ok(out)
    }

    pub(crate) fn checked_refs(&self, encrypted: bool) -> Result<Vec<&ObjectRef>, ObjectError> {
        let refs: Vec<_> = match self {
            Self::Page(_) => Vec::new(),
            Self::Book(book) => book.pages().values().collect(),
            Self::Collection(collection) => collection.books().values().collect(),
        };
        let mut seen = BTreeMap::new();
        for &child in &refs {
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
        Ok(refs)
    }

    pub fn encode_object(
        &self,
        compression: CompressionCodec,
        encryption: WriteEncryption<'_>,
        bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) -> Result<EncodedObject, ObjectError> {
        let refs = self.checked_refs(!matches!(encryption, WriteEncryption::None))?;
        encode_object_with_serialization(
            &canonical_links_from_refs(refs),
            &self.payload()?,
            SERIALIZATION,
            compression,
            encryption,
            bounds,
            policy,
        )
    }

    /// Convenience wrapper encoding this entity using Stage 1 draft defaults.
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

pub(crate) fn decode_page_fields(rest: &[u8]) -> Result<Page, ObjectError> {
    let (content, remaining) =
        decode_bytes_field(rest, "Page content length extends past end of input")?;
    if !remaining.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes after Page payload",
        });
    }
    Ok(Page::new(content.to_vec()))
}

pub(crate) fn decode_book_fields(rest: &[u8], bounds: &ObjectBounds) -> Result<Book, ObjectError> {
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

pub(crate) fn decode_collection_fields(
    rest: &[u8],
    bounds: &ObjectBounds,
) -> Result<Collection, ObjectError> {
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

/// Step 6 after CID verification and bounded decoding of the entire payload.
pub(crate) fn decode_library_entity(
    cid: &Cid,
    decoded: &DecodedObject,
    bounds: &ObjectBounds,
) -> Result<LibraryEntity, ObjectError> {
    let header = decoded.codec_header();
    if header.serialization() != SERIALIZATION {
        return Err(ObjectError::UnsupportedCodec {
            stage: CodecStage::Serialization,
            id: header.serialization().as_u8(),
            reason: UnsupportedCodecReason::Unknown,
        });
    }
    let (schema, fields) = Schema::decode_prefix(decoded.entity_bytes())?;
    let entity = match schema {
        PAGE_V1 => LibraryEntity::Page(decode_page_fields(fields)?),
        BOOK_V1 => LibraryEntity::Book(decode_book_fields(fields, bounds)?),
        COLLECTION_V1 => LibraryEntity::Collection(decode_collection_fields(fields, bounds)?),
        _ => return Err(schema.unsupported(cid)),
    };
    decoded.verify_required_refs(entity.checked_refs(header.is_encrypted())?)?;
    Ok(entity)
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
    let (decoded, LibraryEntity::Page(page)) =
        decode_library_entity_object(reference, raw_bytes, bounds, policy)?
    else {
        return Err(WRONG_KIND);
    };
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
    let (decoded, LibraryEntity::Book(book)) =
        decode_library_entity_object(reference, raw_bytes, bounds, policy)?
    else {
        return Err(WRONG_KIND);
    };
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
    let (decoded, LibraryEntity::Collection(collection)) =
        decode_library_entity_object(reference, raw_bytes, bounds, policy)?
    else {
        return Err(WRONG_KIND);
    };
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
    let decoded = collective_object::decode_object_with_serialization(
        reference.cid(),
        raw_bytes,
        reference.key(),
        SERIALIZATION,
        bounds,
        policy,
    )?;
    let entity = decode_library_entity(reference.cid(), &decoded, bounds)?;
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
enum CollectionPublishMode {
    Public,
    Keyed {
        rng: CryptoRngStream,
        access_envelope: Option<PublishAccessEnvelope>,
    },
}

/// Options controlling [`publish_collection`].
pub struct CollectionPublishOptions {
    mode: CollectionPublishMode,
    page_compression: CompressionCodec,
    pin_roots: Option<bool>,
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
    pub fn keyed(rng: CryptoRngStream, access_envelope: Option<PublishAccessEnvelope>) -> Self {
        Self {
            mode: CollectionPublishMode::Keyed {
                rng,
                access_envelope,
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
/// with one injected key stream and a single [`Host::publish_dag`] batch.
pub async fn publish_collection(
    host: &Host,
    draft: &CollectionDraft,
    mut options: CollectionPublishOptions,
) -> Result<PublishedCollection, PublishError> {
    if host.is_shut_down() {
        return Err(PublishError::ShutDown);
    }

    let mut ordered_objects: Vec<EncodedObject> = Vec::new();
    let mut seen_cids: BTreeSet<Cid> = BTreeSet::new();
    let config = host.config();
    let mut write = |entity: LibraryEntity, compression| -> Result<ObjectRef, ObjectError> {
        let encode = |encryption| {
            entity.encode_object(compression, encryption, &config.bounds, config.policy)
        };
        let (encoded, reference) = match &mut options.mode {
            CollectionPublishMode::Public => {
                let encoded = encode(WriteEncryption::None)?;
                let reference = encoded.public_ref();
                (encoded, reference)
            }
            CollectionPublishMode::Keyed { rng, .. } => {
                let key = ObjectKey::from_array(rng.fill_array());
                let encoded = encode(WriteEncryption::DraftAeadV1 {
                    key: &key,
                    nonce: rng.fill_array(),
                })?;
                let reference = ObjectRef::keyed(encoded.cid().clone(), key);
                (encoded, reference)
            }
        };
        if seen_cids.insert(encoded.cid().clone()) {
            ordered_objects.push(encoded);
        }
        Ok(reference)
    };
    let mut book_refs: BTreeMap<String, ObjectRef> = BTreeMap::new();
    let mut page_refs: BTreeMap<String, BTreeMap<u64, ObjectRef>> = BTreeMap::new();

    for (catalog_title, book_draft) in &draft.books {
        let mut this_book_pages: BTreeMap<u64, ObjectRef> = BTreeMap::new();
        for (&page_number, content) in &book_draft.pages {
            let page_ref = write(
                LibraryEntity::Page(Page::new(content.clone())),
                options.page_compression,
            )?;
            this_book_pages.insert(page_number, page_ref);
        }

        let book = Book::new(book_draft.title.clone(), this_book_pages.clone())
            .with_mentions(book_draft.mentions.iter().cloned());
        let book_ref = write(LibraryEntity::Book(book), CompressionCodec::NONE)?;
        book_refs.insert(catalog_title.clone(), book_ref);
        page_refs.insert(catalog_title.clone(), this_book_pages);
    }

    let collection = Collection::new(book_refs.clone());
    let root_ref = write(
        LibraryEntity::Collection(collection),
        CompressionCodec::NONE,
    )?;

    let mut dag_options = PublishOptions::new();
    if let Some(pin) = options.pin_roots {
        dag_options = dag_options.with_pin_roots(pin);
    }
    if let CollectionPublishMode::Keyed {
        access_envelope: Some(spec),
        ..
    } = options.mode
    {
        dag_options = dag_options.with_access_envelope(spec);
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
) -> impl FnMut(
    usize,
    &ObjectRef,
    DecodedObject,
) -> Result<DagPathStep<Page>, StepError<LibraryNavError>>
+ 'a {
    move |depth, node_ref, decoded| {
        let entity = decode_library_entity(node_ref.cid(), &decoded, &bounds)
            .map_err(StepError::InvalidObject)?;
        match (depth, entity) {
            (0, LibraryEntity::Collection(collection)) => {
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
            (1, LibraryEntity::Book(book)) => {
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
            (2, LibraryEntity::Page(page)) => Ok(DagPathStep::Done(page)),
            _ => Err(StepError::InvalidObject(WRONG_KIND)),
        }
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
    let outcome = host
        .resolve_dag_path_with_cancel(
            root,
            caller_cancel,
            build_library_path_step(book_title, page_number, bounds),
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
    let outcome = host
        .resolve_dag_path_via_envelope_with_cancel(
            envelope_cid,
            resolver,
            caller_cancel,
            build_library_path_step(book_title, page_number, bounds),
        )
        .await?;
    Ok(outcome_from_dag_path(outcome))
}
