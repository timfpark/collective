//! Core runtime-neutral host orchestration, peer protocol facade, mandatory
//! raw-byte CID verification, and Stage 1 library entities for Collective
//! (ADRs 0001, 0002, 0003, 0005, 0006, 0007, 0008, 0009, and 0010).
//!
//! `collective-host` (`kind = "implementation"`, `runtime = "deterministic"`)
//! depends strictly on `contract` and `kit` crates (`collective-object`,
//! `collective-runtime`, `collective-storage`, and `collective-transport`) —
//! never on `collective-sim`, Tokio, Hyper, HTTP, or Tor.
//!
//! Core components:
//! - [`host`]: Stage 1 [`Host`] orchestration constructed from [`HostConfig`]
//!   and the five injected runtime-neutral [`HostCapabilities`] (`Clock`,
//!   `RngSource`, `TaskGroup`, `PeerTransport`, `LocalStore`), providing local
//!   collection publishing, local-first verified `R1 -> B1 -> P1` page reads
//!   with deterministic peer failover and opportunistic caching,
//!   [`Host::peer_handler`], and structured task startup/shutdown.
//! - [`wire`]: canonical Stage 1 peer wire encoding for `GetObject(Cid)` where
//!   responses carry raw unverified object bytes directly without redundant
//!   outer framing.
//! - [`peer`]: typed outbound [`PeerClient`] enforcing `CallOptions` and
//!   mandatory raw-byte CID verification (surfacing distinct
//!   [`PeerClientError::IntegrityMismatch`] above `TransportError`), plus
//!   read-only inbound [`HostPeerHandler`] serving `GetObject` from
//!   `LocalStore`.
//! - [`entity`]: canonical Stage 1 library entities ([`Page`], [`Book`],
//!   [`Collection`], and [`LibraryEntity`]) carrying tagged `ObjectRef`
//!   capabilities inside opaque payloads, building sorted duplicate-free
//!   visible `links` from `.cid()`, and validating the full ADR 0009/0010
//!   six-step decoding pipeline.

pub mod entity;
pub mod host;
pub mod peer;
pub mod wire;

pub use entity::{
    Book, Collection, DRAFT_BOOK_ENTITY_TYPE, DRAFT_BOOK_SCHEMA_VERSION_V1,
    DRAFT_COLLECTION_ENTITY_TYPE, DRAFT_COLLECTION_SCHEMA_VERSION_V1, DRAFT_PAGE_ENTITY_TYPE,
    DRAFT_PAGE_SCHEMA_VERSION_V1, LibraryEntity, Page, decode_book, decode_book_object,
    decode_collection, decode_collection_object, decode_library_entity,
    decode_library_entity_object, decode_page, decode_page_object, encode_book, encode_book_object,
    encode_collection, encode_collection_object, encode_library_entity,
    encode_library_entity_object, encode_page, encode_page_object,
};
pub use host::{
    AccessGrantBuilder, AccessGrantResolver, BookDraft, CachePolicy, CollectionDraft,
    DEFAULT_MAX_RETRIES_PER_PEER, DEFAULT_RETRY_BACKOFF_BASE, DEFAULT_RETRY_BACKOFF_MAX,
    DraftAccessGrantBuilder, DraftAccessGrantResolver, Host, HostCapabilities, HostConfig,
    PageReadOutcome, PeerOrder, PublishAccessEnvelope, PublishError, PublishMode, PublishOptions,
    PublishedAccessEnvelope, PublishedCollection, ReadPageError, ReadStage, ReadTelemetry,
    RollbackFailure, RollbackOperation,
};
pub use peer::{FetchAndStoreError, HostPeerHandler, PeerClient, PeerClientError};
pub use wire::{
    GetObjectRequest, MAX_GET_OBJECT_REQUEST_BYTES, MIN_GET_OBJECT_REQUEST_BYTES, OP_GET_OBJECT,
    PEER_WIRE_VERSION_DRAFT_V1, PeerWireError, decode_get_object_request,
    decode_get_object_request_with_policy, encode_get_object_request,
    encode_get_object_request_with_policy, encode_get_object_response,
    encode_get_object_response_from_arc,
};
