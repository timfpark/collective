//! Core runtime-neutral host orchestration, peer protocol facade, mandatory
//! raw-byte CID verification, and schema-agnostic Merkle DAG operations for
//! Collective (ADRs 0001, 0002, 0003, 0005, 0006, 0007, 0008, 0009, and 0010).
//!
//! `collective-host` (`kind = "implementation"`, `runtime = "deterministic"`)
//! depends strictly on `contract` and `kit` crates (`collective-object`,
//! `collective-runtime`, `collective-storage`, and `collective-transport`) —
//! never on `collective-sim`, Tokio, Hyper, HTTP, or Tor.
//!
//! Per ADR 0003, `collective-host` contains zero application entity schemas:
//! all public APIs operate strictly on generic Merkle DAG objects, bare
//! `Cid`s, opaque payloads, `ObjectRef` capabilities, and `AccessEnvelope`s.
//!
//! Core components:
//! - [`host`]: runtime-neutral [`Host`] orchestration constructed from
//!   [`HostConfig`] and the five injected [`HostCapabilities`] (`Clock`,
//!   `RngSource`, `TaskGroup`, `PeerTransport`, `LocalStore`), providing
//!   local-first object writing and DAG root publishing (with optional
//!   recipient-anonymous `AccessEnvelope` wrapping), local-first verified
//!   object fetch/decode with deterministic peer failover and opportunistic
//!   budget-aware caching, generic DAG path and subtree traversal helpers,
//!   [`Host::peer_handler`], and structured task startup/shutdown.
//! - [`wire`]: canonical Stage 1 peer wire encoding for `GetObject(Cid)` where
//!   responses carry raw unverified object bytes directly without redundant
//!   outer framing.
//! - [`peer`]: typed outbound [`PeerClient`] enforcing `CallOptions` and
//!   mandatory raw-byte CID verification (surfacing distinct
//!   [`PeerClientError::IntegrityMismatch`] above `TransportError`), plus
//!   read-only inbound [`HostPeerHandler`] serving `GetObject` from
//!   `LocalStore`.

pub mod host;
pub mod peer;
pub mod wire;

pub use host::{
    AccessGrantBuilder, AccessGrantResolver, CachePolicy, DEFAULT_MAX_RETRIES_PER_PEER,
    DEFAULT_RETRY_BACKOFF_BASE, DEFAULT_RETRY_BACKOFF_MAX, DagPathOutcome, DagPathStep,
    DagSubtreeBytesOutcome, DagSubtreeOutcome, DagTraversalError, DraftAccessGrantBuilder,
    DraftAccessGrantResolver, FetchedObjectBytes, Host, HostCapabilities, HostConfig,
    ObjectEncryption, ObjectReadOutcome, PeerOrder, PublishAccessEnvelope, PublishError,
    PublishOptions, PublishedAccessEnvelope, PublishedBatch, PublishedDag, PublishedObject,
    ReadError, ReadTelemetry, ResolvedAccessEnvelope, RollbackFailure, RollbackOperation,
    StepError,
};
pub use peer::{FetchAndStoreError, HostPeerHandler, PeerClient, PeerClientError};
pub use wire::{
    GetObjectRequest, MAX_GET_OBJECT_REQUEST_BYTES, MIN_GET_OBJECT_REQUEST_BYTES, OP_GET_OBJECT,
    PEER_WIRE_VERSION_DRAFT_V1, PeerWireError, decode_get_object_request,
    decode_get_object_request_with_policy, encode_get_object_request,
    encode_get_object_request_with_policy, encode_get_object_response,
    encode_get_object_response_from_arc,
};
