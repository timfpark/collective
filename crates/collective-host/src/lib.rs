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
//!   Stage 2 root tracking/announcement/reconciliation/diagnostics,
//!   [`Host::peer_handler`], and structured task startup/shutdown.
//! - [`wire`]: canonical Stage 1/2 peer wire codecs for `GetObject(Cid)`
//!   (data plane; responses carry raw unverified object bytes directly without
//!   redundant outer framing) and distinct Stage 2 control-plane operations
//!   (`HasObject(Cid)`, `ListRoots()`, `AnnounceRoot(Cid)`) for ADR 0008
//!   `control_traffic_fraction` accounting.
//! - [`peer`]: typed outbound [`PeerClient`] enforcing `CallOptions` and
//!   mandatory raw-byte CID verification (surfacing distinct
//!   [`PeerClientError::IntegrityMismatch`] above `TransportError`), plus
//!   inbound [`HostPeerHandler`] serving `GetObject`, `HasObject`,
//!   `ListRoots`, and advisory `AnnounceRoot` without ever allowing remote
//!   peers to mutate or delete `LocalStore`.
//! - [`replication`]: naive Stage 2 schema-agnostic bare-`Cid` Merkle DAG
//!   replication and repair loop (`ReplicationConfig`,
//!   `HostProtocolStateDiagnostics`, `ReconciliationReport`,
//!   `ReplicationStats`, `AnnounceRootOutcome`, `ReplicationError`).

pub mod host;
pub mod peer;
pub mod replication;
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
pub use replication::{
    AnnounceRootOutcome, DEFAULT_MAX_TRACKED_ROOTS, DEFAULT_RECONCILE_INTERVAL,
    DEFAULT_REPLICATION_K_TARGET, DEFAULT_REPLICATION_WAKE_JITTER_MAX,
    HostProtocolStateDiagnostics, MAX_TRACKED_ROOTS_LIMIT, ReconciliationReport, ReplicationConfig,
    ReplicationError, ReplicationStats, RootReconciliationReport,
};
pub use wire::{
    ANNOUNCE_ROOT_RESPONSE_BYTES, AnnounceRootRequest, AnnounceRootResponse, GetObjectRequest,
    HAS_OBJECT_RESPONSE_BYTES, HasObjectRequest, HasObjectResponse, LIST_ROOTS_REQUEST_BYTES,
    ListRootsRequest, ListRootsResponse, MAX_ANNOUNCE_ROOT_REQUEST_BYTES,
    MAX_GET_OBJECT_REQUEST_BYTES, MAX_HAS_OBJECT_REQUEST_BYTES, MAX_LIST_ROOTS_ENTRIES,
    MAX_LIST_ROOTS_RESPONSE_BYTES, MIN_ANNOUNCE_ROOT_REQUEST_BYTES, MIN_GET_OBJECT_REQUEST_BYTES,
    MIN_HAS_OBJECT_REQUEST_BYTES, MIN_LIST_ROOTS_RESPONSE_BYTES, OP_ANNOUNCE_ROOT, OP_GET_OBJECT,
    OP_HAS_OBJECT, OP_LIST_ROOTS, PEER_WIRE_VERSION_DRAFT_V1, PeerWireError,
    decode_announce_root_request, decode_announce_root_request_with_policy,
    decode_announce_root_response, decode_announce_root_response_with_policy,
    decode_get_object_request, decode_get_object_request_with_policy, decode_has_object_request,
    decode_has_object_request_with_policy, decode_has_object_response,
    decode_has_object_response_with_policy, decode_list_roots_request,
    decode_list_roots_request_with_policy, decode_list_roots_response,
    decode_list_roots_response_with_policy, encode_announce_root_request,
    encode_announce_root_request_with_policy, encode_announce_root_response,
    encode_announce_root_response_with_policy, encode_get_object_request,
    encode_get_object_request_with_policy, encode_get_object_response,
    encode_get_object_response_from_arc, encode_has_object_request,
    encode_has_object_request_with_policy, encode_has_object_response,
    encode_has_object_response_with_policy, encode_list_roots_request,
    encode_list_roots_request_with_policy, encode_list_roots_response,
    encode_list_roots_response_with_policy, is_control_operation,
};
