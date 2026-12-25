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
//! - [`dag`]: schema-agnostic canonical draft [`DagNode`] tree container and
//!   minimal immutable [`Commit`] record (`0x80..=0xFE` draft namespace,
//!   explicit canonical binary wire codecs, keeping historical `parent` commit
//!   mentions strictly out of visible `links` per ADR 0003).
//! - [`edit`]: generic bottom-up Merkle DAG path-rewrite engine
//!   ([`Host::edit_dag`], [`DagEditCodec`]), built-in [`DagNode`] read/edit
//!   helpers ([`Host::edit_dag_node`], [`Host::edit_dag_nodes`],
//!   [`Host::resolve_dag_node_path`]), and 100% offline immutable commit
//!   chaining ([`Host::commit_edition`], [`Host::read_commit`]).
//! - [`retire`]: local-first edition unpinning and blind visible-link garbage
//!   collection ([`Host::unpin_root`], [`Host::retire_root`],
//!   [`Host::retire_roots`], [`RetireMode`], [`RetiredEdition`]).
//! - [`shard`]: ADR 0014 local five-stage deduplicating shard admission,
//!   CID-verified incremental `delta_bytes` reservation, in-place
//!   `CorruptLocalData` repair, separate bounded wire/retry intake, durable
//!   `ShardId` publisher-fault quarantine, four-claim durable retention
//!   inspection, cache reservations, and shared-object-safe shard release
//!   ([`Host::admit_shard`], [`Host::repair_shard`], [`Host::release_shard`],
//!   [`Host::is_shard_quarantined`], [`Host::is_shard_durably_retained`],
//!   [`ShardFetchSource`], [`CacheReservationGuard`]).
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

pub mod dag;
pub mod edit;
pub mod host;
pub mod peer;
pub mod replication;
pub mod retire;
pub mod shard;
pub mod wire;

pub use dag::{
    COMMIT_PARENT_ABSENT, COMMIT_PARENT_PRESENT, Commit, DAG_NODE_TAG_BRANCH, DAG_NODE_TAG_LEAF,
    DRAFT_COMMIT_ENTITY_TYPE, DRAFT_COMMIT_SCHEMA_VERSION_V1, DRAFT_DAG_NODE_ENTITY_TYPE,
    DRAFT_DAG_NODE_SCHEMA_VERSION_V1, DagNode, decode_commit, decode_commit_object,
    decode_dag_node, decode_dag_node_object, encode_commit, encode_commit_object, encode_dag_node,
    encode_dag_node_object,
};
pub use edit::{
    CommitOptions, CommitReadOutcome, DagEditCodec, DagEditOutcome, DagMutation, DagNodeCodec,
    DagNodeEdit, DagNodeEditOp, DagNodeNavError, DagNodeReadOutcome, DagPathEdit, DagTransformFn,
    EditDiff, EditError, EditOptions, EncodedNodeSpec, LeafTransformFn, PublishedCommit,
};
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
    AnnounceRootOutcome, DEFAULT_MAX_RETIRED_ROOTS, DEFAULT_MAX_TRACKED_ROOTS,
    DEFAULT_RECONCILE_INTERVAL, DEFAULT_REPLICATION_K_TARGET, DEFAULT_REPLICATION_WAKE_JITTER_MAX,
    HostProtocolStateDiagnostics, MAX_TRACKED_ROOTS_LIMIT, ReconciliationReport, ReplicationConfig,
    ReplicationError, ReplicationStats, RootReconciliationReport,
};
pub use retire::{
    RetireError, RetireMode, RetireOptions, RetireRollbackFailure, RetireRollbackOperation,
    RetiredEdition,
};
pub use shard::{
    CacheReservationGuard, DEFAULT_SHARD_MAX_BATCH_ITEMS, DEFAULT_SHARD_MAX_RETRIES_PER_ITEM,
    DEFAULT_SHARD_MAX_TOTAL_RETRIES, DEFAULT_SHARD_MAX_TOTAL_WIRE_BYTES, FetchedShardObject,
    FetchedShardObjectBatch, FetchedShardRecord, PeerObjectShardFetchSource, QUARANTINE_RECORD_LEN,
    QUARANTINE_RECORD_VERSION_DRAFT_V1, RETAINED_SHARD_RECORD_LEN,
    RETAINED_SHARD_RECORD_VERSION_DRAFT_V1, RetainedShardKind, RetainedShardRecord,
    SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_QUARANTINE_NAMESPACE,
    SHARD_RETENTION_NAMESPACE, ShardAcceptanceCapKind, ShardAcceptanceCaps, ShardAdmissionError,
    ShardAdmissionOptions, ShardAdmissionOutcome, ShardAdmissionTelemetry, ShardFetchError,
    ShardFetchRequest, ShardFetchSource, ShardIntakeCaps, ShardQuarantineReason,
    ShardQuarantineRecord, ShardReleaseError, ShardReleaseOptions, ShardReleaseOutcome,
    ShardRetentionStatus, ShardRollbackFailure, ShardRollbackOperation,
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
