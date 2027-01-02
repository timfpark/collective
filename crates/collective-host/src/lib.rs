//! Core runtime-neutral host orchestration, peer protocol facade, mandatory
//! raw-byte CID verification, schema-agnostic Merkle DAG operations,
//! immutable commit history, living collections, and local shard management for Collective
//! (ADRs 0001, 0002, 0003, 0005, 0006, 0007, 0008, 0009, 0010, 0012, 0013,
//! and 0014).
//!
//! `collective-host` (`kind = "implementation"`, `runtime = "deterministic"`)
//! depends strictly on `contract` and `kit` crates (`collective-object`,
//! `collective-runtime`, `collective-storage`, and `collective-transport`) —
//! never on `collective-sim`, Tokio, Hyper, HTTP, or Tor.
//!
//! Per ADR 0003, `collective-host` contains zero application entity schemas:
//! all public APIs operate strictly on generic Merkle DAG objects, bare
//! `Cid`s, opaque payloads, `ObjectRef` capabilities, `AccessEnvelope`s,
//! immutable `Commit` records, opt-in blind archival `HistoryIndex` pages,
//! and keyless collection policies and heads.
//!
//! Core components:
//! - [`host`]: runtime-neutral [`Host`] orchestration constructed from
//!   [`HostConfig`] and the five injected [`HostCapabilities`] (`Clock`,
//!   `RngSource`, `TaskGroup`, `PeerTransport`, `LocalStore`), providing
//!   local-first object writing and DAG root publishing (with optional
//!   recipient-anonymous `AccessEnvelope` wrapping), local-first verified
//!   object fetch/decode with deterministic peer failover and opportunistic
//!   budget-aware caching, a strictly local [`Host::local_reader`] for saved
//!   editions, generic DAG path and subtree traversal helpers,
//!   Stage 2 root tracking/announcement/reconciliation/diagnostics,
//!   [`Host::peer_handler`], and structured task startup/shutdown.
//! - [`dag`]: generic draft [`DagNode`] tree container using [`DAG_NODE_V1`].
//! - [`edit`]: generic bottom-up Merkle DAG path-rewrite engine
//!   ([`Host::edit_dag`], [`DagEditCodec`]) and built-in [`DagNode`]
//!   read/edit helpers ([`Host::edit_dag_node`], [`Host::edit_dag_nodes`],
//!   [`Host::resolve_dag_node_path`]).
//! - [`commit`]: strictly offline ADR 0013 immutable [`Commit`] saves
//!   ([`Host::write_commit`], [`Host::commit_edition`],
//!   [`Host::commit_eager_revocation`], pending tips in
//!   `collection.local_commits`), local-first reads ([`Host::read_commit`],
//!   [`Host::read_commit_via_envelope`]), bounded cycle-safe history walking
//!   (`Host::walk_commit_history`), opt-in blind archival `HistoryIndex`
//!   rolling-window and paged-chain helpers, and the transitive
//!   history-withholding reader enrollment guard
//!   (`Host::enroll_commit_readers`,
//!   `Host::enroll_commit_readers_via_envelope`).
//! - [`collection`]: durable ADR 0013 policy and head verification, separate
//!   readable-head promotion, local petnames, explicit [`Host::publish_head`],
//!   quarantine, [`Host::prepare_head_resolution`], [`Host::audit_conflict_resolution`]
//!   and read-only [`collection::wire`] exchange on verified sessions with
//!   per-operation serving consent.
//! - [`contact`]: opt-in, pool-local first-peer searches and bounded
//!   introductions (ADR 0020), and separate [`contact::history`] decisions
//!   for returning, rotating and retired serving keys (ADR 0021).
//! - [`retire`]: local-first edition unpinning, opt-in history pins, active
//!   read-cache reservations, and deterministic blind mark-and-sweep garbage
//!   collection ([`Host::unpin_root`], [`Host::retire_root`],
//!   [`Host::retire_roots`], [`Host::collect_garbage`],
//!   [`Host::pin_history_root`], [`Host::unpin_history_root`],
//!   [`Host::reserve_cache_cids`], [`RetireMode`], [`SweepScope`],
//!   [`GcRetention`], [`RetiredEdition`]).
//! - [`shard`]: ADR 0014 local five-stage deduplicating shard admission,
//!   CID-verified incremental `delta_bytes` reservation, in-place
//!   `CorruptLocalData` repair, separate bounded wire/retry intake, durable
//!   `ShardId` publisher-fault quarantine, four-claim durable retention
//!   inspection, cache reservations, and shared-object-safe shard release
//!   ([`Host::admit_shard`], [`Host::repair_shard`], [`Host::release_shard`],
//!   [`Host::is_shard_quarantined`], [`Host::is_shard_durably_retained`],
//!   [`ShardFetchSource`], [`CacheReservationGuard`]).
//! - [`wire`]: explicitly selected public or draft framing for `GetObject(Cid)`
//!   (data plane; responses carry raw unverified object bytes directly without
//!   redundant outer framing) and distinct draft-only control-plane operations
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
//! - [`shard_wire`]: canonical draft (`0x80..=0xFE`) bare-`ShardId` peer wire
//!   operations (`OP_HAS_SHARD`, `OP_LIST_SHARDS`, `OP_ANNOUNCE_SHARD`,
//!   `OP_GET_SHARD_DESCRIPTOR`, `OP_GET_MANIFEST_PAGE`, and chunked
//!   `OP_GET_SHARD_OBJECTS`), typed [`PeerClient`] shard methods,
//!   [`ShardObjectStream`], pull-based streaming [`PeerShardFetchSource`], and
//!   read-only [`HostPeerHandler`] shard dispatch enforcing ADR 0014 durable
//!   complete-replica advertisement and unsolicited/duplicate rejection.
//! - [`shard_replication`]: opt-in full-copy shard replication, discovery,
//!   announcement, and post-departure repair reconciliation over explicitly
//!   supplied bare-`ShardId` cuts ([`ShardReplicationConfig`],
//!   [`Host::admit_built_shard`], [`Host::pull_shard_from_peers`],
//!   [`Host::reconcile_shards_once`], [`Host::announce_shard`]) keeping
//!   whole-DAG Stage 2 replication as the untouched default.
//! - [`recovery`]: opt-in archival symbols, bounded repair and local release.

pub mod collection;
pub mod commit;
pub mod contact;
pub mod dag;
pub mod edit;
pub mod host;
pub mod peer;
pub mod recovery;
pub mod replication;
pub mod retire;
pub mod shard;
pub mod shard_replication;
pub mod shard_wire;
pub mod wire;

pub use collection::wire::{
    CollectionPeerError, CollectionRequest, CollectionScope, FetchedGovernanceConflict,
    FetchedPolicyChain, MAX_COLLECTION_REQUEST_BYTES, MAX_EQUIVOCATION_RESPONSE_BYTES,
    MAX_GOVERNANCE_CONFLICT_RESPONSE_BYTES, MAX_POLICY_PAGE_BYTES, MAX_POLICY_RECORD_BYTES,
    MAX_PUBLIC_RELEASE_HEADS, MAX_PUBLIC_RELEASE_REQUEST_BYTES, MAX_SIGNED_HEAD_RESPONSE_BYTES,
    OP_GET_EQUIVOCATION_PROOF, OP_GET_GOVERNANCE_CONFLICT, OP_GET_POLICY_CHAIN,
    OP_GET_PUBLIC_RELEASE, OP_GET_SIGNED_HEAD, POLICIES_PER_PAGE, PublicRelease,
    PublicReleaseError, PublicReleasePage, PublicReleaseReader, ShareLimits, ShareRequest,
    ShareResource, is_collection_control_operation,
};
pub use collection::{
    CollectionState, CollectionStateError, CollectionVerifier, ConflictAccess, ConflictAudit,
    HeadDurability, HeadFlushConfirmation, HeadRejection, HeadResolution, ReaderRoster,
    ResolutionOptions, ResolutionWarning, RosterResolver, SupersededConflict,
};
pub use commit::{
    AuthorVerificationStatus, Commit, CommitAuthor, CommitBounds, CommitHistoryEntry,
    CommitHistoryWalk, CommitLoader, CommitOptions, CommitParentRef, CommitReadOutcome,
    DEFAULT_MAX_HISTORY_INDEX_WALK_PAGES, DEFAULT_MAX_HISTORY_WALK_COMMITS, EnrollmentError,
    EnrollmentHistoryPolicy, EnrollmentOptions, EnrollmentOutcome, FnCommitLoader, HistoryIndex,
    HistoryIndexOptions, HistoryIndexPageEntry, HistoryIndexReadOutcome, HistoryIndexWalk,
    HistoryIndexWalkOptions, HistoryParentStopReason, HistoryWalkOptions, LOCAL_COMMITS_NAMESPACE,
    LoadedCommit, PendingLocalCommitTip, PublishedCommit, PublishedHistoryIndex,
    PublishedHistoryIndexChain, StoppedParentCommit, UnauthorizedHistoryAction,
    decode_pending_local_commit_tip, encode_pending_local_commit_tip,
    walk_commit_history_with_loader,
};
pub use dag::{
    DAG_NODE_TAG_BRANCH, DAG_NODE_TAG_LEAF, DAG_NODE_V1, DagNode, decode_dag_node,
    decode_dag_node_for_ref, decode_dag_node_object, encode_dag_node, encode_dag_node_object,
};
pub use edit::{
    DagEditCodec, DagEditOutcome, DagMutation, DagNodeCodec, DagNodeEdit, DagNodeEditOp,
    DagNodeNavError, DagNodeReadOutcome, DagPathEdit, DagTransformFn, EditDiff, EditError,
    EditOptions, EncodedNodeSpec, LeafTransformFn,
};
pub use host::{
    AccessGrantBuilder, AccessGrantResolver, CachePolicy, DEFAULT_MAX_RETRIES_PER_PEER,
    DEFAULT_RETRY_BACKOFF_BASE, DEFAULT_RETRY_BACKOFF_MAX, DagPathOutcome, DagPathStep,
    DagSubtreeBytesOutcome, DagSubtreeOutcome, DagTraversalError, DraftAccessGrantBuilder,
    DraftAccessGrantResolver, FetchedObjectBytes, Host, HostCapabilities, HostConfig, LocalReader,
    ObjectEncryption, ObjectReadOutcome, PeerOrder, PublishAccessEnvelope, PublishError,
    PublishOptions, PublishedAccessEnvelope, PublishedBatch, PublishedDag, PublishedObject,
    ReadError, ReadHintContext, ReadPeerHints, ReadTelemetry, ResolvedAccessEnvelope,
    RollbackFailure, RollbackOperation, StepError,
};
pub use peer::{FetchAndStoreError, HostPeerHandler, PeerClient, PeerClientError};
pub use replication::{
    AnnounceRootOutcome, DEFAULT_MAX_RETIRED_ROOTS, DEFAULT_MAX_TRACKED_ROOTS,
    DEFAULT_RECONCILE_INTERVAL, DEFAULT_REPLICATION_K_TARGET, DEFAULT_REPLICATION_WAKE_JITTER_MAX,
    FetchStoreIntent, HostProtocolStateDiagnostics, MAX_TRACKED_ROOTS_LIMIT, ReconciliationReport,
    ReplicationConfig, ReplicationError, ReplicationEvent, ReplicationObserver, ReplicationStats,
    RootReconciliationReport,
};
pub use retire::{
    CacheReservation, GcRetention, HISTORY_PINS_NAMESPACE, RetireError, RetireMode, RetireOptions,
    RetireRollbackFailure, RetireRollbackOperation, RetiredEdition, SweepScope,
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
    ShardFetchPipeline, ShardFetchRequest, ShardFetchSource, ShardIntakeCaps,
    ShardQuarantineReason, ShardQuarantineRecord, ShardReleaseError, ShardReleaseOptions,
    ShardReleaseOutcome, ShardRetentionStatus, ShardRollbackFailure, ShardRollbackOperation,
};
pub use shard_replication::{
    AnnounceShardOutcome, BuiltShardFetchSource, DEFAULT_MAX_RELEASED_SHARDS,
    DEFAULT_MAX_TRACKED_SHARDS, DEFAULT_SHARD_RECONCILE_INTERVAL,
    DEFAULT_SHARD_REPLICATION_K_TARGET, DEFAULT_SHARD_WAKE_JITTER_MAX, MAX_TRACKED_SHARDS_LIMIT,
    ShardProtocolStateDiagnostics, ShardReconciliationAction, ShardReconciliationReport,
    ShardReplicationConfig, ShardReplicationError, ShardReplicationStats,
    SingleShardReconciliationReport,
};
pub use shard_wire::{
    ANNOUNCE_SHARD_RESPONSE_BYTES, AnnounceShardRequest, AnnounceShardResponse,
    GetManifestPageRequest, GetShardDescriptorRequest, GetShardObjectsRequest,
    HAS_SHARD_RESPONSE_BYTES, HasShardRequest, HasShardResponse, LIST_SHARDS_REQUEST_BYTES,
    ListShardsRequest, ListShardsResponse, MAX_ANNOUNCE_SHARD_REQUEST_BYTES,
    MAX_GET_MANIFEST_PAGE_REQUEST_BYTES, MAX_GET_SHARD_DESCRIPTOR_REQUEST_BYTES,
    MAX_GET_SHARD_OBJECTS_REQUEST_BYTES, MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES,
    MAX_HAS_SHARD_REQUEST_BYTES, MAX_LIST_SHARDS_ENTRIES, MAX_LIST_SHARDS_RESPONSE_BYTES,
    MIN_ANNOUNCE_SHARD_REQUEST_BYTES, MIN_GET_MANIFEST_PAGE_REQUEST_BYTES,
    MIN_GET_SHARD_DESCRIPTOR_REQUEST_BYTES, MIN_GET_SHARD_OBJECTS_REQUEST_BYTES,
    MIN_HAS_SHARD_REQUEST_BYTES, MIN_LIST_SHARDS_RESPONSE_BYTES,
    MIN_SHARD_OBJECT_STREAM_FRAME_BYTES, OP_ANNOUNCE_SHARD, OP_GET_MANIFEST_PAGE,
    OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS, OP_HAS_SHARD, OP_LIST_SHARDS,
    PeerShardFetchSource, SHARD_OBJECT_STREAM_FRAME_MAX_OVERHEAD, ShardObjectStream,
    ShardObjectStreamFrame, ShardPeerClientError, VerifiedShardDescriptor,
    decode_announce_shard_request, decode_announce_shard_request_with_policy,
    decode_announce_shard_response, decode_announce_shard_response_with_policy,
    decode_get_manifest_page_request, decode_get_manifest_page_request_with_policy,
    decode_get_shard_descriptor_request, decode_get_shard_descriptor_request_with_policy,
    decode_get_shard_objects_request, decode_get_shard_objects_request_with_policy,
    decode_has_shard_request, decode_has_shard_request_with_policy, decode_has_shard_response,
    decode_has_shard_response_with_policy, decode_list_shards_request,
    decode_list_shards_request_with_policy, decode_list_shards_response,
    decode_list_shards_response_with_policy, decode_shard_object_stream_frame,
    decode_shard_object_stream_frame_bytes_with_policy,
    decode_shard_object_stream_frame_with_policy, encode_announce_shard_request,
    encode_announce_shard_request_with_policy, encode_announce_shard_response,
    encode_announce_shard_response_with_policy, encode_get_manifest_page_request,
    encode_get_manifest_page_request_with_policy, encode_get_manifest_page_response,
    encode_get_manifest_page_response_from_arc, encode_get_shard_descriptor_request,
    encode_get_shard_descriptor_request_with_policy, encode_get_shard_descriptor_response,
    encode_get_shard_descriptor_response_from_arc, encode_get_shard_objects_request,
    encode_get_shard_objects_request_with_policy, encode_has_shard_request,
    encode_has_shard_request_with_policy, encode_has_shard_response,
    encode_has_shard_response_with_policy, encode_list_shards_request,
    encode_list_shards_request_with_policy, encode_list_shards_response,
    encode_list_shards_response_with_policy, encode_shard_object_stream_frame,
    encode_shard_object_stream_frame_with_policy, is_shard_control_operation,
    is_shard_payload_operation, shard_object_stream_frame_max_bytes,
};
pub use wire::{
    ANNOUNCE_ROOT_RESPONSE_BYTES, AnnounceRootRequest, AnnounceRootResponse, GetObjectRequest,
    HAS_OBJECT_RESPONSE_BYTES, HasObjectRequest, HasObjectResponse, LIST_ROOTS_REQUEST_BYTES,
    ListRootsRequest, ListRootsResponse, MAX_ANNOUNCE_ROOT_REQUEST_BYTES,
    MAX_GET_OBJECT_REQUEST_BYTES, MAX_HAS_OBJECT_REQUEST_BYTES, MAX_LIST_ROOTS_ENTRIES,
    MAX_LIST_ROOTS_RESPONSE_BYTES, MIN_ANNOUNCE_ROOT_REQUEST_BYTES, MIN_GET_OBJECT_REQUEST_BYTES,
    MIN_HAS_OBJECT_REQUEST_BYTES, MIN_LIST_ROOTS_RESPONSE_BYTES, OP_ANNOUNCE_ROOT, OP_GET_OBJECT,
    OP_HAS_OBJECT, OP_LIST_ROOTS, PEER_WIRE_VERSION_DRAFT_V1, PEER_WIRE_VERSION_PUBLIC_V1,
    PeerWireError, decode_announce_root_request, decode_announce_root_request_with_policy,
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
    encode_list_roots_response_with_policy, is_control_operation, is_payload_operation,
};
