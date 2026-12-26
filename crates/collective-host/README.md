# collective-host

- **Kind:** `implementation`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`,
  `collective-storage`, `collective-transport`

## Responsibility

`collective-host` owns Collective's core runtime-neutral host protocol
orchestration and schema-agnostic Merkle directed acyclic graph (DAG)
operations: the `Host` local-first object writer, DAG root publisher,
verified object reader, generic DAG path/subtree traverser, canonical peer wire
codecs, typed outbound peer clients with mandatory raw-byte content identifier
(CID) verification (`IntegrityMismatch`), and read-only inbound `PeerHandler`
dispatch over `LocalStore`, as specified in
[ADR 0001](../../docs/adrs/0001-decentralized-local-first-storage.md),
[ADR 0002](../../docs/adrs/0002-immutable-content-addressed-merkle-dags.md),
[ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md),
[ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md),
[ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
[ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md),
[ADR 0012](../../docs/adrs/0012-threat-model-and-privacy-goals.md),
[ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md),
and [ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md).

Per ADR 0003, `collective-host` is strictly schema-agnostic and embeds no
application entity schemas: all public APIs operate strictly on generic Merkle
DAG objects, bare `Cid`s, opaque payloads, tagged `ObjectRef` capabilities, and
`AccessEnvelope`s. Under ADR 0007's zero-sibling-`implementation` rule,
`collective-host` depends strictly on `contract` and `kit` crates — never on
`collective-sim`, Tokio, Hyper, HTTP, or Tor — so host protocol logic runs
identically inside the deterministic simulator and production binaries.

## Public boundary

- **Schema-agnostic host orchestration (`host`):**
  - `Host`, `HostConfig`, `HostCapabilities`, `CachePolicy`, and `PeerOrder`:
    constructs a host strictly from injected configuration and the five
    runtime-neutral capabilities (`Clock`, `RngSource`, `TaskGroup`,
    `PeerTransport`, `LocalStore`) without simulator checks, exposes
    `peer_handler() -> Arc<dyn PeerHandler>` for transport-agnostic wiring, and
    manages structured startup, background tasks, and synchronous shutdown via
    `TaskGroup`.
  - Generic local-first object write & DAG root publish API (`encode_object`,
    `encode_access_envelope`, `write_object`, `write_objects`, `publish_dag`,
    `publish_access_envelope`, `ObjectEncryption`, `PublishOptions`,
    `PublishAccessEnvelope`, `PublishedAccessEnvelope`, `PublishedObject`,
    `PublishedBatch`, `PublishedDag`, `AccessGrantBuilder`,
    `AccessGrantResolver`, `DraftAccessGrantBuilder`,
    `DraftAccessGrantResolver`, `PublishError`, `RollbackFailure`,
    `RollbackOperation`): encodes arbitrary sorted-link objects and opaque
    payloads with injected crypto randomness, validates normative bounds and
    format policy before writing, optionally wraps a keyed root `ObjectRef` in
    a recipient-anonymous `AccessEnvelope` via `AccessGrantBuilder`, serializes
    write/flush transactions against concurrent publishes and read cache
    writes/flushes, pins roots when configured, calls `LocalStore::flush()`
    before returning, and preserves pre-existing pins while reporting any
    incomplete rollback explicitly via `PublishError::IncompleteRollback`.
  - Generic local-first verified object fetch & decode API
    (`fetch_object_bytes`, `fetch_object_bytes_with_cancel`, `read_object`,
    `read_object_with_cancel`, `resolve_access_envelope`,
    `resolve_access_envelope_with_cancel`, `read_object_via_envelope`,
    `read_object_via_envelope_with_cancel`, `FetchedObjectBytes`,
    `ObjectReadOutcome`, `ResolvedAccessEnvelope`, `ReadTelemetry`,
    `ReadError`): checks `LocalStore` first (`0` peer bytes offline), awaits
    caller cancellation and host shutdown across all asynchronous network,
    timer, and `LocalStore` operations (`get_object`, cache `put_object`,
    durable `flush`), returns `ReadError::UnavailableLocally` when unretained
    and no peers are configured or reachable, falls back across known peers
    using deterministic/seeded peer ordering, bounded backoff retries on
    `TimedOut`/`Overloaded`, immediate failover on
    `NotFound`/`Unreachable`/`MalformedResponse`/`IntegrityMismatch`, per-read
    quarantine of corrupt peers, full ADR 0009/0010 decoding and
    `ObjectRef`/codec cross-checks, and budget-safe opportunistic caching
    (ignoring `CapacityExceeded` without evicting pinned data).
  - Generic Merkle DAG path & subtree resolution API (`resolve_dag_path`,
    `resolve_dag_path_with_cancel`, `resolve_dag_path_via_envelope`,
    `resolve_dag_path_via_envelope_with_cancel`, `traverse_dag_subtree`,
    `traverse_dag_subtree_with_cancel`, `traverse_dag_subtree_via_envelope`,
    `traverse_dag_subtree_via_envelope_with_cancel`, `fetch_dag_subtree_bytes`,
    `fetch_dag_subtree_bytes_with_cancel`, `DagPathStep`, `StepError`,
    `DagPathOutcome`, `DagSubtreeOutcome`, `DagSubtreeBytesOutcome`,
    `DagTraversalError`): traverses arbitrary hop sequences or subtrees over
    verified DAG objects using caller-supplied opaque-payload decoding and
    child-selection callbacks (or bare-`Cid` visible links for blind host
    subtree fetches), keeping per-read peer quarantine, telemetry, cycle/key
    consistency checks, pre-cache Step 6 writer-fault rejection, and single
    durable cache flushes intact across the entire traversal.
  - Internal module layout (`src/host/`):
    - `mod.rs`: `Host` construction, capability accessors, task lifecycle, and
      re-exports for `collective_host::host` and the crate root.
    - `types.rs`: configuration, injected capabilities, options, outcomes, and
      errors shared by the host APIs.
    - `access.rs`: grant builders and resolvers, access envelope encoding,
      publication, and unwrapping.
    - `publish.rs`: object encoding and validation, DAG publication, and
      transactional object, pin, and metadata writes with rollback.
    - `read.rs`: verified reads, cancellation, peer failover, and read caching.
    - `traversal.rs`: verified link index, DAG path and subtree traversal, and
      blind subtree fetches.
    - `control.rs`: root tracking, volunteering, retirement queries,
      announcements, reconciliation, completeness, and diagnostics.
- **Canonical draft `DagNode` codec (`dag`):**
  - `DagNode` (`Leaf` opaque bytes + `Branch` canonical `BTreeMap<Vec<u8>,
    ObjectRef>`) in the unstable draft namespace (`0x80..=0xFE`, explicit
    canonical binary wire codec without derived serialization traits, and
    redacted `Debug` for opaque leaf bytes). Both encoder and decoder reject
    unencrypted branches carrying `ObjectRef::Keyed` capabilities per ADR 0010.
- **Generic Merkle DAG path-rewrite edits (`edit`):**
  - `Host::edit_dag`, `Host::edit_dag_with_cancel`, `Host::edition_members`,
    `DagEditCodec`, `DagPathEdit`, `DagMutation`, `EncodedNodeSpec` (with
    redacted `Debug`), `EditOptions`, `EditDiff`, `DagEditOutcome`,
    `EditError`: rewrites only affected ancestor paths up to a new root `R2` in
    a single merged bottom-up pass while copying all unchanged sibling
    `ObjectRef`s verbatim without reading, re-fetching, or re-encoding
    untouched sibling subtrees, rejects no-op edits (`R2.cid() == R1.cid()`)
    before mutating `LocalStore` (staging remote cache candidates until the
    final transaction), retains validated `ReplaceRef` supporting objects in
    mixed batches, mints fresh random keys for newly written objects in `Keyed`
    mode while preserving unchanged sibling capabilities (ADR 0010 lazy
    revocation) and optionally writing an updated `AccessEnvelope` `E2`,
    verifies every newly introduced subtree before writing or pinning, flushes
    atomically with rollback, keeps edits strictly local (never reserving
    tracked-root slots or advertising in `OP_LIST_ROOTS` until explicit
    publication per ADR 0013), and returns typed `EditDiff::Exact` (`new_cids`,
    `new_bytes`) via maintained or supplied reachability membership or
    `EditDiff::Uncertain` (failing closed under `require_exact_diff`).
  - Built-in `DagNode` helpers (`Host::encode_dag_node`, `Host::read_dag_node`,
    `Host::resolve_dag_node_path`, `Host::edit_dag_node`,
    `Host::edit_dag_nodes`, `DagNodeCodec`, `DagNodeEdit`, `DagNodeEditOp`,
    `DagNodeNavError`, `DagNodeReadOutcome`).
  - Internal module layout (`src/edit/`):
    - `mod.rs`: module root, `Host::edit_dag` / `Host::edit_dag_with_cancel`
      entry points, and public re-exports.
    - `types.rs`: generic edit specifications (`EncodedNodeSpec`,
      `DagEditCodec`, `DagTransformFn`, `DagMutation`, `DagPathEdit`),
      `EditOptions`, `EditDiff`, `DagEditOutcome`, and `EditError`.
    - `dag_node.rs`: built-in canonical draft `DagNode` codec (`DagNodeCodec`),
      edit/read types (`DagNodeEdit`, `DagNodeEditOp`, `DagNodeNavError`,
      `DagNodeReadOutcome`, `LeafTransformFn`), and `Host` `DagNode` encode,
      read, path-resolution, and edit helpers.
    - `engine.rs`: bottom-up merged path-rewrite trie, ancestor decode/re-encode
      loop, target mutation application, and transaction-scoped remote-fetch
      staging.
    - `diff.rs`: exact and uncertain `Objects(R2) \ Objects(R1)` reachability
      diff accounting and newly-introduced subtree verification.
- **ADR 0013 immutable commit history, history walking, `HistoryIndex`, and
  enrollment guard (`commit`):**
  - Offline commit write/read orchestration (`Host::encode_commit`,
    `Host::write_commit`, `Host::commit_edition`,
    `Host::commit_eager_revocation`, `Host::read_commit`,
    `Host::read_commit_with_cancel`, `Host::read_commit_via_envelope`,
    `Host::read_commit_via_envelope_with_cancel`, `Host::pending_local_commit`,
    `Host::pending_local_commits`, `Host::clear_pending_local_commit`,
    `CommitOptions`, `PublishedCommit`, `CommitReadOutcome`,
    `PendingLocalCommitTip`, `LOCAL_COMMITS_NAMESPACE`, re-exporting
    `collective-object`'s `Commit`, `CommitParentRef`, `CommitAuthor`,
    `CommitBounds`, `AuthorVerificationStatus`, and `HistoryIndex`): writes
    schema-agnostic ADR 0013 commits whose visible `links` equal strictly
    `[data_root.cid()]` (keeping `parents` in opaque payloads), composes
    private and capability-encrypted editions as `E_i -> C_i -> R_i` with fresh
    random per-commit keys and default `compression = none`, rejects keys in
    plaintext (`KeyInPlaintext`) and keyed-to-plaintext downgrades
    (`ReferenceCodecMismatch`) on `data_root` and `CommitParentRef::Keyed`
    parents, enforces `Bare`-only parents on eager revocation, persists
    bare-CID pending local tips in `collection.local_commits`, pins and flushes
    atomically with rollback, and issues zero peer traffic, zero wall-clock
    reads, and zero automatic `OP_LIST_ROOTS` advertisement.
  - Deterministic, bounded, cycle-safe (`BTreeSet<Cid>`) history traversal
    (`Host::walk_commit_history`, `Host::walk_commit_history_with_cancel`,
    `Host::walk_commit_history_via_envelope`,
    `Host::walk_commit_history_via_envelope_with_cancel`,
    `walk_commit_history_with_loader`, `CommitLoader`, `FnCommitLoader`,
    `LoadedCommit`, `HistoryWalkOptions`, `CommitHistoryEntry`,
    `HistoryParentStopReason`, `StoppedParentCommit`, `CommitHistoryWalk`):
    traverses payload-only `parents` across genesis, linear chains,
    multi-parent merges, and synthetic cycles, cleanly reporting retired or
    unretained parents as `UnavailableLocally` (and bare-linked encrypted
    parents without keys as `MissingPermission`) without marking the current
    commit incomplete or corrupt.
  - Opt-in blind archival `HistoryIndex` helpers (`Host::encode_history_index`,
    `Host::write_history_index`, `Host::write_rolling_history_index`,
    `Host::write_paged_history_index_chain`, `Host::read_history_index`,
    `Host::read_history_index_with_cancel`, `Host::walk_history_index`,
    `Host::walk_history_index_with_cancel`, `HistoryIndexOptions`,
    `PublishedHistoryIndex`, `PublishedHistoryIndexChain`,
    `HistoryIndexReadOutcome`, `HistoryIndexWalkOptions`,
    `HistoryIndexPageEntry`, `HistoryIndexWalk`): supports flat rolling
    `N`-edition windows (`prev_index = None`) and bounded paged chains
    (`prev_index = Some(H_prev)`), kept strictly outside `R_k`/`C_k`/`E_k`
    visible `links`.
  - Transitive ADR 0013 history-withholding reader enrollment guard
    (`Host::enroll_commit_readers`, `Host::enroll_commit_readers_via_envelope`,
    `EnrollmentHistoryPolicy`, `UnauthorizedHistoryAction`,
    `EnrollmentOptions`, `EnrollmentOutcome`, `EnrollmentError`): permits
    membership-only rewrapping (`E_k -> E_k'`) only when every transitively
    reachable `CommitParentRef::Keyed` ancestor of `C_k` is authorized (failing
    closed on unretained or uninspected ancestors), otherwise either authoring
    a fresh encrypted commit `C_{k+1}` over unchanged `R_k` with
    `parents = [Bare(C_k)]` and fresh `K_{C_{k+1}}` or rejecting enrollment.
- **Edition retirement & deterministic blind mark-and-sweep GC (`retire`):**
  - `Host::unpin_root`, `Host::retire_root`, `Host::retire_roots`,
    `Host::collect_garbage`, `Host::pin_history_root`,
    `Host::unpin_history_root`, `Host::history_pin`, `Host::history_pins`,
    `Host::reserve_cache_cids` (async, serialized through `storage_write_gate`
    against GC deletion and `LocalStore::flush` so returned guards and durable
    object state always agree), `Host::reserved_cache_cids`,
    `HISTORY_PINS_NAMESPACE` (`collection.history_pins`), `CacheReservation`,
    `SweepScope` (`FullStore`, `RetiredSubgraph`), `GcRetention`,
    `RetireMode` (`UnpinOnly`, `CollectUnreferenced`), `RetireOptions`
    (including `retentions`, `sweep_scope`, and `untrack_roots`, default `true`
    for deliberate retirement and `false` for mere unpinning via
    `Host::unpin_root` or explicit keep-tracking requests), `RetiredEdition`
    (including `untracked_roots`), `RetireError`, `RetireRollbackOperation`
    (`Pin`, `RestoreObject`, `RestoreMetadata`),
    `RetireRollbackFailure`: unpins obsolete root(s) and runs the unified
    `collective-storage` `GcSweepPlanner` strictly over bare `Cid` visible
    links (zero decryption keys, zero payload-only commit parent walks, zero
    peer I/O), enumerating stored objects via `LocalStore::list_object_cids`
    under `SweepScope::FullStore` (default for `CollectUnreferenced` and
    `Host::collect_garbage`) to reclaim orphans even outside a single
    retired-root walk while protecting every surviving pin, pending local
    commit tip (`collection.local_commits`), opt-in history pin
    (`collection.history_pins`), durably retained shard, active shard
    admission, active `CacheReservation` / `CacheReservationGuard` (including
    in-flight read caches), surviving in-flight replication write, surviving
    tracked root (including durably persisted partial-replica ownership across
    host reconstruction), policy chain, retained subtree, per-retention bounded
    partial replica, and exact verified retained CID set. Fails closed under
    `CollectUnreferenced` whenever retained reachability is incomplete
    (unavailable object, unverifiable CID, or unfamiliar envelope version per
    ADR 0003/0009), reports uncertain objects separately from definitive
    orphans under `UnpinOnly` for ADR 0008 Stage 2 Hosting Cost, rolls back
    atomically on storage/flush failure while preserving prior tracking,
    volunteering, suppression, and publication state, and on successful
    deliberate retirement clears tracking/volunteering, releases tracked-root
    slots, aborts stale in-flight reconciliation work, and records bounded
    local re-admission suppression against peer `OP_LIST_ROOTS` and inbound
    `OP_ANNOUNCE_ROOT` until explicit local opt-in.
- **Local deduplicating shard admission, repair, quarantine & release (`shard`):**
  - `Host::admit_shard`, `Host::admit_shard_with_cancel`, `Host::repair_shard`,
    `Host::peer_object_fetch_source`, `Host::is_shard_quarantined`,
    `Host::shard_quarantine_record`, `Host::quarantined_shards`,
    `Host::flush_pending_quarantines`,
    `Host::retained_shards`, `Host::is_shard_durably_retained`,
    `Host::verify_retained_shard`, `Host::release_shard`,
    `Host::release_shard_with_options`, `Host::release_shards`,
    `Host::reserve_cached_object`, `Host::reserve_cached_objects`,
    `Host::active_shard_reserved_bytes`, `ShardFetchSource`,
    `PeerObjectShardFetchSource`, `ShardFetchRequest`, `FetchedShardRecord`,
    `FetchedShardObject`, `FetchedShardObjectBatch`, `ShardAdmissionOptions`,
    `ShardAcceptanceCaps`, `ShardAcceptanceCapKind`, `ShardIntakeCaps`,
    `ShardAdmissionTelemetry`, `ShardAdmissionOutcome`, `ShardRetentionStatus`,
    `ShardReleaseOptions`, `ShardReleaseOutcome`, `CacheReservationGuard`,
    `RetainedShardRecord`, `RetainedShardKind`, `ShardQuarantineRecord`,
    `ShardQuarantineReason`, `ShardAdmissionError`, `ShardFetchError`,
    `ShardReleaseError`, `ShardRollbackOperation`, `ShardRollbackFailure`, and
    namespaced `LocalStore` metadata constants (`SHARD_DESCRIPTORS_NAMESPACE`,
    `SHARD_MANIFEST_PAGES_NAMESPACE`, `SHARD_RETENTION_NAMESPACE`,
    `SHARD_QUARANTINE_NAMESPACE`): implements ADR 0014's five-stage blind local
    admission and in-place repair pipeline strictly over bare `ShardId`s, bare
    `Cid`s, and visible `ObjectEnvelope::links` (zero keys, zero application
    schemas, zero signed-head requirement). Verifies `ShardId` raw bytes,
    normative `ShardBounds`, and host-local `ShardAcceptanceCaps`; verifies
    canonical paged Merkle manifests under bounded traversal; CID-verifies
    local entries via `LocalStore::get_object` (never trusting unverified
    `contains_object`/`object_size`), excluding intact length-matching entries
    (`0` delta), quarantining intact length contradictions as publisher faults,
    and queueing `CorruptLocalData` for in-place repair at net additional cost
    `raw_byte_length.saturating_sub(corrupt_local_bytes)` (allowing zero-growth
    same-length repair even at 100% capacity); atomically reserves exact
    incremental `delta_bytes` (missing + net repair + exact net
    `LocalStore::put_metadata` growth) against concurrent shard admissions and
    opportunistic read caching; enforces normative `max_raw_object_bytes` wire
    intake caps (never narrowed to untrusted manifest lengths or `delta_bytes`)
    and separate cumulative wire/retry caps while rejecting unsolicited and
    duplicate CIDs as peer `MalformedResponse`, discarding CID-valid length
    lies pre-storage without penalizing honest serving peers, running
    `collective-storage` structural link verification before writing
    `SHARD_RETENTION_NAMESPACE` and calling `LocalStore::flush()`
    (`UnknownChildren` is never quarantined and never claimed structurally
    complete), auditing both `LocalStore::is_metadata_durable` and
    `LocalStore::is_object_durable` under `storage_write_gate` before claiming
    durable retention, persisting permanent publisher-fault quarantine under
    `SHARD_QUARANTINE_NAMESPACE` while respecting active shard reservations
    (with deferred persistence via `Host::flush_pending_quarantines`),
    coordinating `CacheReservationGuard` acquisition (`Option<CacheReservationGuard>`)
    with active release/retirement/rollback deletion sets, and releasing shards
    safely by reclaiming metadata and owned objects only when unreferenced by
    any surviving retained shard, independent pin, pending local commit tip,
    opt-in history pin, `retained_roots`, active admission, or
    `CacheReservation` / `CacheReservationGuard` while strictly respecting
    `stop_boundaries`.

- **Peer wire codec (`wire`):** Canonical Stage 1 data-plane and Stage 2
  control-plane peer `OperationId` constants (`OP_GET_OBJECT` for raw
  unverified object-payload retrieval with zero outer framing; distinct
  control-plane operations `OP_HAS_OBJECT`, `OP_LIST_ROOTS`, and
  `OP_ANNOUNCE_ROOT`), unified control-vs-payload classifiers
  (`is_control_operation`, `is_payload_operation`) covering both whole-DAG and
  shard wire operations for ADR 0008 `control_traffic_fraction` accounting,
  draft wire version (`PEER_WIRE_VERSION_DRAFT_V1`), explicit request/response
  types (`GetObjectRequest`, `HasObjectRequest`, `HasObjectResponse`,
  `ListRootsRequest`, `ListRootsResponse`, `AnnounceRootRequest`,
  `AnnounceRootResponse`), explicit canonical encoders/decoders, and
  `PeerWireError`.
- **Bare-`ShardId` peer wire operations (`shard_wire`):**
  - Canonical draft (`0x81`, `0x80..=0xFE` namespace, rejected under
    `FormatPolicy::DurableOnly`) bare-`ShardId` `OperationId`s split cleanly
    between control-plane discovery/inventory (`is_shard_control_operation`:
    `OP_HAS_SHARD`, `OP_LIST_SHARDS`, `OP_ANNOUNCE_SHARD`,
    `OP_GET_SHARD_DESCRIPTOR`, `OP_GET_MANIFEST_PAGE`) and data-plane bulk
    missing-object shard transfer (`is_shard_payload_operation`:
    `OP_GET_SHARD_OBJECTS` over pull-based chunked `BoxChunkStream`), with
    bounded canonical codecs (`GetShardDescriptorRequest`,
    `GetManifestPageRequest`, `HasShardRequest`, `HasShardResponse`,
    `ListShardsRequest`, `ListShardsResponse`, `AnnounceShardRequest`,
    `AnnounceShardResponse`, `GetShardObjectsRequest`,
    `ShardObjectStreamFrame`).
  - Typed `PeerClient` shard methods (`has_shard`, `list_shards`,
    `announce_shard`, `get_shard_descriptor`, `get_manifest_page`,
    `stream_shard_objects`, and `_with_options` variants), `ShardObjectStream`,
    `VerifiedShardDescriptor`, `ShardPeerClientError`, and pull-based streaming
    `PeerShardFetchSource`: enforce normative record/chunk caps before dialing
    (`IncompatibleResponseCap`), verify raw `ShardId`/page/object CID hashes
    first (`IntegrityMismatch`), reject unsolicited out-of-manifest CIDs and
    duplicate CIDs as serving-peer `MalformedResponse`, and keep post-CID
    publisher faults distinct so honest serving peers are never penalized.
  - Read-only `HostPeerHandler` shard dispatch (`shard_wire::handler`): never
    mutates `LocalStore`, advertises a `ShardId` on `OP_HAS_SHARD` and
    `OP_LIST_SHARDS` **only** after verifying all four ADR 0014 claims
    (not quarantined, not unflushed, durable metadata, structurally complete
    with zero `UnknownChildren`/bit-rot, and every owned object durably
    flushed), rejects `OP_GET_SHARD_OBJECTS` requests naming CIDs outside
    `M(S)` with `TransportError::Rejected`, and serves missing objects lazily
    one durably stored object per pulled stream chunk.
- **Opt-in full-copy shard replication & repair (`shard_replication`):**
  - `ShardReplicationConfig` (opt-in via `HostConfig::with_shard_replication`,
    defaulting to `None` so whole-DAG Stage 2 replication remains untouched),
    `BuiltShardFetchSource`, `ShardProtocolStateDiagnostics`,
    `ShardReplicationStats`, `ShardReconciliationAction`,
    `SingleShardReconciliationReport`, `ShardReconciliationReport`,
    `AnnounceShardOutcome`, `ShardReplicationError`, and `Host` methods
    (`admit_built_shard`, `peer_shard_fetch_source`, `pull_shard_from_peers`,
    `track_shard`, `untrack_shard`, `tracked_shards`, `max_tracked_shards`,
    `released_shards`, `max_released_shards`, `volunteer_shard`,
    `unvolunteer_shard`, `volunteered_shards`, `announce_shard`,
    `announce_shard_with_cancel`, `reconcile_shards_once`,
    `reconcile_shards_once_with_cancel`, `shard_replication_stats`,
    `last_shard_replication_error`, `shard_protocol_state_diagnostics`): runs
    periodic/event-driven full-copy shard discovery, replication to `k_target`,
    in-place `CorruptLocalData` repair, and post-departure repair over
    explicitly supplied bare-`ShardId` cuts using `#87`'s deduplicating
    five-stage admission, permanent publisher-fault quarantine (without framing
    honest serving peers), budget/pin protection, and deliberate release
    suppression (`ShardReleaseOptions::untrack_shards`).
- **Typed peer facade (`peer`):**
  - `PeerClient`: wraps `PeerTransport`, enforces `CallOptions` (`timeout`,
    normative response byte caps, `idempotent = true`, `cancel`), rejects
    unverifiable CIDs and sub-normative response byte caps
    (`PeerClientError::IncompatibleResponseCap`) locally before dialing so
    transport caps never penalize honest peers, performs mandatory raw-byte CID
    verification (`PeerClientError::IntegrityMismatch`) followed by
    host-visible envelope validation (distinguishing
    `PeerClientError::UnknownEnvelopeVersion` from post-CID writer fault
    `PeerClientError::InvalidEnvelope` without penalizing the serving peer,
    while keeping payload codecs opaque), provides `get_object_into_store`
    helpers that never write unverified or invalid-envelope objects to
    `LocalStore`, and exposes typed Stage 2 control-plane methods
    (`has_object`, `list_roots`, `announce_root` and `_with_options` variants).
  - `HostPeerHandler`: implements `PeerHandler` over `LocalStore` without ever
    allowing remote peers to mutate, delete, pin, unpin, or flush local
    storage. Serves `OP_GET_OBJECT` from `LocalStore::get_object`,
    `OP_HAS_OBJECT` from verified crash-durable (flushed) local completeness
    (refusing to claim `complete_copy` on `UnknownEnvelopeVersion` per ADR 0003
    and reporting absent on unflushed or locally corrupted objects),
    `OP_LIST_ROOTS` from the host's canonically sorted tracked roots, and
    advisory `OP_ANNOUNCE_ROOT` into a bounded in-memory tracked-root hint set
    when enabled on a replicating `Host` (rejected on standalone handlers or
    when disabled). Maps `LocalStoreError::UnavailableLocally` and local
    bit-rot (`LocalStoreError::CorruptLocalData`) to `TransportError::NotFound`
    (or `absent` on `OP_HAS_OBJECT`), maps transient local I/O failures to
    `TransportError::Overloaded`, and rejects malformed, oversized, unknown,
    mutating, or streaming peer requests with `TransportError::Rejected`.
- **Stage 2 naive Merkle DAG replication & repair baseline (`replication`):**
  - `ReplicationConfig`, `MAX_TRACKED_ROOTS_LIMIT`,
    `DEFAULT_MAX_RETIRED_ROOTS`, `HostProtocolStateDiagnostics`,
    `ReplicationStats`, `ReconciliationReport`, `RootReconciliationReport`,
    `AnnounceRootOutcome`, `ReplicationError`, and `Host` methods
    (`track_root`, `untrack_root`, `tracked_roots`, `max_tracked_roots`,
    `retired_roots`, `max_retired_roots`, `volunteer_root`, `unvolunteer_root`,
    `volunteered_roots`, `announce_root`, `announce_root_with_cancel`,
    `reconcile_once`, `reconcile_once_with_cancel`, `root_completeness`,
    `protocol_state_diagnostics`, `replication_stats`,
    `last_replication_error`): spawns a periodic
    background reconciliation task inside `Host`'s `TaskGroup` (cancelled
    cleanly on sleep, crash, or shutdown with zero ghost wakeups), enforces
    per-CID durable presence (`LocalStore::is_object_durable`), wire-consistent
    tracked-root limits (`<= MAX_LIST_ROOTS_ENTRIES`, reporting overflow via
    `PublishError::TrackedRootsFull` / `ReplicationError::TrackedRootsFull`),
    bounded local retirement-suppression state (`max_retired_roots`,
    preflighted before storage mutation and returning
    `RetireError::RetiredRootsFull` without evicting existing suppression
    entries, keeping deliberately retired roots out of `OP_LIST_ROOTS`
    discovery, stale reconciliation/broadcast work, and inbound
    `OP_ANNOUNCE_ROOT` until explicit local opt-in),
    walks visible `links` of tracked bare root `Cid`s blindly without
    decryption keys or entity schemas (handling `UnknownEnvelopeVersion` per
    ADR 0003 by refusing to claim a complete copy), maintains `k_target`
    (default `3`) durable flushed copies via single-object
    `PeerClient::get_object` pulls with mandatory raw-byte CID verification and
    per-pass corrupt-peer quarantine, discovers and propagates new roots (`R2`)
    pulling only missing delta objects (`|Objects(R2) \ Objects(R1)|`), stops
    gracefully on `LocalStoreError::CapacityExceeded` without evicting pinned
    data while propagating and recording non-capacity `LocalStoreError`s, calls
    `LocalStore::flush()` for crash-durable replicas, and reports exact
    canonical per-host protocol state diagnostics (`state_bytes`,
    `index_entries`, including `retired_roots_count`) for ADR 0008 Hosting Cost
    reporting.
