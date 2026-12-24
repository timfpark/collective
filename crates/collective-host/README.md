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
and
[ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md).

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
- **Canonical draft `DagNode` and `Commit` codecs (`dag`):**
  - `DagNode` (`Leaf` opaque bytes + `Branch` canonical `BTreeMap<Vec<u8>,
    ObjectRef>`) and minimal immutable `Commit` (`parent: Option<Cid>` +
    `root: ObjectRef`) in the unstable draft namespace (`0x80..=0xFE`, explicit
    canonical binary wire codecs without derived serialization traits, and
    redacted `Debug` for opaque leaf bytes).
  - `Commit` places only `[root.cid()]` in visible object `links`, keeping any
    historical `parent` commit CID strictly inside the payload per ADR 0003 so
    retiring obsolete editions never breaks completeness of the current commit
    or leaks historical keys across revocation boundaries. Both encoders and
    decoders reject unencrypted objects carrying `ObjectRef::Keyed`
    capabilities per ADR 0010.
- **Generic Merkle DAG path-rewrite edits & offline commit chaining (`edit`):**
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
    atomically with rollback, and returns typed `EditDiff::Exact` (`new_cids`,
    `new_bytes`) via maintained or supplied reachability membership or
    `EditDiff::Uncertain` (failing closed under `require_exact_diff`).
  - Built-in `DagNode` helpers (`Host::encode_dag_node`, `Host::read_dag_node`,
    `Host::resolve_dag_node_path`, `Host::edit_dag_node`,
    `Host::edit_dag_nodes`, `DagNodeCodec`, `DagNodeEdit`, `DagNodeEditOp`,
    `DagNodeNavError`, `DagNodeReadOutcome`) and 100% offline immutable commit
    APIs (`Host::encode_commit`, `Host::commit_edition`, `Host::read_commit`,
    `CommitOptions`, `PublishedCommit`, `CommitReadOutcome`).
- **Edition retirement & blind visible-link garbage collection (`retire`):**
  - `Host::unpin_root`, `Host::retire_root`, `Host::retire_roots`,
    `RetireMode` (`UnpinOnly`, `CollectUnreferenced`), `RetireOptions`,
    `RetiredEdition`, `RetireError`, `RetireRollbackOperation`,
    `RetireRollbackFailure`: unpins obsolete root(s) and optionally reclaims
    locally held objects no longer reachable from any remaining pinned CID or
    explicit `retained_roots` (operating strictly on bare `Cid` visible links
    with zero decryption keys, failing closed under `CollectUnreferenced`
    whenever retained reachability is incomplete due to unavailable objects,
    unverifiable CIDs, or unfamiliar envelope versions per ADR 0003/0009,
    reporting uncertain objects separately from definitive orphans under
    `UnpinOnly` for ADR 0008 Stage 2 Hosting Cost, and rolling back atomically
    on storage failure).

- **Peer wire codec (`wire`):** Canonical Stage 1 peer `OperationId` constants
  (`OP_GET_OBJECT`), draft wire version (`PEER_WIRE_VERSION_DRAFT_V1`),
  `GetObjectRequest`, explicit request/response wire encoders and decoders
  (`encode_get_object_request`, `decode_get_object_request`,
  `encode_get_object_response`, `encode_get_object_response_from_arc`), and
  `PeerWireError`. `GetObject` responses carry raw unverified object bytes
  directly with zero redundant outer framing.
- **Typed peer facade (`peer`):**
  - `PeerClient`: wraps `PeerTransport`, enforces `CallOptions` (`timeout`,
    normative `ObjectBounds::max_raw_object_bytes`, `idempotent = true`,
    `cancel`), rejects unverifiable CIDs and sub-normative response byte caps
    (`PeerClientError::IncompatibleResponseCap`) locally before dialing so
    transport caps never penalize honest peers, performs mandatory raw-byte CID
    verification (`PeerClientError::IntegrityMismatch`) followed by
    host-visible envelope validation (distinguishing
    `PeerClientError::UnknownEnvelopeVersion` from post-CID writer fault
    `PeerClientError::InvalidEnvelope` without penalizing the serving peer,
    while keeping payload codecs opaque), and provides `get_object_into_store`
    helpers that never write unverified or invalid-envelope objects to
    `LocalStore`.
  - `HostPeerHandler`: implements `PeerHandler` strictly read-only over
    `LocalStore`, serving `OP_GET_OBJECT` from `LocalStore::get_object`,
    mapping `LocalStoreError::UnavailableLocally` (and corrupt local objects)
    to `TransportError::NotFound`, mapping transient local I/O failures to
    `TransportError::Overloaded`, rejecting malformed, oversized, unknown,
    mutating, or streaming peer requests with `TransportError::Rejected`, and
    never allowing remote peers to mutate or delete local storage.
