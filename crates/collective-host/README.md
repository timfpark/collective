# collective-host

- **Kind:** `implementation`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`,
  `collective-storage`, `collective-transport`

## Responsibility

`collective-host` owns Collective's core runtime-neutral host protocol
orchestration: the Stage 1 `Host` local control and page-read orchestrator,
canonical peer wire codecs, typed outbound peer clients with mandatory raw-byte
content identifier (CID) verification (`IntegrityMismatch`), read-only inbound
`PeerHandler` dispatch over `LocalStore`, and Stage 1 library application
entities (`Collection`, `Book`, `Page`) carrying tagged `ObjectRef`
capabilities, as specified in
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

Under ADR 0007's zero-sibling-`implementation` rule, `collective-host` depends
strictly on `contract` and `kit` crates — never on `collective-sim`, Tokio,
Hyper, HTTP, or Tor — so host protocol logic runs identically inside the
deterministic simulator and production binaries.

## Public boundary

- **Stage 1 host orchestration (`host`):**
  - `Host`, `HostConfig`, `HostCapabilities`, `CachePolicy`, and `PeerOrder`:
    constructs a host strictly from injected configuration and the five
    runtime-neutral capabilities (`Clock`, `RngSource`, `TaskGroup`,
    `PeerTransport`, `LocalStore`) without simulator checks, exposes
    `peer_handler() -> Arc<dyn PeerHandler>` for transport-agnostic wiring, and
    manages structured startup, background tasks, and synchronous shutdown via
    `TaskGroup`.
  - Local-first publish API (`publish_collection`, `publish_public_collection`,
    `publish_keyed_collection`, `publish_access_envelope`, `CollectionDraft`,
    `BookDraft`, `PublishOptions`, `PublishMode`, `PublishAccessEnvelope`,
    `AccessGrantBuilder`, `AccessGrantResolver`, `DraftAccessGrantBuilder`,
    `DraftAccessGrantResolver`, `PublishedCollection`, `PublishError`,
    `RollbackFailure`, `RollbackOperation`): encodes pages, books, collection
    root, and optional recipient-anonymous `AccessEnvelope` (constructing
    wrapped slots after generating `root_ref` via `AccessGrantBuilder`),
    serializes write/flush transactions against concurrent publishes and read
    cache writes/flushes, pins published roots when configured, calls
    `LocalStore::flush()` before returning the trusted root `ObjectRef`, and
    preserves pre-existing pins while reporting any incomplete rollback
    explicitly via `PublishError::IncompleteRollback`.
  - Local-first verified page-read API (`read_page`, `read_page_with_cancel`,
    `read_public_page`, `read_public_page_with_cancel`,
    `resolve_access_envelope`, `resolve_access_envelope_with_cancel`,
    `read_page_via_envelope`, `read_page_via_envelope_with_cancel`,
    `PageReadOutcome`, `ReadTelemetry`, `ReadPageError`, `ReadStage`): resolves
    `E1 -> R1 -> B1 -> P1` from `LocalStore` first (`0` peer bytes offline),
    awaits caller cancellation and host shutdown across all asynchronous
    network, timer, and `LocalStore` operations (`get_object`, cache
    `put_object`, durable `flush`), returns `ReadPageError::UnavailableLocally`
    when unretained and no peers are configured or reachable, falls back one
    object at a time across known peers using deterministic/seeded peer
    ordering, bounded backoff retries on `TimedOut`/`Overloaded`, immediate
    failover on
    `NotFound`/`Unreachable`/`MalformedResponse`/`IntegrityMismatch`, per-read
    quarantine of corrupt peers, full ADR 0009/0010 six-step verification,
    budget-safe opportunistic caching (ignoring `CapacityExceeded` without
    evicting pinned data), and strict failure on partial-path reads.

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
- **Stage 1 library entities (`entity`):** Explicit canonical wire encoders,
  decoders, and complete `collective-object` object builders/verifiers for
  `Page`, `Book` (with ordered page numbers and optional non-required bare-`Cid`
  mentions excluded from visible links), `Collection` (ordered catalog of title
  to `ObjectRef`), and `LibraryEntity`. Object writers preserve ADR 0010's
  blind-host boundary by rejecting `WriteEncryption::None` on `Book` and
  `Collection` (including via `LibraryEntity` dispatch) whenever any required
  child reference is `ObjectRef::Keyed`. Every entity object enforces ADR 0003
  required-link vs. visible-link cross-checks and ADR 0009/0010 six-step
  decoding and `ObjectRef` vs. `payload_codec.encryption` agreement.
