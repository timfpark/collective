# collective-host

- **Kind:** `implementation`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`,
  `collective-storage`, `collective-transport`

## Responsibility

`collective-host` owns Collective's core runtime-neutral host protocol
orchestration: canonical peer wire codecs, typed outbound peer clients with
mandatory raw-byte content identifier (CID) verification (`IntegrityMismatch`),
read-only inbound `PeerHandler` dispatch over `LocalStore`, and Stage 1 library
application entities (`Collection`, `Book`, `Page`) carrying tagged `ObjectRef`
capabilities, as specified in
[ADR 0002](../../docs/adrs/0002-immutable-content-addressed-merkle-dags.md),
[ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md),
[ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
and
[ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md).

Under ADR 0007's zero-sibling-`implementation` rule, `collective-host` depends
strictly on `contract` and `kit` crates — never on `collective-sim`, Tokio,
Hyper, HTTP, or Tor — so host protocol logic runs identically inside the
deterministic simulator and production binaries.

## Public boundary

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
