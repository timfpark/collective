# collective-transport

- **Kind:** `contract`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-runtime`

## Responsibility

`collective-transport` owns Collective's runtime-neutral, transport-independent
peer networking contracts, unified error taxonomy, pull-based chunked streams,
policy-gated endpoint router, low-level byte-stream dialer/listener traits, and
in-memory contract test double, as specified in
[ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md)
and
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md).

Core host logic (`collective-host`), the deterministic simulator
(`collective-sim`), shared HTTP/1.1 framing (`collective-http`), and optional
Tor integration (`collective-tor`) all meet at these traits without coupling
to `collective-storage`, Tokio, Hyper, HTTP, or Arti.

## Public boundary

- **Addressing and context (`address`):** Opaque logical `PeerId`, canonical
  `OperationId`, extensible `TransportKind` (`Sim`, `DirectTcp`, `Tor`,
  `Custom`), opaque `EndpointDescriptor`, `ReachabilityMode` (`PublicDirect`,
  `NatRestricted`, `TorEnabled`), and transport-neutral inbound `PeerContext`.
- **Call and stream bounds (`options`):** `CallOptions` (`timeout`,
  `max_response_bytes`, `idempotent`, `cancel`), `StreamOptions`
  (`open_timeout`, `idle_chunk_timeout`, `max_chunk_bytes`, `max_total_bytes`,
  `cancel`), and `DEFAULT_MAX_REQUEST_BYTES` for transport-edge inbound request
  payload limits.
- **Unified error taxonomy (`error`):** Exhaustive seven-variant
  `TransportError` (`NotFound`, `Unreachable`, `TimedOut`, `Cancelled`,
  `Overloaded`, `Rejected`, `MalformedResponse`) with retry, failover, and
  peer-penalty predicates.
- **Chunked streams (`stream`):** `ChunkStream` and `BoxChunkStream`
  (pull-based `Result<Bytes, TransportError>` streams with drop cancellation,
  backpressure, byte-cap guards, and deterministic idle-chunk timeouts).
- **Peer contracts (`contract`):** Object-safe `PeerTransport` (`request`,
  `open_stream`) and `PeerHandler` (`handle_request`, `handle_stream`) traits,
  including the transport-edge requirement to reject oversized inbound request
  payloads with `TransportError::Rejected` before dispatching to `PeerHandler`.
- **Async byte-stream seams (`dialer`):** Runtime-neutral `AsyncByteStream`,
  `BoxAsyncStream`, `StreamDialer`, `StreamListener`, and `AcceptedStream`
  over `futures_io::AsyncRead + AsyncWrite` so `collective-http` and
  `collective-tor` compose inside `collective-cli` with zero sibling
  implementation edges.
- **Routing and testing (`router`, `loopback`):** `TransportRouter` with
  `RoutingPolicy`, `EndpointTransport`, injected monotonic `Clock` end-to-end
  deadline enforcement across fallback attempts, and reachability/policy-gated
  local endpoint advertisement (structurally preventing clearnet dials or
  advertisements in Tor-only or NAT-restricted modes), plus
  `LoopbackPeerTransport` with required clock injection, receiver-side request
  payload caps, and configurable error/byte injection for standalone unit
  testing.
