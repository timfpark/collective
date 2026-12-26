# Using `collective-transport`

The [crate root](../../src/lib.rs) re-exports the public API. Follow the
module links to Rust `//!` and `///` comments for exact contracts and defaults.

## Exchange bytes with peers

- [`address`](../../src/address.rs): Name the peer with a logical `PeerId`
  and the operation with an `OperationId`. Only the transport adapter
  interprets the address bytes in an `EndpointDescriptor`.
- [`contract`](../../src/contract.rs): Use `PeerTransport::request` for a
  bounded response or `open_stream` for chunks. Implement `PeerHandler` to
  serve both with the caller information in `PeerContext`.
- [`options`](../../src/options.rs): Set timeouts, byte caps, and cancellation
  with `CallOptions` or `StreamOptions`. Mark a request `idempotent` only if
  it is safe to repeat.
- [`stream`](../../src/stream.rs): Implement `ChunkStream` to produce chunks.
  Pull them with `BoxChunkStream::next_chunk` or drop the stream early to
  cancel the transfer.
- [`error`](../../src/error.rs): Use `TransportError` predicates to decide
  whether to retry, switch peers, or penalize a peer. A dropped connection
  is `Unreachable`, not `MalformedResponse`.

The transport returns unverified bytes. The host must verify raw object bytes
against their content identifier (CID) before parsing or storing them.

## Connect backends or test in memory

- [`router`](../../src/router.rs): Configure `TransportRouter` with a
  `RoutingPolicy`, `ReachabilityMode`, and monotonic `Clock`. Register
  `EndpointTransport` backends and supply the endpoints for each peer.
- [`dialer`](../../src/dialer.rs): Below the peer protocol, `StreamDialer`
  opens a bidirectional `BoxAsyncStream`. `StreamListener` accepts one with
  caller metadata in `AcceptedStream`.
- [`loopback`](../../src/loopback.rs): Give `LoopbackPeerTransport` a `Clock`
  and register a handler per peer. Use `FaultAction` to inject errors, bytes,
  or chunks and `recorded_calls` to inspect outbound calls.
