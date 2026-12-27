# `collective-http` internals

- [`wire`](../../src/wire.rs) owns the shared header bounds, route-specific
  allowlists and status mapping. The [bulk codec](../../src/wire/bulk.rs)
  charges each record before allocation or transmission. Keep payloads opaque.
- [`client`](../../src/client.rs) races one timer and cancellation against
  the whole ordinary exchange or stream open. Check each buffer before
  appending, including for replies delimited by connection close.
- The [pool](../../src/client/pool.rs) reserves capacity before dialing.
  Never hold its lock during I/O. Only return a stream to the slot after
  a complete, successful reply with a known length and no close signal.
- The [bulk reader](../../src/client/stream.rs) owns the buffered input
  and busy slot through the last pull. A pending pull retains its partial
  frame and timer. No background reader or reuse after a stream open.
- [`server`](../../src/server.rs) admits a connection before reading, limits
  input before dispatch and holds the permit through response writes. Tie
  the handler's cancellation token to the exchange, not to peer headers.
  Derive a child context per request and guard the entire connection,
  including response writes, with any supplied session lifetime.
- The [bulk writer](../../src/server/stream.rs) watches the request half
  for disconnect while waiting for the producer or flushing a record.
  Report a producer timeout only at a record boundary if the status can
  be sent immediately. Never extend the absolute deadline.
- [`loopback`](../../src/loopback.rs) checks numeric destinations before
  opening sockets and adapts Tokio TCP streams to the transport traits.
  Keep address parsing out of the router and HTTP framing. Never infer a
  peer identity from a socket address.
- [Client](../../tests/client.rs) and [server](../../tests/server.rs) tests
  share a [handler](../../tests/support/mod.rs), manual clocks and in-memory
  duplex streams. [Bulk tests](../../tests/client/streams.rs) exercise the
  two opt-ins, backpressure, framing failures and permit release with a
  contract handler. [Loopback tests](../../tests/loopback.rs) exercise socket
  admission and cancellation. Only the caller checks content identifiers.
