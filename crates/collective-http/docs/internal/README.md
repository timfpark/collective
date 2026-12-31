# `collective-http` internals

- [`wire`](../../src/wire.rs) owns the shared header bounds, route-specific
  allowlists and status mapping. The [bulk codec](../../src/wire/bulk.rs)
  charges each record before allocation or transmission. Keep payloads opaque.
- [`client`](../../src/client.rs) races one timer and cancellation against
  the whole ordinary exchange or stream open. Check each buffer before
  appending, including for replies delimited by connection close.
- The [pool](../../src/client/pool.rs) counts dials, busy and idle slots
  together. Only address-only slots match by peer and endpoint. Match a
  verified slot by its original reservation, never by a lookup key. Check
  both leases under the pool lock on checkout and return. Never hold that
  lock during I/O, stream teardown or task cancellation.
- The [scoped adapter](../../src/client/scoped.rs) holds the pending stream
  until router verification. A watch on the connection lease removes the
  reservation even when idle. An exchange borrows the stream one poll at
  a time and checks its own `SessionCall`. Only a clean, complete reply
  with a known length and no close signal can make the slot idle again.
- The [bulk reader](../../src/client/stream.rs) owns the buffered input
  and busy slot through the last pull. A pending pull retains its partial
  frame and timer. No background reader or reuse after a stream open.
- [`server`](../../src/server.rs) admits a connection before reading, limits
  input before dispatch and holds the permit through response writes. Tie
  the handler's cancellation token to the exchange, not to peer headers.
  Derive a child context per request. Guard the connection while waiting
  for input, then refresh admission before dispatch and keep both that
  session lease and any narrower `RequestReply` grant and resource permit
  through response writes.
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
  duplex streams. [Scoped tests](../../tests/client/scoped.rs) invalidate
  admission during checkout and the final read.
  [Bulk tests](../../tests/client/streams.rs) exercise the two opt-ins,
  backpressure, framing failures and permit release with a contract handler.
  [Loopback tests](../../tests/loopback.rs) exercise socket admission and
  cancellation. Only the caller checks content identifiers.
