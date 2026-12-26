# `collective-http` internals

- [`wire`](../../src/wire.rs) owns the shared header bounds, framing rules,
  operation allowlist and status mapping. Keep payloads opaque.
- [`client`](../../src/client.rs) races one timer and cancellation against
  the whole exchange. Check each buffer before appending, including for
  replies delimited by connection close.
- The [pool](../../src/client/pool.rs) reserves capacity before dialing.
  Never hold its lock during I/O. Only return a stream to the slot after
  a complete, successful reply with a known length and no close signal.
- [`server`](../../src/server.rs) admits a connection before reading, limits
  input before dispatch and holds the permit through response writes. Tie
  the handler's cancellation token to the exchange, not to peer headers.
- [Client](../../tests/client.rs) and [server](../../tests/server.rs) tests
  share a [handler](../../tests/support/mod.rs), manual clocks and in-memory
  duplex streams. Only the test caller checks content identifiers.
