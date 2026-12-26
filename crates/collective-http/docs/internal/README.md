# `collective-http` internals

- [`wire`](../../src/wire.rs) owns HTTP framing and the bounded operation
  allowlist. Keep payloads opaque and stream operations off this route.
- [`server`](../../src/server.rs) admits a connection before reading, limits
  input before dispatch and holds the permit through response writes. Tie
  the handler's cancellation token to the exchange, not to peer headers.
- [Duplex tests](../../tests/server.rs) drive the server with an in-memory
  byte stream and a manual clock, without sockets or a host implementation.
