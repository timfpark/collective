# Wiring and cleanup

## Isolated TLS binding

- [TLS edge](../../tests/scoped_tls/tls.rs): The isolated target supplies
  only Tokio duplex streams. Both test targets check the chain, service
  name and time against a fresh test root and injected clock. The R1
  example builds the same configurations separately with system time.
  Match the leaf public key to the selected
  adapter key. Require a full TLS 1.3 handshake and the test protocol.
  No early data, tickets or resumption.
- [Proof exchange](../../tests/scoped_tls/binding.rs): Each end derives
  the [RFC 9266](https://www.rfc-editor.org/rfc/rfc9266.html) binding
  from its own connection. Verify the scoped server signature before
  answering. Check the separate reader signature or the explicitly
  permitted anonymous response through `AcceptedStream::authenticate`
  before confirming. Keep the same authenticated stream for framing.
  A bad signature never becomes an anonymous read.
- [Fixtures](../../tests/scoped_tls/fixture.rs): Both targets pin complete
  contact bodies locally and generate independent signing keys. These are
  test mappings, not contact distribution or a wire format.
- [Harness](../../tests/scoped_tls/harness.rs): `TransportRouter::open_session`
  checks the same channel before the one allowed probe. Keep the route,
  credentials and cancellation signals live through the reply. No
  background tasks or reusable pool slots.
- [Checks](../../tests/scoped_tls/main.rs): Exercise substitution and
  replay on fresh handshakes. Count attempted application bytes, check
  closure and permit release, and advance paused time to test expiry
  independently of the setup deadline.

## Scoped TLS and HTTP on loopback

- [Edge](../../tests/scoped_loopback/edge.rs): Bind before selecting an
  endpoint. Only the bound numeric descriptors can reach `LoopbackTcpDialer`.
  Count HTTP writes and reads between TLS and the pool, separately for
  each listener. A move during setup waits for TLS, not a sleep.
- [Harness](../../tests/scoped_loopback/harness.rs): Share one router
  and pool. Keep the disconnect guard alive through `serve_connection`.
  Observe idle socket release while still holding the stale session.
  Join serving tasks and check the pool watches, timers and permits.
- [Cases](../../tests/scoped_loopback/main.rs) and
  [common checks](../../tests/scoped_loopback/conformance.rs): Keep the
  `Case` expectations, fixed operation and `PeerContext` checks independent
  of TLS for [#252](https://github.com/timfpark/collective/issues/252).
  The real timeout bounds the entire case even when the contact clock
  stands still. Follow the [review gate](../external/README.md#scoped-tls-and-http-on-loopback).

## R1 rehearsal

- [Controller](../../tests/r1/main.rs): The [dev-only example](../../examples/r1.rs)
  starts its own `responder` and `reader` commands. Wait for complete offers,
  not a guessed port. Bound both children, reap them and remove the
  temporary directory. No code here enables a LAN route.
- [Preflight](../../tests/r1/preflight.rs): Only public test
  material crosses the private directory. Pin both offers and the local
  executable in a one-use loopback fixture. The responder signs the
  assigned port, root and adapter key with both offers and the exact
  permission window. This local handoff is not a contact wire format.
- [Exchange](../../tests/r1/exchange.rs): Reuse the scoped binding,
  HTTP pool and `PublicRead`. Measure above TLS, outside the confirmation
  byte. Close at the first response flush. The HTTP channel owns outbound
  disconnect notification so retiring the socket cannot cancel a complete
  reply. Keep the accepting guard through the flush.
- [Refusal and cleanup checks](../../tests/r1/exchange/tests.rs):
  Non-loopback addresses are data only. Check zero HTTP writes and bytes
  on rejection, including after TCP connects. Follow the
  [runbook](../external/r1.md#human-merge-gate) on every changed head.

## Filesystem comparison

- [Fixture and comparison](../../tests/filesystem/main.rs): One bounded
  path-and-byte list feeds both publishers. Check the known root and
  derive the expected path by decoding directories and the file, not
  from the observed requests or the order of the snapshot batch.
- [Simulation](../../tests/filesystem/simulated.rs): Run the filesystem
  reader against `Host::fetch_object_bytes`. Check actual `GetObject`
  calls, transport counters and the reader's cache after each operation.
- [Processes](../../tests/filesystem/standalone.rs): Wait for review,
  the public link and the reader prompt, not sleeps. Reuse the joined
  reader across shell commands. Read cache usage from `status --verbose`
  on stderr, not the default report. Close stdin to leave, wait for `unserve`
  and the publisher's exit before offline reads. A deadline, kill-on-drop
  children and scoped temporary directories bound cleanup. For
  [local coverage](../../../../docs/check-timing.md#measure-coverage-separately)
  use `COLLECTIVE_BIN` from the instrumented build and the CLI tests'
  [isolated command builder](../../../collective-cli/tests/support/profile.rs).
  A nested build can't establish that the same counters ran.
- [Relay](../../tests/filesystem/relay.rs): Change only the link's loopback
  port. Forward uncached requests through the real HTTP adapters. Count
  the reader hop once: subtract the host request and raw reply lengths
  from stream bytes to isolate HTTP headers and operation prefixes.
  On upstream loss, close the reader connection instead of inventing
  a peer response. Compare the attempted CID, not failed-dial byte counts.

## Single-object exchange

- [Harness](../../src/main.rs): Give each host its own clock, randomness,
  task group, router and store. Await the loopback bind before mapping the
  publisher's logical peer ID to the listening endpoint. Only the HTTP
  client and server carry the object between hosts.
- [Fault tests](../../src/tests.rs): Intercept the publisher's response
  before HTTP framing. Coordinate interruptions with the active handler,
  not elapsed time. Always release the reader's connection pool, join the
  serving task and stop both hosts.
