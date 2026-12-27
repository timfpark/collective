# Wiring and cleanup

## Isolated TLS binding

- [TLS edge](../../tests/scoped_tls/tls.rs): Use only Tokio duplex
  streams. Check the chain, service name and time against a fresh test
  root and injected clock. Match the leaf public key to the selected
  adapter key. Require a full TLS 1.3 handshake and the test protocol.
  No early data, tickets or resumption.
- [Proof exchange](../../tests/scoped_tls/binding.rs): Each end derives
  the [RFC 9266](https://www.rfc-editor.org/rfc/rfc9266.html) binding
  from its own connection. Verify the scoped server signature before
  answering. Check the separate reader signature or the explicitly
  permitted anonymous response through `AcceptedStream::authenticate`
  before confirming. A bad signature never becomes an anonymous read.
- [Harness](../../tests/scoped_tls/harness.rs): The contact and temporary
  reader key mappings are test doubles. `TransportRouter::open_session`
  checks the same channel before the one allowed probe. Keep the route,
  credentials and cancellation signals live through the reply. No
  background tasks or reusable pool slots.
- [Checks](../../tests/scoped_tls/main.rs): Exercise substitution and
  replay on fresh handshakes. Count attempted application bytes, check
  closure and permit release, and advance paused time to test expiry
  independently of the setup deadline.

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
  reader across shell commands. Close stdin to leave, wait for `unserve`
  and the publisher's exit before offline reads. A deadline, kill-on-drop
  children and scoped temporary directories bound cleanup.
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
