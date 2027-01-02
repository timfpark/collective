# Wiring and cleanup

## Public collection v1

The [test target](../../tests/public_collection_v1.rs) checks signature
inputs with AWS-LC after point and scalar checks. Only the harness signs
the synthetic long chain. Replay [the traces](../../../../spec/vectors/public-collection-v1/README.md#checking-a-trace)
using the [library verifier](../../../collective-object/src/public_collection/verify.rs),
not a test callback. Compare the signed floor, proven body and retained
votes separately. None establishes a readable directory.

## Loopback binding candidate

The [offline target](../../tests/candidate_loopback_v1/main.rs) pins the
[candidate examples](../../../../spec/vectors/candidate-loopback-v1/README.md).
Check [signed bodies and history](../../tests/candidate_loopback_v1/contact.rs),
[certificate bytes](../../tests/candidate_loopback_v1/certificate.rs) and
[exchange order](../../tests/candidate_loopback_v1/exchange.rs) separately.
Only [strict signature checks](../../tests/support/ed25519.rs) are shared
with the collection test. Injected channel bytes and guard observations
are not TLS, concurrency or HTTP evidence.

## Protected storage

- [Trace](../../tests/storage_parity/trace.rs): Specify expected snapshots
  independently of each adapter. Use only public v1 bytes and bare links.
  The [doubles](../../tests/storage_parity/doubles.rs) model host crashes,
  not process survival.
- [Disk](../../tests/storage_parity/disk.rs): Capture the ordered barriers
  and both pending decisions. Replay each selected interruption in its own
  [private directory](../../tests/storage_parity/account.rs). Check the
  expected revision and full inventory twice, never just the marker.
- [Supervisor](../../tests/storage_parity/process.rs): Verify the directory
  device and inode. Use an unnamed socket pair for the disposable item and
  barrier handshake. Bound waits, reap workers, require empty output and
  let only the parent clean up.
- [Catalog tests](../../tests/storage_parity/process/catalog.rs): Start
  isolated test workers at fixed paths under the verified fixture, with
  the private account outside both trees. Use the real account lock and
  pass each authenticated metadata row to the library's retention classifier.
  Only the harness assembles the sample save batch. No CLI or key service.
- [Save measurements](../../tests/storage_parity/process/catalog/scaling.rs):
  Run one fixed edit in fresh workers. Compare preparation on the reviewing
  owner with a full check on a new owner at the same checkpoint. Report
  only counts and times. The routine regression checks reads, not latency.
- [Scanner](../../tests/storage_parity/scan.rs): Match fingerprints against
  whole files and filenames before cleanup. Keep observations in memory.
  [Access](../../tests/storage_parity/access.rs) and [damage](../../tests/storage_parity/tamper.rs)
  use the [dev-only seam](../../../collective-storage-fs/docs/internal/README.md#parity-instrumentation).
  Never enroll a real provider. See the [runbook](../external/storage-parity.md).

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
  temporary directory. The controller cannot start a LAN role.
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

## R1 supervised LAN roles

**Not authorized.** Use the [private checklist and exact commands](../external/r1.md#private-lan-plan-for-234-blocked)
only after the separate decision in #234. For this change, review the
[local evidence](../external/r1.md#human-merge-gate) on the exact head.

- [Approval](../../tests/r1/exchange/lan/approval.rs): Compare the
  [clean build revision](../../build.rs), local executable digest and
  platform with the plan. Each signature covers the plan; the reader
  also signs the Mac introduction. The private record pins all three
  files. Its digest identifies the approved contact in both live proofs.
- [Foreground roles](../../tests/r1/exchange/lan.rs): Keep keys in memory.
  After offline preflight each terminal must confirm a fresh challenge.
  Only the signed reader release can unlock the Mac bind. Hand back the
  signed Mac release **after** listening, never a guessed readiness delay.
  `stop` is local: tell the other operator to stop independently.
- [TCP edge](../../tests/r1/exchange/lan/network.rs): Recheck and consume
  authority before binding. Require the interface index and exact address,
  no gateway and one port. Close on first accept, even for a wrong source.
  Meter both directions **below** TLS. The default scoped dialer still
  opens only loopback. Both paths use the same proofs, HTTP pool, handler
  and teardown checks.
- [Cases](../../tests/r1/exchange/lan/tests.rs): Use independent private
  directories and a recording double. Only it substitutes numeric loopback
  sockets for the planned route. Check zero opens on late refusal, zero
  HTTP on wrong peers, the TLS cap and release of listeners and permits.
  Neither these cases nor the dry run are two-machine evidence.

## Filesystem comparison

- [Membership trial](../../tests/filesystem/membership.rs): The test-only
  `membership-trial` feature runs one catalog against two clocks and
  `GetObject` routes. Use a fixed simulated peer or only the checked
  loopback socket. Neither adapter may supply its own cache. Keep these
  observations separate from the eight-reader preview below.
- [Fixture and comparison](../../tests/filesystem/main.rs): One bounded
  path-and-byte list feeds both publishers. Check the known root and
  derive the expected path by decoding directories and the file, not
  from the observed requests or the order of the snapshot batch.
- [Simulation](../../tests/filesystem/simulated.rs): Run the filesystem
  reader against `Host::fetch_object_bytes`. Check actual `GetObject`
  calls, transport counters and the reader's cache after each operation.
  After withdrawal the cached directory proves absence without a call.
  Only the listed but uncached sibling needs the departed publisher.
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
