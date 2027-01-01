# Using `collective-transport`

The [crate root](../../src/lib.rs) re-exports the public API. Follow the
module links to Rust `//!` and `///` comments for exact contracts and defaults.

## Exchange bytes with peers

- [`address`](../../src/address.rs): Name the peer with a logical `PeerId`
  and the operation with an `OperationId`. Only the transport adapter
  interprets the address bytes in an `EndpointDescriptor`.
- [`contract`](../../src/contract.rs): Use `PeerTransport::request` for a
  bounded response or `open_stream` for chunks. Implement `PeerHandler` to
  serve both with the caller information in `PeerContext`, returning a
  `RequestReply` from `handle_request_reply` when a narrower validity lease
  or concurrency permit must stay active through reply delivery. Use
  [`SessionValidity::new`](../../src/session/validity.rs) to watch a local
  permission even on an anonymous connection. It proves no identity.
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

## Check a change of address

Keep a [`ContactRoutes`](../../src/contact.rs) table with the local routing
policy, limits and an injected verifier. Select the expected pool, serving
role and `PeerId` locally. Supply the owner's complete statement and signature
to `update`, even when forwarded. Provide trustworthy time on every update
and lookup, not the process clock or display time.

`evict_addresses` drops endpoints without losing the revision floor.
`from_history` accepts the trusted clock state and active key records
from [host recovery](../../../collective-host/docs/external/host.md#remember-a-serving-key).
It installs no routes. Even an identical statement must pass `update`
again and cannot extend its old deadline. `record_conflict` and
`verify_for_conflict` let the host freeze an accepted revision or verify a
retired key's conflicting contact without installing endpoints.

Use `record` for the revision and body identity, not for dialing. Invalidate
work on replacement, conflict, expiry or loss of trusted time. The router's
`resolve_contact` checks for a permitted backend without dispatching a
request. A signed address proves neither a live session nor private admission
or consent to serve. The loopback preview still uses only configured peers.

## Use a scoped connection

For [ADR 0021](../../../../docs/adrs/0021-scoped-peer-identities.md)
experiments, supply a [`SessionVerifier` and `SessionAdmission`](../../src/session/mod.rs).
These are local checks, not a handshake implementation. Membership owns
introductions and private admission. Neither role needs a content key.

1. Take a `session_route` from verified contacts or
   [host history](../../../collective-host/docs/external/host.md#remember-a-serving-key).
   Use the same clock instance for the route, router and
   [`ClientWindows`](../../src/session/client.rs). Use separate random
   streams for independent readers. Switching collection or destination
   ends the old reader. Give each publication its own window.
2. Register a [`SessionDialer`](../../src/router/scoped.rs) and use
   `TransportRouter::open_session`. It tries one signed endpoint, never
   configured alternatives. Only the resulting `RoutedSession` can send
   requests on that connection. Use `PeerTransport::scoped_session` for
   local selection among established channels.
3. On receipt use `SessionAcceptor::target` for the listener's own contact.
   Watch `validity()` during setup and supply an independent channel
   binding. [`AcceptedStream::authenticate`](../../src/dialer.rs)
   consumes a failed stream. Only a proved caller gets `PeerContext::peer_id`.
   A simulator source label confers no authority.

Check `VerifiedSession::for_call` before dispatch. Retain its
[`SessionValidity`](../../src/session/validity.rs) through the response
and stream. Outbound adapters get the connection lease at
`SessionChannel::established` and a fresh [`SessionCall`](../../src/session/mod.rs)
for each operation. Watch the former even while idle. Check the latter
before writing and before returning a connection to a pool. Never transfer
reuse or resumption rights to a new contact or credential.

For [HTTP reuse](../../../collective-http/docs/external/README.md#reuse-a-verified-connection),
`StreamDialer::dial_session` supplies a `SessionStream` with the binding
and proofs from that stream. Only the router can turn this into a verified
channel. The default rejects without calling the address-only dialer.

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
