# `collective-transport` internals

## Bound requests before dispatch

Keep raw connections behind [`dialer`](../../src/dialer.rs) and protocol
decoding in the host. The receiving transport must check the payload size
for both requests and stream opens against its
[request limit](../../src/options.rs) (`DEFAULT_MAX_REQUEST_BYTES` by default).
Return [`TransportError::Rejected`](../../src/error.rs) for oversized payloads
before calling either [`PeerHandler`](../../src/contract.rs) method.
Oversized responses instead yield `MalformedResponse`.

## Preserve backpressure and cancellation

In [`stream`](../../src/stream.rs), each wrapper has a distinct job:

- `ChannelChunkStream` pulls only when polled. A full bounded channel stalls
  the producer until the consumer makes room.
- `BoundedChunkStream` checks the per-chunk and optional total byte caps
  before delivery. Overflow or a cap violation ends the stream with
  `MalformedResponse`.
- `IdleTimeoutChunkStream` starts a timer on the first pending poll and yields
  `TimedOut` if the read is still pending at expiry. A ready chunk wins a tie
  with the timer and clears it.
- On error or early drop, `BoxChunkStream` cancels any attached token before
  dropping the inner stream. Clean completion disarms the cancellation guard.

## Route within policy and deadline

[`TransportRouter`](../../src/router.rs) checks `RoutingPolicy` when registering
backends. `resolve_candidates` selects registered backends in policy order
under a read lock. Release the lock before awaiting a backend.

- `set_local_endpoints` checks the entire list against policy and
  [`ReachabilityMode`](../../src/address.rs) before replacing it. Tor-only
  routers never dial or advertise direct TCP. `NatRestricted` forbids all
  local advertisements but still permits outbound calls under policy.
- The injected monotonic `Clock` sets one deadline per request or stream open.
  Only `Unreachable` permits fallback to another endpoint, and requests must
  also be idempotent. Each attempt gets only the remaining time.

## Keep signed routes separate

[`contact`](../../src/contact.rs) keys decisions by `(scope, role, PeerId)`.
Check the whole signed body before replacing a route set. Never copy it
into `peer_endpoints` or merge hints. Direct public contacts use direct TCP;
Tor-only public and private contacts use only Tor, even on a dual router.

Keep the revision floor after expiry. A same-revision conflict needs
independent confirmation of a newer body. Cap lifetime from issue. Time
loss or rollback suspends the table; each peer needs fresh evidence after
recovery. Retain the verification key and authenticated body ID independently
of the optional cached body. The [host](../../../collective-host/docs/internal/host.md#contact-history)
owns persistence, retirement and rotation. See the [contact tests](../../tests/contacts.rs)
for restoration without addresses. No statement authenticates a session.

## Inject faults deterministically

[`LoopbackPeerTransport`](../../src/loopback.rs) records the call and selects
a fault or handler under one mutex in `prepare_call`. The first matching
one-shot fault takes precedence over persistent rules. Injected results
bypass the handler but still respect the caller's byte caps.

See the [transport contract tests](../../tests/transport_contracts.rs) for
boundary cases and deterministic clock examples.
