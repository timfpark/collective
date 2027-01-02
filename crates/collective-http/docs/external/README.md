# Calling and serving peers over HTTP/1.1

Register [`HttpPeerTransport`](../../src/client.rs) as a backend on the
[`TransportRouter`](../../../collective-transport/src/router.rs). Supply a
`StreamDialer`, the router's monotonic clock, and total and per-peer
connection limits. The router chooses the endpoint. Address-only calls
reuse connections only for the same peer and endpoint. They cannot borrow
a verified connection. Both paths share the same limits and return
`Overloaded` if all eligible slots are busy.

Set the deadline, response byte cap and cancellation token in
[`CallOptions`](../../../collective-transport/src/options.rs). The deadline
includes dialing and reading the last byte. Cancelling or dropping a pending
request discards its connection. By default, stream opens return `Rejected`
without dialing.

Pass each [`AcceptedStream`](../../../collective-transport/src/dialer.rs)
to [`serve_connection`](../../src/server.rs). Share the handler, monotonic
clock, connection semaphore and shutdown token across calls. Only the
accepting transport can supply [verified caller proof](../../../collective-transport/docs/external/README.md#use-a-scoped-connection).
HTTP headers are never credentials. The host still decides whether to
allow each operation on the requested data.

## Reuse a verified connection

For injected-stream experiments, implement
[`StreamDialer::dial_session`](../../../collective-transport/src/dialer.rs)
to return the stream and evidence from one fresh connection. Plain dialers
reject this call. HTTP supplies neither a handshake nor a verifier.

1. On an `Arc<HttpPeerTransport<_>>`, call
   [`register_session_dialer`](../../src/client/scoped.rs) with the router
   and the host's `TaskGroupHandle`. This is separate from `register_backend`.
2. Use the [scoped router](../../../collective-transport/docs/external/README.md#use-a-scoped-connection)
   to open one `RoutedSession`. Reuse that handle or its clones for
   sequential calls. A reader, another publication or another serving
   role needs its own connection, even at the same address.
3. Keep the window owner alive. A move, reset, expiry, withdrawal or
   revoked admission stops affected work with `Cancelled` and closes
   the connection, including while idle. A failed proof is `Rejected`.
   Neither a lost connection nor an interrupted exchange is retried.

Both ends recheck admission for each call. A clean final reply or stream
end still succeeds, but the retired handle cannot reconnect.

## Loopback TCP

For public tests on one machine, use the address-only backend.
Enable Tokio I/O and timers. Await
[`LoopbackTcpListener::bind`](../../src/loopback.rs) with `127.0.0.1` or
`::1`. The socket is then listening on an OS-assigned port. Pass its
`local_endpoints()` to the reader's router under a logical peer ID.
Use `LoopbackTcpDialer` with the HTTP client and a direct-only policy.

Only canonical numeric `127.0.0.1:port` and `[::1]:port` descriptors with
a nonzero port work. Refuse private or Tor-only requirements before
configuring a route. TCP here is plaintext and authenticates no peer.
Cancel pending accepts and drop the listener to stop listening. See the
[two-host harness](../../../collective-parity/README.md).

## HTTP mapping

Use the [wire contract](../../src/wire.rs) at both ends:

- Pass the operation and binary payload to the router without HTTP framing.
  The client uses `encode_request_body` for `POST /v1/request`. The handler
  still checks admission and decodes the
  [peer protocol](../../../collective-host/docs/external/peer.md).
- `classify_status` maps the final status to `TransportError` or success.
  Object responses are raw bytes: the receiving host verifies the content
  identifier before parsing or storing them.
- Finish reading a response before sending the next request. Neither files
  nor local commands have peer routes.

## Experimental bulk streams

For injected-stream experiments only, opt in on the client with
[`HttpPeerTransport::with_bulk_streams`](../../src/client.rs) and on the
server with [`serve_connection_with_bulk_streams`](../../src/server.rs).
`serve_connection` still refuses the route. This does not enable bulk
transfers in the preview or approve a non-draft data path.

- Only `v1.shard.objects.get` can use `POST /v1/stream`. The ordinary
  request allowlist is unchanged. Pass the same bounded, opaque request
  bytes to `open_stream` and pull one `BoxChunkStream` item at a time.
- [`StreamOptions`](../../../collective-transport/src/options.rs) sets
  open and per-pull deadlines, cancellation and caller byte caps. The
  [wire limits](../../src/wire/bulk.rs) also cap both ends at 8 MiB per
  chunk, 64 MiB total, 4,096 chunks and five minutes including setup.
- Only the final success record followed by EOF completes the stream.
  Errors before acceptance use HTTP status; producer errors after it use
  the same mapping in the final record. A reset is `Unreachable`; a clean
  short read is `MalformedResponse`. Drop the stream to stop early.
