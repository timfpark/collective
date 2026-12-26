# Calling and serving peers over HTTP/1.1

Register [`HttpPeerTransport`](../../src/client.rs) as a backend on the
[`TransportRouter`](../../../collective-transport/src/router.rs). Supply a
`StreamDialer`, the router's monotonic clock, and total and per-peer
connection limits. The router chooses the endpoint. The client reuses a
connection only for that peer and endpoint, and returns `Overloaded` if
all eligible slots are busy.

Set the deadline, response byte cap and cancellation token in
[`CallOptions`](../../../collective-transport/src/options.rs). The deadline
includes dialing and reading the last byte. Cancelling or dropping a pending
request discards its connection. Stream opens return `Rejected` without
dialing.

Pass each [`AcceptedStream`](../../../collective-transport/src/dialer.rs)
to [`serve_connection`](../../src/server.rs). Share the handler, monotonic
clock, connection semaphore and shutdown token across calls. Only the
accepting transport can supply an authenticated peer ID. HTTP headers are
never credentials.

Use the [wire contract](../../src/wire.rs) at both ends:

- Pass the operation and binary payload to the router without HTTP framing.
  The client uses `encode_request_body` for `POST /v1/request`. The handler
  still checks admission and decodes the
  [peer protocol](../../../collective-host/docs/external/peer.md).
- `classify_status` maps the final status to `TransportError` or success.
  Object responses are raw bytes: the receiving host verifies the content
  identifier before parsing or storing them.
- Finish reading a response before sending the next request. Bulk stream
  opens and local commands are rejected, not forwarded to the handler.
