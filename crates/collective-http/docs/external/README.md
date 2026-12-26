# Serving peers over HTTP/1.1

Pass each [`AcceptedStream`](../../../collective-transport/src/dialer.rs)
to [`serve_connection`](../../src/server.rs). Share the handler, monotonic
clock, connection semaphore and shutdown token across calls. Only the
accepting transport can supply an authenticated peer ID. HTTP headers are
never credentials.

Use the [wire contract](../../src/wire.rs) at both ends:

- `encode_request_body` frames one of `REQUEST_OPERATIONS` and its binary
  payload for `POST /v1/request`. Set `Content-Length` to the framed size.
  The handler still checks admission and decodes the
  [peer protocol](../../../collective-host/docs/external/peer.md).
- `classify_status` maps the final status to `TransportError` or success.
  Object responses are raw bytes: the receiving host verifies the content
  identifier before parsing or storing them.
- Finish reading a response before sending the next request. Bulk stream
  opens and local commands are rejected, not forwarded to the handler.
