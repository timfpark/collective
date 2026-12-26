# Wire framing and peer dispatch

- [`wire.rs`](../../src/wire.rs) owns canonical draft framing and size
  limits. Keep `is_control_operation` and `is_payload_operation` aligned
  across whole-DAG and [`shard_wire`](../../src/shard_wire/mod.rs) operations
  so traffic accounting excludes `OP_GET_OBJECT` and `OP_GET_SHARD_OBJECTS`.
- [`PeerClient`](../../src/peer.rs) rejects unverifiable CIDs and undersized
  response caps before dialing. Hash the exact response before decoding the
  envelope. Only integrity mismatches and malformed responses warrant peer
  penalties, not payload or envelope failures after verification.
- `HostPeerHandler` serves `GetObject` from `LocalStore` but delegates
  `HasObject` to [durability checks](../../src/replication.rs). An unflushed
  object is absent for this probe. An unfamiliar envelope cannot prove a
  complete copy.
- A standalone handler lists no roots and rejects announcements. When
  enabled, announcements update bounded in-memory tracking only. Keep
  [local controls](../../src/host/control.rs) off the wire.

## Shard wire dispatch

- [`codec.rs`](../../src/shard_wire/codec.rs) and
  [`stream_codec.rs`](../../src/shard_wire/stream_codec.rs) define canonical
  draft (`0x81`) bare-`ShardId` request, response, and chunked stream-frame
  codecs (rejected under `FormatPolicy::DurableOnly`).
- [`client.rs`](../../src/shard_wire/client.rs) extends `PeerClient` with
  shard calls, `ShardObjectStream`, and `PeerShardFetchSource`. Verify raw
  hashes first; treat unsolicited out-of-manifest or duplicate streamed CIDs
  as peer `MalformedResponse` faults and keep post-CID publisher errors in
  `ShardPeerClientError::ShardRecord`.
- [`handler.rs`](../../src/shard_wire/handler.rs) keeps shard dispatch
  read-only, acquires `storage_write_gate` via `acquire_read_gate` when
  auditing local shard metadata, advertises a shard only when
  `verify_durable_complete_shard` confirms all four ADR 0014 claims, and
  streams `OP_GET_SHARD_OBJECTS` lazily one durable object per chunk while
  rejecting CIDs outside `M(S)`.
