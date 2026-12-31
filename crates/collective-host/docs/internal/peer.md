# Wire framing and peer dispatch

- [`wire.rs`](../../src/wire.rs) checks the public version for
  [object](../../../../spec/formats/public-object-read-v1.md) and
  [release](../../../../spec/formats/public-collection-read-v1.md)
  reads only under `DurableOnly`. Keep the shared draft frame
  helpers draft-only, including recovery and shard pulls. Keep
  `is_control_operation` and `is_payload_operation` aligned
  across whole-DAG, collection and [`shard_wire`](../../src/shard_wire/mod.rs) operations
  so control traffic excludes `OP_GET_OBJECT`, `OP_GET_SHARD_OBJECTS` and
  [`OP_GET_RECOVERY_FRAGMENT`](../../src/recovery/wire.rs).
- [`PeerClient`](../../src/peer.rs) rejects unverifiable CIDs and undersized
  response caps before dialing. Hash the exact response before decoding the
  envelope. Only integrity mismatches and malformed responses warrant peer
  penalties, not payload or envelope failures after verification. `PeerClient`
  stays transport-generic for contract doubles; outbound enforcement of real
  TLS-bound public-direct `Reader` `RoutedSession`s (rejecting unverified
  routes before sending the CID) belongs to `#556`.
- `HostPeerHandler` serves `GetObject` from `LocalStore` but delegates
  `HasObject` to [durability checks](../../src/replication/completeness.rs).
  An unflushed object is absent for this probe. An unfamiliar envelope cannot
  prove a complete copy. Map ownership, protection and uncertain recovery
  errors to `Overloaded`, not absence or a disclosure of local account state.
- A standalone handler lists no roots and rejects announcements. When
  enabled, announcements update bounded in-memory tracking only. Keep
  [local controls](../../src/host/control.rs) off the wire.
- The public object scope uses the [same admission gate](../../src/collection/wire/share.rs)
  as collection shares, without a draft collection binding. Only draft
  handlers may dispatch unscoped calls. Check the exact CID grant before
  returning `NotFound` even for unfamiliar durable CIDs, and return a
  `RequestReply` carrying the narrower grant and concurrency slot through
  delivery or cancellation. The
  [contract tests](../../tests/host_orchestration/public_object_read.rs)
  use the published binaries and session doubles.

## Public release dispatch

- [`public/`](../../src/collection/wire/public/mod.rs) builds a fixed
  page map from the checked proof, not the draft store. Only the
  [dedicated grant](../../src/collection/wire/share.rs) admits anonymous
  control calls. Keep the ordinary anonymous operation check unchanged.
- The [page codec](../../src/collection/wire/public/codec.rs) checks the
  request selector, cursor, lengths and exact reply extent. `more` is
  only a paging hint. Check pin support before requesting each successor.
- The [client](../../src/collection/wire/public/client.rs) uses one
  verified channel and the [frozen verifier](../../../collective-object/src/public_collection/verify.rs).
  Authenticate the live body first. On a gap, follow signed hashes back
  and prove missing steps forward. Only `MissingTarget` justifies an
  object call. Keep the floor and evidence even when verification stops.

## Living collection dispatch

- These operations and the local collection state are draft-only.
- [`scope.rs`](../../src/collection/wire/scope.rs) gates all outbound paths
  below the typed protocols. Select an established session by pool,
  collection, destination and outbound role. Never dispatch on a fallback
  transport. Standalone clients use the same gate.
- [`share.rs`](../../src/collection/wire/share.rs) checks the accepting
  listener, live admission, operation, decoded resource, consent and limits
  before storage access. Keep cancellation, byte limits and the concurrency
  slot through the last reply byte (via `RequestReply`) or stream pull.
  Never infer authority from a source label, request bytes or read keys.
- [All four calls](../../src/collection/wire/mod.rs) are control traffic.
  The [handler](../../src/collection/wire/handler.rs) holds the write permit
  only for local reads. Rebuild proof evidence at the requested position,
  not just the latest floor. Send only the selected signed records and
  their exact policy bytes, never local conflict rows or pins.
- The [client](../../src/collection/wire/client.rs) bounds each page and
  verifies from genesis before handing off to the [local state machine](./collection.md).
  Check the predecessor's format and schema schedule before parsing the
  next certificate or requesting another page. Map every `is_policy_gap()`
  to non-penalizing `UnsupportedFormat`, not a malformed response.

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
