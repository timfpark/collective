# Peer requests and wire operations

Use [`PeerClient`](../../src/peer.rs) for typed requests to a logical peer.
`get_object` checks the raw bytes against the requested CID before parsing
the envelope. `IntegrityMismatch` implicates the peer; an unknown envelope
version or invalid envelope after verification does not.
`get_object_into_store` leaves flushing to the caller.

Register [`Host::peer_handler`](../../src/host/mod.rs) for inbound calls.
`HostPeerHandler` never lets a peer write, pin, delete, or flush local data.
The [draft wire codec](../../src/wire.rs) classifies data (`is_payload_operation`)
and control (`is_control_operation`) operations across both whole-DAG and
shard protocols:

| Operation | What the response means |
| --- | --- |
| `OP_GET_OBJECT` | Raw object bytes, with no outer frame or durability claim |
| `OP_HAS_OBJECT` | Durable presence of this object and, separately, completeness of its reachable graph |
| `OP_LIST_ROOTS` | Sorted tracked roots, not proof of possession |
| `OP_ANNOUNCE_ROOT` | Whether a root hint was accepted, not a storage commitment |

## Shard wire operations

The [`shard_wire`](../../src/shard_wire/mod.rs) module adds bare-`ShardId`
draft (`0x81`) operations: control calls (`OP_HAS_SHARD`, `OP_LIST_SHARDS`,
`OP_ANNOUNCE_SHARD`, `OP_GET_SHARD_DESCRIPTOR`, `OP_GET_MANIFEST_PAGE`) and
chunked bulk transfer (`OP_GET_SHARD_OBJECTS`).

- [`PeerClient` shard methods](../../src/shard_wire/client.rs) and
  `PeerShardFetchSource` enforce normative response caps before dialing,
  verify raw CID hashes first, reject unsolicited or duplicate streamed CIDs
  as peer faults, and surface post-CID publisher errors via
  `ShardPeerClientError` without penalizing honest peers.
- [`HostPeerHandler` shard dispatch](../../src/shard_wire/handler.rs)
  advertises a shard only when all four ADR 0014 claims hold (structurally
  complete and durably flushed) and rejects `OP_GET_SHARD_OBJECTS` requests
  for CIDs outside the shard manifest.
