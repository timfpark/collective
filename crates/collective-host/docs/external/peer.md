# Peer requests and wire operations

Use [`PeerClient`](../../src/peer.rs) for typed requests to a logical peer.
`get_object` checks the raw bytes against the requested CID before parsing
the envelope. `IntegrityMismatch` implicates the peer; an unknown envelope
version or invalid envelope after verification does not.
`get_object_into_store` leaves flushing to the caller.

Register [`Host::peer_handler`](../../src/host/mod.rs) for inbound calls.
`HostPeerHandler` never lets a peer write, pin, delete, or flush local data.
The [draft wire codec](../../src/wire.rs) separates data from control:

| Operation | What the response means |
| --- | --- |
| `OP_GET_OBJECT` | Raw object bytes, with no outer frame or durability claim |
| `OP_HAS_OBJECT` | Durable presence of this object and, separately, completeness of its reachable graph |
| `OP_LIST_ROOTS` | Sorted tracked roots, not proof of possession |
| `OP_ANNOUNCE_ROOT` | Whether a root hint was accepted, not a storage commitment |
