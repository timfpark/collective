# Wire framing and peer dispatch

- [`wire.rs`](../../src/wire.rs) owns canonical draft framing and size
  limits. Keep `is_control_operation` aligned with the three control calls
  so traffic accounting excludes raw `GetObject` responses.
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
