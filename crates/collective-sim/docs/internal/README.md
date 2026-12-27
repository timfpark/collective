# `collective-sim` internals

## Preserve event order

- [`executor`](../../src/executor.rs): The single-threaded executor queues
  task polls, timers, callbacks, and actions in one `BTreeMap` keyed by
  `(virtual_time_ns, seq)`. `Strict` breaks ties by creation order. `Chaos`
  uses a separate seeded ChaCha20 stream to choose among events at the
  earliest nanosecond only.
- [`simulator`](../../src/simulator.rs): `Simulator::step_with_limit`
  dispatches work after `SimCore::pop_next_work` releases the executor lock.
  Polling a task or firing a timer can schedule more events.
- [`trace`](../../src/trace.rs): `TraceLog::record` hashes each event in
  order before deciding whether to retain it. Changes to event details
  affect replay fingerprints even in `FingerprintOnly` mode.

## Coordinate host state and storage

[`Simulator`](../../src/simulator.rs) coordinates changes to
[`HostState`](../../src/host.rs) with the executor and network. In
[`SimLocalStore`](../../src/store.rs), `flush_sync` copies the volatile
`live` snapshot to `durable`. `crash_recover` restores objects, metadata,
and pins together from `durable`.

- **Graceful stop:** Shut down the task group, disconnect the host, then
  flush. A failed flush still leaves the host `Stopped` and rolls back
  unflushed changes.
- **Abrupt crash:** Cancel tasks and timers synchronously and recover without
  flushing. Restarting a `Stopped` host creates a new boot generation so
  stale tasks and timers cannot resume.
- **Laptop sleep:** Park tasks and timers and disconnect the host. Wake
  resumes the same boot, including overdue timers and unflushed storage.
- **Permanent departure:** Cancel work and erase both snapshots. `Departed`
  is terminal, even for callers holding an old store handle.

## Follow a peer call

- [`network`](../../src/network/mod.rs): `SimNetwork` owns host registration,
  lifecycle transitions, partitions, fault rules, and telemetry queries.
- [`transport`](../../src/network/transport.rs): `SimPeerTransport` binds
  requests and stream opens to one host boot. It races each call against
  cancellation and its deadline. Supply the sending slot as a source
  label, never as proof for `PeerContext::peer_id`.
- [`delivery`](../../src/network/delivery.rs): `prepare_call` checks the
  endpoints and registers the transfer. Each wire leg samples delay and
  loss and tracks received bytes as they arrive.
- [`profile`](../../src/network/profile.rs): `resolve_path` matches the
  caller's dial options to the target's profile and reachability.
  `NatRestricted` hosts are outbound-only, even with a Tor profile.
- [`transfer`](../../src/network/transfer.rs): `TransferLease` shares permits,
  cancellation, and receive guards between the network and the caller.
  Release resources outside both the network and lease locks.
- [`fault`](../../src/network/fault.rs): Run hooks in registration order
  outside the network lock. If none injects a fault, the first matching
  queued rule takes precedence over the most specific persistent rule.
- [`tor`](../../src/network/tor.rs): `SimNetwork::acquire_tor_circuit`
  shares 6-hop setup and reuses circuits per ordered host pair. Idle expiry
  or lifetime rotation forces a fresh setup on the next call. Rotation lets
  active streams finish; collapse disconnects all users of that circuit.
- [`queue`](../../src/network/queue.rs): `deliver_wire_frame` pipelines the
  sender's uplink and receiver's downlink through separate FIFO queues.
  Tor adds a queue per circuit direction. Cancellation frees slots immediately.
- [`stream`](../../src/network/stream.rs): `SimChunkStream` pulls one chunk
  at a time. On early drop, cancel the handler before dropping its stream;
  on clean EOF, disarm the cancellation guard.
- [`telemetry`](../../src/network/telemetry.rs): Per-operation `tx_bytes`
  and `rx_bytes` must sum to host totals, including partial transfers.

See the [determinism and lifecycle tests](../../tests/deterministic_sim.rs),
[network transport tests](../../tests/network_transport.rs), and
[stream teardown test](../../tests/stream_lifecycle.rs).
