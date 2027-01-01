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
and pins together from `durable`. The per-host storage policy stays fixed
across boots. Check bytes under that same profile during corruption
injection, reads, writes and durability probes; never retry as a draft.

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

For opt-in [host activity](../../src/activity.rs), update the live peak
on successful growth and recovery, the durable peak on flush. Keep both
across erasure. Open and close online intervals on the actual network
state transitions, not on proposed outage schedules.

## Follow a peer call

- [`network`](../../src/network/mod.rs): `SimNetwork` owns host registration,
  lifecycle transitions, partitions, fault rules, and telemetry queries.
- [`transport`](../../src/network/transport.rs): `SimPeerTransport` binds
  requests and stream opens to one host boot. It races each call against
  cancellation and its deadline, and holds any `RequestReply` delivery lease
  across the simulated return leg. `send_call` checks both kinds at the same
  receiving edge. Only unscoped calls carry a source slot.
- [`scoped`](../../src/network/scoped/mod.rs): Resolve a signed descriptor
  to a boot's listener, never through `peer_to_host`. Draw fresh bindings
  from the network's isolated session RNG. Check the router's `SessionCall`
  before sending. Use the acceptor's child context for dispatch and watch
  both ends' validity even between stream polls.
  Session teardown releases only its transfers outside the network lock.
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
  shares setup by ordered host pair for ordinary calls. Scoped setup and
  reuse also require the exact channel generation. Never rebuild an
  expired circuit underneath a verified session.
- [`queue`](../../src/network/queue.rs): `deliver_wire_frame` pipelines the
  sender's uplink and receiver's downlink through separate FIFO queues.
  Tor adds a queue per circuit direction. Cancellation frees slots immediately.
  Settle frame wait once on promotion or queued cancellation. Snapshots
  include live waits through the same cut as partial bytes without settling
  them. See the [queued cancellation test](../../tests/network_transport/cancellation_and_lifecycle.rs).
  Only the physical uplink records upload spans. Include partial bytes
  at cancellation or the [closing cut](../../tests/network_transport/telemetry_and_determinism.rs)
  without completing the transfer. Merge adjacent spans only when integer
  serialization would agree at every intermediate instant.
- [`stream`](../../src/network/stream.rs): `SimChunkStream` pulls one chunk
  at a time. On early drop, cancel the handler before dropping its stream;
  on clean EOF, disarm the cancellation guard.
- [`telemetry`](../../src/network/telemetry.rs): Per-operation `tx_bytes`
  and `rx_bytes` must sum to host totals, including partial transfers. Feed
  [scenario observations](../../src/network/scoped/observation.rs) from
  those same commit points, never from intended payload lengths. Keep
  physical topology and observer labels out of handlers and proof checks.
- `CallAccounting` keeps the optional reader counter separate from the
  request meter. Only the former sets `TransferLease::counter_scoped`.
  Bind the meter at ordinary call ID allocation. Its two counters commit
  at the existing queue and receive guards; snapshots include only their
  own active serialization and receive progress without committing either.
  See the [partial reply and replay test](../../tests/network_transport/telemetry_and_determinism.rs).
- [Scoped capture](../../src/network/scoped/observation.rs) is a separate
  opt-in buffer. Record each offered frame with its actual channel and
  circuit after mutation but before delivery, including silent drops.
  Keep these sensitive bytes out of trace details and `Debug`. An offer
  never replaces the committed `Wire` byte counts.

See the [determinism and lifecycle tests](../../tests/deterministic_sim.rs),
[network transport tests](../../tests/network_transport/main.rs),
[scoped session tests](../../tests/scoped_transport.rs), and
[stream teardown test](../../tests/stream_lifecycle.rs).
