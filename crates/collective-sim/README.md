# collective-sim

- **Kind:** `implementation`
- **Runtime:** `deterministic`
- **Workspace dependencies:** `collective-object`, `collective-runtime`,
  `collective-storage`, `collective-transport`

## Responsibility

`collective-sim` owns Collective's single-threaded deterministic simulation
engine, integer-nanosecond discrete-event executor, virtual clock, isolated
per-host ChaCha20 randomness wiring, per-host structured task lifecycle
management, crash-consistent simulated `LocalStore`, discrete-event simulated
`PeerTransport` (directional bandwidth queues, NAT, 6-hop Tor circuits,
partitions, pluggable fault/adversary hooks, and wire telemetry), and
canonical trace fingerprinting, as specified in
[ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md), and
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md).

Under ADR 0007's zero-sibling-`implementation` rule, `collective-sim` depends
only on `contract` and `kit` crates — never on `collective-host` or Tokio — so
simulator and host code compile independently and are wired together inside
`collective-sim-cli`.

## Public boundary

- **Executor, virtual clock, and discrete-event scheduler (`executor`):**
  Single-threaded `Future` executor backed by a `BTreeMap` keyed on exact
  integer `(virtual_time_ns: u64, seq: u64)` with instant idle jumps across
  virtual hours or days, strict creation-order tie-breaking by default,
  optional seeded `TieBreakingMode::Chaos` permutation of same-nanosecond ready
  events, `SimClock` implementing `collective_runtime::Clock` with fixed
  scenario epoch display wall time, and `SimScheduler` (`EventId`) for
  cancellable discrete-event callbacks.
- **Host identity, configuration, and capabilities (`host`):** Strongly typed
  `HostId`, `HostConfig`, `HostState` (`Running`, `Sleeping`, `Stopped`,
  `Departed`), `HostContext` bundling a host's injected `SimClock`, isolated
  per-host `ChaCha20RngSource`, `TaskGroupHandle`, simulated
  `SimPeerTransport`, and crash-consistent `SimLocalStore`, plus
  `DEFAULT_SCENARIO_EPOCH`.
- **Simulated peer network (`network`):** `SimPeerTransport` implementing
  `collective_transport::PeerTransport` (`request` and pull-based backpressured
  `open_stream`) passing real wire-encoded bytes between registered
  `PeerHandler`s with full ADR 0006 `TransportError` mapping, receiver-side
  request caps, bounded concurrency permits, exact integer-nanosecond
  directional uplink/downlink queues, direct link profiles (`home_broadband`,
  `institutional_fiber`, `mobile_cellular`, `ideal`) and NAT reachability,
  6-hop `TorCircuitProfile` setup/reuse/idle-expiry/rotation and simulated
  onion services across NAT, symmetric and one-way partitions, pluggable
  fault/adversary hooks (`SimFaultAction`, `NetworkFaultHook`), and exact
  per-host and per-`OperationId` `tx_bytes`/`rx_bytes` telemetry
  (`HostNetworkTelemetry`, `OperationWireTelemetry`,
  `NetworkTelemetrySnapshot`, `SimPeerTransport::telemetry`,
  `SimPeerTransport::unscoped_per_operation_telemetry`).
- **Crash-consistent simulated storage (`store`):** `SimLocalStore`
  implementing `collective_storage::LocalStore` with separate volatile
  (unflushed) and crash-durable (flushed) snapshots, deterministic canonical
  `list_object_cids` enumeration, exact `CapacityBudget` accounting across
  objects, namespaced metadata, and pin records, pinned-CID non-eviction
  protection, raw-byte `Cid` verification, fault/corruption hooks, and
  permanent destruction on host departure.
- **Ordered trace log and fingerprinting (`trace`):** Structured `TraceEvent`
  entries `(sim_time_ns, host_id, event_kind, detail)`, `TraceEventKind`,
  `TraceMode` (`Full` or low-memory `FingerprintOnly`), `TraceLog`, and
  canonical length-prefixed SHA-256 `TraceFingerprint`.
- **Simulator orchestrator and lifecycle operations (`simulator`, `error`):**
  `SimConfig`, `SimError`, and `Simulator` driving host creation, graceful
  stop/restart (stop tasks + flush + restart on durable state), abrupt crash
  (synchronous `TaskGroup` drop with zero ghost wakeups + discard volatile
  state + recover flushed state), laptop sleep/wake (freeze tasks and timers
  and drop reachability while preserving memory and storage), permanent
  departure (destroy host and storage forever), scenario actions, and stepping
  APIs (`step`, `run_until_stalled`, `run_before`, `run_until`, `run_for`,
  `run_until_idle`, `block_on`).
