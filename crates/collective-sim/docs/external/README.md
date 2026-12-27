# Using `collective-sim`

The [crate root](../../src/lib.rs) re-exports the public API. Follow the
module links to Rust `//!` and `///` comments for exact contracts and errors.

## Drive a scenario

Start with [`Simulator::with_seed`](../../src/simulator.rs) or pass a
`SimConfig` to `Simulator::new` to set the step limit, trace mode, or network
defaults.

- **Advance time:** `step` runs at most one event. `run_until_stalled` drains
  work ready now; `run_until_idle` also jumps to future events. Use `run_for`
  for a duration. Both `run_before` and `run_until` advance to a deadline,
  but only `run_until` runs events at that instant.
- [`executor`](../../src/executor.rs): Use `SimClock` for virtual time and
  `SimScheduler` for cancellable callbacks. Use `Simulator::schedule_action_at`
  for actions that need to mutate the simulator. `TieBreakingMode` controls
  the order of events at the same instant.
- [`error`](../../src/error.rs): `SimError` covers scheduling and lifecycle
  failures. `block_on` returns `SimError::Stalled` if the queue empties
  before the awaited future finishes.
- [`trace`](../../src/trace.rs): Use `Simulator::trace_fingerprint` to compare
  runs. For the same events, `TraceLog` computes the same `TraceFingerprint`
  in `Full` and `FingerprintOnly` modes, but only `Full` retains events.

## Manage hosts and storage

- [`host`](../../src/host.rs): Pass a `HostConfig` to `Simulator::add_host`.
  The returned `HostContext` supplies the clock, random streams, task group,
  store, and transport for one boot. Track `HostState` by stable `HostId`.
- [Lifecycle operations](../../src/simulator.rs): `sleep_host` and `wake_host`
  preserve the current boot. `graceful_stop_host` flushes pending writes;
  `crash_host` discards them. `restart_host` returns a new context.
  `depart_host` is permanent.
- [`store`](../../src/store.rs): `SimLocalStore` implements `LocalStore`.
  Call `flush` to make changes survive a crash and `usage_snapshot` to
  compare live and durable bytes. Use `inject_next_io_error` or
  `corrupt_stored_object` to test recovery.

## Connect peers and measure traffic

- [`network`](../../src/network/mod.rs): Register a `PeerHandler` whenever a
  serving host boots. Use [`SimPeerTransport`](../../src/network/transport.rs)
  for bounded `request` calls or pull-based `open_stream` transfers. Check
  object bytes against their CIDs. `PeerContext::source` labels the
  simulated channel only. It does not authenticate a caller.
- [Profiles](../../src/network/profile.rs): A `NetworkProfile` selects a
  direct `LinkProfile` or pairs it with a `TorCircuitProfile` for Tor-only
  or dual transport.
- [Faults](../../src/network/fault.rs): Inject a `SimFaultAction` once or
  persistently, or implement `NetworkFaultHook` to inspect individual calls.
  Use `Simulator::partition_hosts` or `partition_one_way` to cut links.
- [Telemetry](../../src/network/telemetry.rs): `SimPeerTransport::telemetry`
  reports sent and received bytes by `OperationId` for one host.
  `Simulator::network_telemetry` snapshots all hosts.
