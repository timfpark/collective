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
  The default verifies draft CIDs. For a public v1 trace, register the
  host with `HostConfig::with_storage_policy(FormatPolicy::DurableOnly)`.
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
  `uplink_queue_wait_ns` sums the time frames spend waiting to start on
  that host's uplink, including current and cancelled waits. Two frames
  waiting one second each cost two seconds, not one. Exclude time on the
  wire and in Tor circuit or receiver queues. `Simulator::network_telemetry`
  snapshots all hosts.
- To measure one slot across boots, call `Simulator::begin_host_activity`
  and `take_host_activity` at the same two cuts as the counters. The
  [result](../../src/activity.rs) retains online periods, upload spans
  and storage peaks even after departure. Reject missing or truncated
  results. A span already in progress retains its original start.
- For a single request, `SimPeerTransport::measured_request` returns a
  `RequestWireMeter` and the ordinary request future. Keep the meter across
  cancellation. Subtract successive `snapshot()` values to split actual
  caller and responder traffic at a window boundary, including bytes in
  flight. No allocated call ID means `None` and zero bytes. Pass the same
  optional reader counter as in the unmeasured run.

## Run several roles on one host

For [ADR 0021](../../../../docs/adrs/0021-scoped-peer-identities.md)
experiments, use one `HostContext` and a dual profile for a machine that
serves both networks. Its ordinary peer ID is a routing slot, not a proof.

1. Call [`SimPeerTransport::register_service`](../../src/network/scoped/mod.rs)
   for each signed endpoint with its own `SessionAcceptor`, handler and
   simulated proof provider. Share the host's store and budget. Only the
   matching listener can dispatch to that handler.
2. Use `register_session_dialer` for each permitted transport on a
   [scoped router](../../../collective-transport/docs/external/README.md#use-a-scoped-connection).
   Supply independent evidence and admission checks. Keep one clock instance
   for routes, router and `ClientWindows`. Keep the window owner alive.
3. Reuse the returned `RoutedSession` for requests and streams. A new dial
   needs fresh proof and, on Tor, its own circuit. Switching readers or
   resetting a window ends its work. `SessionAcceptor::withdraw` stops one
   service. Sleep disconnects every role; restart also removes listeners.

Use `run_until_stalled` to process cancellations without jumping to future
expiries. In `Full` mode, [`Simulator::scoped_events`](../../src/network/scoped/observation.rs)
lets the scenario correlate dial attempts, verified callers, paths, circuit
reuse and committed bytes by session and call. Proof lengths count under
`sim.session`; they model the supplied evidence, not a production handshake.
See the [contract-double examples](../../tests/scoped_transport.rs).

For a small, bounded audit only, call `Simulator::enable_scoped_capture`
before registering listeners, then `take_scoped_capture` after teardown.
The [capture](../../src/network/scoped/observation.rs) includes resolved
and unresolved lookups, actual endpoint descriptors and bytes offered
to the network, including simulated proofs. Treat it as sensitive: keep it
in memory, never log it or give it to hosts. It is off by default and does
not enter the trace. Match offers to `scoped_events` and telemetry to
distinguish attempts from delivered bytes. See the [reconnect audit](../../../collective-sim-cli/docs/external/reconnect-experiment.md#audit-every-scoped-emission).
