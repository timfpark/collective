//! Single-threaded deterministic simulator engine for Collective
//! (ADRs 0005 and 0007).
//!
//! `collective-sim` (`kind = "implementation"`, `runtime = "deterministic"`)
//! depends strictly on `contract` and `kit` crates (`collective-object`,
//! `collective-runtime`, `collective-storage`, and `collective-transport`) —
//! never on `collective-host` or Tokio — so simulator and host code compile
//! independently and are wired inside `collective-sim-cli`.
//!
//! Core components:
//! - [`Simulator`] and [`SimConfig`]: discrete-event orchestrator with instant
//!   idle time jumps, strict or seeded [`TieBreakingMode::Chaos`] tie-breaking,
//!   and host lifecycle primitives (graceful restart, abrupt crash, laptop
//!   sleep/wake, and permanent departure).
//! - [`SimClock`] and [`SimScheduler`]: integer-nanosecond virtual
//!   [`collective_runtime::Clock`] with fixed scenario display wall time and
//!   cancellable discrete-event scheduling.
//! - [`HostId`], [`HostConfig`], [`HostState`], and [`HostContext`]: per-host
//!   capability bundles isolating ChaCha20 RNG sub-streams, structured
//!   [`collective_runtime::TaskGroup`] cancellation, and crash-consistent
//!   storage.
//! - [`SimLocalStore`]: crash-consistent [`collective_storage::LocalStore`]
//!   with separate volatile and durable snapshots, exact capacity-budget
//!   accounting, and pinned-object protection.
//! - [`SimPeerTransport`], [`LinkProfile`], [`TorCircuitProfile`],
//!   [`NetworkProfile`], [`SimFaultAction`], [`NetworkFaultHook`], and
//!   [`HostNetworkTelemetry`]: discrete-event simulated
//!   [`collective_transport::PeerTransport`] carrying real wire-encoded bytes
//!   over directional uplink/downlink queues, NAT reachability modes, 6-hop
//!   Tor circuits with reuse/expiry/rotation, partitions, fault hooks, and
//!   exact integer `tx_bytes`/`rx_bytes` telemetry.
//! - Opt-in [scoped listeners](SimPeerTransport::register_service) and
//!   [session dialers](SimPeerTransport::register_session_dialer) on the
//!   same physical links, with scenario-only [`ScopedEvent`] observations.
//! - [`TraceLog`], [`TraceEvent`], [`TraceEventKind`], [`TraceMode`], and
//!   [`TraceFingerprint`]: ordered structured trace log and canonical SHA-256
//!   fingerprinting.

mod activity;
pub mod error;
pub mod executor;
pub mod host;
pub mod network;
pub mod simulator;
pub mod store;
pub mod trace;

pub use activity::{HostActivity, UploadSpan};
pub use error::SimError;
pub use executor::{EventId, SimClock, SimScheduler, TieBreakingMode};
pub use host::{
    DEFAULT_SCENARIO_EPOCH, DEFAULT_SCENARIO_EPOCH_UNIX_SECS, HostConfig, HostContext, HostId,
    HostState,
};
pub use network::{
    CircuitAction, DEFAULT_JITTER_QUANTUM, DropRate, FaultCallContext, FaultDecision,
    HostNetworkTelemetry, LinkProfile, NetworkFaultHook, NetworkProfile, NetworkTelemetrySnapshot,
    OperationWireTelemetry, OutboundWireCounter, RequestWireMeter, RequestWireSnapshot,
    ScopedCapture, ScopedEvent, ScopedEventKind, ScopedFrame, ScopedFrameKind, ScopedLookup,
    SimFaultAction, SimPeerTransport, TorCircuitProfile, bytes_per_sec, gbps, mbps,
    serialization_delay_ns, serialized_bytes_in,
};
pub use simulator::{SimConfig, Simulator};
pub use store::SimLocalStore;
pub use trace::{TraceEvent, TraceEventKind, TraceFingerprint, TraceLog, TraceMode};
