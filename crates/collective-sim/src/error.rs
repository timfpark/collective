//! Typed error model for deterministic simulation orchestration and host
//! lifecycle operations (ADR 0005).

use std::fmt;

use collective_runtime::{InstantNs, SpawnError};
use collective_storage::LocalStoreError;
use collective_transport::PeerId;

use crate::host::{HostId, HostState};

/// Failure returned by [`crate::Simulator`] configuration, scheduling, or host
/// lifecycle operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SimError {
    /// Referenced host identifier does not exist in the simulator.
    UnknownHost(HostId),
    /// Attempted to register a host with an already-used [`HostId`].
    DuplicateHostId(HostId),
    /// Attempted to register a host with a [`PeerId`] already assigned to
    /// another host.
    DuplicatePeerId(PeerId),
    /// Attempted to operate on a host that has permanently departed.
    HostDeparted(HostId),
    /// Requested an active host context while the host is currently stopped.
    HostNotRunning {
        /// Identifier of the stopped host.
        host_id: HostId,
        /// Current lifecycle state of the host.
        state: HostState,
    },
    /// Attempted a host lifecycle transition that is invalid from the host's
    /// current state.
    InvalidHostTransition {
        /// Identifier of the target host.
        host_id: HostId,
        /// Current lifecycle state before the rejected transition.
        from: HostState,
        /// Human-readable name of the requested transition.
        action: &'static str,
    },
    /// Caller attempted to advance or schedule virtual time before the current
    /// monotonic instant.
    TimeMovedBackwards {
        /// Current monotonic simulation instant.
        current: InstantNs,
        /// Requested target or scheduled instant earlier than `current`.
        requested: InstantNs,
    },
    /// Configured `max_steps` safety ceiling was reached during execution.
    StepLimitExceeded {
        /// Configured step ceiling.
        limit: u64,
    },
    /// [`crate::Simulator::block_on`] exhausted all pending events before the
    /// awaited future completed.
    Stalled,
    /// Underlying local storage error (for example, an injected I/O fault
    /// during graceful shutdown `flush`).
    Store(LocalStoreError),
    /// Underlying task spawn error.
    Spawn(SpawnError),
}

impl fmt::Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownHost(id) => write!(f, "unknown simulated host {id}"),
            Self::DuplicateHostId(id) => write!(f, "duplicate simulated host id {id}"),
            Self::DuplicatePeerId(peer_id) => {
                write!(f, "duplicate simulated peer id {peer_id}")
            }
            Self::HostDeparted(id) => {
                write!(f, "simulated host {id} has permanently departed")
            }
            Self::HostNotRunning { host_id, state } => {
                write!(
                    f,
                    "simulated host {host_id} is not running (state: {state})"
                )
            }
            Self::InvalidHostTransition {
                host_id,
                from,
                action,
            } => write!(
                f,
                "invalid host lifecycle transition `{action}` for {host_id} from state {from}"
            ),
            Self::TimeMovedBackwards { current, requested } => write!(
                f,
                "cannot move or schedule simulation clock backwards from {current} to {requested}"
            ),
            Self::StepLimitExceeded { limit } => {
                write!(f, "simulation step limit exceeded ({limit} steps)")
            }
            Self::Stalled => {
                f.write_str("simulation stalled with no pending events before future completed")
            }
            Self::Store(err) => write!(f, "simulated storage error: {err}"),
            Self::Spawn(err) => write!(f, "simulated task spawn error: {err}"),
        }
    }
}

impl std::error::Error for SimError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(err) => Some(err),
            Self::Spawn(err) => Some(err),
            _ => None,
        }
    }
}

impl From<LocalStoreError> for SimError {
    fn from(err: LocalStoreError) -> Self {
        Self::Store(err)
    }
}

impl From<SpawnError> for SimError {
    fn from(err: SpawnError) -> Self {
        Self::Spawn(err)
    }
}
