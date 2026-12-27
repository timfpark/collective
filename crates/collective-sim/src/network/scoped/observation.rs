//! Scenario-side observations. Neither handlers nor proof providers receive
//! the physical topology, session numbers or circuit assignments.

use collective_runtime::InstantNs;
use collective_transport::{
    CallKind, ClientRole, ContactScope, OperationId, PeerId, ServingRole, TransportKind,
};

use crate::{HostId, TraceEventKind};

use super::SimNetwork;

/// One simulated channel attempt and its subsequent activity share a
/// run-local `session` number. Only `Established` denotes a verified channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedEvent {
    pub at: InstantNs,
    pub session: u64,
    pub kind: ScopedEventKind,
}

/// Public names and local handles only. No endpoint bytes, adapter keys,
/// collection bytes, proofs, channel bindings or application payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScopedEventKind {
    /// Selected by the router, even if the address has no listener. `client`
    /// identifies a temporary window or publication, not a proved caller.
    /// `endpoint` is a run-local label for the selected address, independent
    /// of the service or machine currently bound there.
    Dial {
        from: HostId,
        to: Option<HostId>,
        endpoint: u64,
        transport: TransportKind,
        scope: ContactScope,
        role: ServingRole,
        server: PeerId,
        revision: u64,
        client_role: ClientRole,
        client: PeerId,
    },
    /// Both ends succeeded. These are the accepting listener's observations.
    Established {
        scope: ContactScope,
        role: ServingRole,
        server: PeerId,
        caller: Option<PeerId>,
    },
    /// One physical transfer. `None` is the proof exchange, not a host call.
    Transfer {
        call: u64,
        transport: TransportKind,
        op: OperationId,
        kind: Option<CallKind>,
    },
    Circuit {
        circuit: u64,
        action: CircuitAction,
    },
    /// Committed at serialization or receipt, including partial frames on
    /// cancellation. Count one side, not both, when totaling a transfer.
    Wire {
        call: u64,
        host: HostId,
        tx_bytes: u64,
        rx_bytes: u64,
    },
    Dispatched {
        call: u64,
    },
    Chunk {
        call: u64,
        bytes: u64,
    },
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CircuitAction {
    Building,
    Opened,
    Reused,
    Closed,
}

impl SimNetwork {
    pub(crate) fn scoped_events(&self) -> Vec<ScopedEvent> {
        self.scoped_events.as_ref().map_or_else(Vec::new, |events| {
            events.lock().expect("scoped event lock poisoned").clone()
        })
    }

    pub(in crate::network) fn observe(&self, session: u64, kind: ScopedEventKind) {
        self.core.record_trace(
            None,
            TraceEventKind::Custom("scoped".into()),
            format!("session={session} {kind:?}"),
        );
        if let Some(events) = &self.scoped_events {
            let event = ScopedEvent {
                at: self.scheduler.now(),
                session,
                kind,
            };
            events
                .lock()
                .expect("scoped event lock poisoned")
                .push(event);
        }
    }
}
