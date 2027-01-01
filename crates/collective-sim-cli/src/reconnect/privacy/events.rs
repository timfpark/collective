//! Reconstruct channel lifetimes before inspecting payloads. Session, call
//! and circuit numbers are independent, run-local namespaces, not host IDs.

use std::collections::{BTreeMap, BTreeSet};

use collective_sim::{
    CircuitAction, HostId, HostNetworkTelemetry, ScopedEvent, ScopedEventKind, ScopedLookup,
};
use collective_transport::{
    CallKind, ClientRole, ContactScope, OperationId, PeerId, TransportKind,
};
use sha2::{Digest, Sha256};

use super::{
    COVERAGE, Check, Coverage, DIRECT, Error, Evidence, IDENTITY, ISOLATION, PRIVATE, Rules, Window,
};
use crate::reconnect::evidence::transport;

#[derive(Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Dial,
    Proof,
    Established,
    Closed,
}

#[derive(Default)]
struct Session {
    phase: Phase,
    calls: usize,
    circuit: Option<u64>,
    ready: bool,
    awaiting_circuit: bool,
}

pub(super) struct Call {
    pub session: usize,
    pub op: OperationId,
    pub operation: Option<(usize, CallKind)>,
    started_ns: u64,
    pub dispatched: bool,
    pub chunks: Vec<u64>,
    // Index zero is the initiating host, one is the actual listener.
    pub tx: [u64; 2],
    pub rx: [u64; 2],
}

impl Session {
    fn circuit(
        &mut self,
        id: u64,
        action: CircuitAction,
        claimed: &mut BTreeSet<u64>,
        caller: &mut HostNetworkTelemetry,
    ) -> Check {
        match self.circuit {
            None if matches!(action, CircuitAction::Building | CircuitAction::Opened)
                && claimed.insert(id) =>
            {
                self.circuit = Some(id)
            }
            Some(current) if current == id && action != CircuitAction::Building => {}
            _ => return Err(ISOLATION),
        }
        match action {
            CircuitAction::Building if self.awaiting_circuit => {}
            CircuitAction::Opened if self.awaiting_circuit && !self.ready => {
                self.ready = true;
                self.awaiting_circuit = false;
                caller.tor_circuits_opened += 1;
            }
            CircuitAction::Reused
                if self.awaiting_circuit && self.ready && self.phase == Phase::Established =>
            {
                self.awaiting_circuit = false;
                caller.tor_circuits_reused += 1;
            }
            CircuitAction::Closed if self.ready && !self.awaiting_circuit => {
                self.ready = false;
                caller.tor_circuits_closed += 1;
            }
            _ => return Err(ISOLATION),
        }
        Ok(())
    }

    fn active<'a>(
        &self,
        calls: &'a mut [Call],
        id: u64,
        session: usize,
        tor: bool,
    ) -> Check<&'a mut Call> {
        let call = calls
            .get_mut(usize::try_from(id).map_err(|_| COVERAGE)?)
            .ok_or(COVERAGE)?;
        if call.session != session || self.ready != tor || self.awaiting_circuit {
            return Err(ISOLATION);
        }
        Ok(call)
    }
}

#[derive(Default)]
struct Ledger {
    coverage: Coverage,
    sessions: Vec<Session>,
    calls: Vec<Call>,
    endpoints: BTreeMap<u64, Vec<u8>>,
    clients: BTreeSet<PeerId>,
    circuits: BTreeSet<u64>,
    hosts: BTreeMap<HostId, HostNetworkTelemetry>,
}

impl Ledger {
    fn dial(&mut self, event: &ScopedEvent, lookup: &ScopedLookup, window: &Window) -> Check {
        let ScopedEventKind::Dial {
            from,
            to,
            endpoint,
            transport: path,
            scope,
            role,
            server,
            revision,
            client_role,
            client,
        } = &event.kind
        else {
            return Err(COVERAGE);
        };
        let expected = &window.server;
        if expected.scope != ContactScope::PublicDirect {
            self.coverage
                .checks
                .require(DIRECT, *path != TransportKind::DirectTcp)?;
        }
        if event.session != self.sessions.len() as u64
            || event.session != lookup.session
            || *from != lookup.from
            || *to != lookup.resolved.as_ref().map(|(id, _)| *id)
        {
            return Err(COVERAGE);
        }
        let address = lookup.target.endpoint.descriptor.as_bytes();
        let mismatch = *from != window.from
            || *path != transport(expected.scope)
            || *scope != expected.scope
            || *role != expected.role
            || *server != expected.peer_id
            || *revision != window.revision.revision
            || *client_role != window.activity.role()
            || *client != lookup.client.peer_id
            || *client_role != lookup.client.role
            || self
                .hosts
                .keys()
                .any(|id| id.to_peer_id() == *client || id.to_peer_id() == *server)
            || !self.clients.insert(client.clone())
            || self
                .endpoints
                .insert(*endpoint, address.to_vec())
                .is_some_and(|old| old != address);
        self.coverage.checks.require(IDENTITY, !mismatch)?;
        self.sessions.push(Session::default());
        self.coverage.dials += 1;
        self.coverage.publications += usize::from(*client_role == ClientRole::Publisher);
        Ok(())
    }

    fn observe(&mut self, event: &ScopedEvent, lookup: &ScopedLookup, window: &Window) -> Check {
        let index = usize::try_from(event.session).map_err(|_| COVERAGE)?;
        if matches!(event.kind, ScopedEventKind::Dial { .. }) {
            return self.dial(event, lookup, window);
        }
        let session = self.sessions.get_mut(index).ok_or(COVERAGE)?;
        if session.phase == Phase::Closed {
            return Err(ISOLATION);
        }
        let scope = window.server.scope;
        let tor = transport(scope) == TransportKind::Tor;
        let caller = self.hosts.get_mut(&lookup.from).ok_or(COVERAGE)?;
        let listener = || lookup.resolved.as_ref().ok_or(COVERAGE);
        match &event.kind {
            ScopedEventKind::Dial { .. } => unreachable!(),
            ScopedEventKind::Established {
                scope: pool,
                role,
                server,
                caller,
            } => {
                let identified = matches!(scope, ContactScope::Private(_))
                    || window.activity.role() == ClientRole::Publisher;
                if session.phase != Phase::Proof
                    || session.ready != tor
                    || session.awaiting_circuit
                    || listener()?.1 != lookup.target
                    || *pool != scope
                    || *role != window.server.role
                    || *server != window.server.peer_id
                    || caller.as_ref() != identified.then_some(&lookup.client.peer_id)
                {
                    return Err(IDENTITY);
                }
                session.phase = Phase::Established;
                self.coverage.established += 1;
            }
            ScopedEventKind::Transfer {
                call,
                transport: path,
                op,
                kind,
            } => {
                listener()?;
                if *call != self.calls.len() as u64 {
                    return Err(COVERAGE);
                }
                self.coverage.checks.require(
                    ISOLATION,
                    *path == transport(scope) && !session.awaiting_circuit,
                )?;
                session.awaiting_circuit = tor;
                let operation = if let Some(kind) = kind {
                    if session.phase != Phase::Established
                        || session.ready != tor
                        || session.calls >= window.activity.calls()
                    {
                        return Err(ISOLATION);
                    }
                    match kind {
                        CallKind::Request => caller.requests_sent += 1,
                        CallKind::OpenStream => {
                            caller.streams_opened += 1;
                            self.coverage.reused_streams += usize::from(session.calls > 0);
                        }
                    }
                    self.coverage.connection_reuses += usize::from(session.calls > 0);
                    session.calls += 1;
                    self.coverage.requests += 1;
                    Some((session.calls - 1, *kind))
                } else {
                    if session.phase != Phase::Dial || op.as_str() != "sim.session" {
                        return Err(COVERAGE);
                    }
                    session.phase = Phase::Proof;
                    self.coverage.handshakes += 1;
                    None
                };
                self.calls.push(Call {
                    session: index,
                    op: op.clone(),
                    operation,
                    started_ns: event.at.0,
                    dispatched: false,
                    chunks: Vec::new(),
                    tx: [0; 2],
                    rx: [0; 2],
                });
            }
            ScopedEventKind::Circuit { circuit, action } => {
                if !tor {
                    return Err(ISOLATION);
                }
                session.circuit(*circuit, *action, &mut self.circuits, caller)?;
            }
            ScopedEventKind::Closed => {
                if session.ready || session.awaiting_circuit {
                    return Err(ISOLATION);
                }
                let expected = match &lookup.resolved {
                    None => Phase::Dial,
                    Some((_, actual)) if *actual != lookup.target => Phase::Proof,
                    Some(_) => Phase::Established,
                };
                if session.phase != expected || session.calls != window.activity.calls() {
                    return Err(COVERAGE);
                }
                session.phase = Phase::Closed;
                self.coverage.closed += 1;
            }
            ScopedEventKind::Wire {
                call,
                host,
                tx_bytes,
                rx_bytes,
            } => {
                let call = session.active(&mut self.calls, *call, index, tor)?;
                let side = if *host == lookup.from {
                    0
                } else if *host == listener()?.0 {
                    1
                } else {
                    return Err(PRIVATE);
                };
                let totals = self.hosts.get_mut(host).ok_or(COVERAGE)?;
                let op = totals.per_operation.entry(call.op.clone()).or_default();
                op.tx_bytes += tx_bytes;
                op.rx_bytes += rx_bytes;
                totals.tx_bytes += tx_bytes;
                totals.rx_bytes += rx_bytes;
                call.tx[side] += tx_bytes;
                call.rx[side] += rx_bytes;
            }
            ScopedEventKind::Dispatched { call } => {
                let call = session.active(&mut self.calls, *call, index, tor)?;
                if call.dispatched {
                    return Err(COVERAGE);
                }
                call.dispatched = true;
                let host = self.hosts.get_mut(&listener()?.0).ok_or(COVERAGE)?;
                match call.operation.ok_or(COVERAGE)?.1 {
                    CallKind::OpenStream => host.streams_received += 1,
                    CallKind::Request => host.requests_received += 1,
                }
            }
            ScopedEventKind::Chunk { call, bytes } => {
                let call = session.active(&mut self.calls, *call, index, tor)?;
                if !call.dispatched || !matches!(call.operation, Some((_, CallKind::OpenStream))) {
                    return Err(COVERAGE);
                }
                call.chunks.push(*bytes);
                self.coverage.chunks += 1;
                caller.stream_chunks_received += 1;
                self.hosts
                    .get_mut(&listener()?.0)
                    .ok_or(COVERAGE)?
                    .stream_chunks_sent += 1;
            }
        }
        Ok(())
    }
}

impl Evidence {
    pub fn inspect(&self, rules: &Rules) -> Result<Coverage, Error> {
        if self.emitted == 0 || self.emitted != self.events.len() {
            return Err(COVERAGE.into());
        }
        let mut log = Ledger::default();
        rules.check_routes(&self.capture, &mut log.coverage.checks)?;
        for &host in self.telemetry.per_host.keys() {
            log.hosts.insert(host, HostNetworkTelemetry::default());
        }
        log.coverage.hosts = log.hosts.len();
        log.coverage.emitted = self.emitted;
        log.coverage.listeners = self.capture.listeners.len();
        log.coverage.rejected_lookups = rules.rejected_lookups;
        for event in &self.events {
            let i = usize::try_from(event.session)?;
            let window = rules.windows.get(i).ok_or(COVERAGE)?;
            let lookup = self.capture.lookups.get(i).ok_or(COVERAGE)?;
            log.observe(event, lookup, window).map_err(|reason| {
                format!(
                    "{reason}: {} session {i} event {}",
                    window.label(),
                    log.coverage.inspected
                )
            })?;
            log.coverage.inspected += 1;
        }
        if log.sessions.len() != rules.windows.len()
            || log.sessions.is_empty()
            || log.sessions.iter().any(|s| s.phase != Phase::Closed)
            || self.emitted != log.coverage.inspected
            || self.attempts.len() != log.coverage.requests
        {
            return Err(COVERAGE.into());
        }

        self.check_frames(&mut log, rules)?;
        log.coverage
            .checks
            .reconcile(self, !rules.editions.is_empty())?;
        self.reconcile(log)
    }

    fn check_frames(&self, log: &mut Ledger, rules: &Rules) -> Result<(), Error> {
        let mut frames = vec![Vec::new(); log.calls.len()];
        let mut digest = Sha256::new();
        for frame in &self.capture.frames {
            digest.update(frame.call.to_be_bytes());
            digest.update([frame.kind as u8]);
            digest.update((frame.bytes.len() as u64).to_be_bytes());
            digest.update(&frame.bytes);
            frames
                .get_mut(usize::try_from(frame.call)?)
                .ok_or(COVERAGE)?
                .push(frame);
        }
        log.coverage.digest = digest.finalize().into();
        let mut attempts = self.attempts.iter();
        let mut tickets = self.tickets.iter().enumerate();
        let mut bindings = BTreeSet::new();
        for (id, call) in log.calls.iter().enumerate() {
            let session = call.session;
            let window = &rules.windows[session];
            let lookup = &self.capture.lookups[session];
            let mut check = || -> Check {
                for frame in &frames[id] {
                    if frame.session != session as u64
                        || frame.circuit != log.sessions[session].circuit
                    {
                        return Err(ISOLATION);
                    }
                    rules.check_bytes(
                        window.server.scope,
                        &frame.bytes,
                        &mut log.coverage.checks,
                    )?;
                }
                match call.operation {
                    None => call.proofs(lookup, &frames[id], &mut tickets, &mut bindings),
                    Some((n, kind)) => {
                        let attempt = attempts.next().ok_or(COVERAGE)?;
                        if attempt.call_id != id as u64
                            || attempt.op != call.op
                            || attempt.kind != kind
                            || attempt.sim_time_ns != call.started_ns
                        {
                            return Err(COVERAGE);
                        }
                        if attempt.from_host != lookup.from
                            || attempt.to_host != lookup.resolved.as_ref().ok_or(COVERAGE)?.0
                            || attempt.transport != transport(window.server.scope)
                            || attempt.from_peer != lookup.client.peer_id
                            || attempt.to_peer != window.server.peer_id
                        {
                            return Err(ISOLATION);
                        }
                        call.application(&frames[id], attempt, window, n, &mut log.coverage)?;
                        if kind == CallKind::Request {
                            let caller = log.hosts.get_mut(&lookup.from).ok_or(COVERAGE)?;
                            if frames[id].len() == 1 {
                                caller.requests_failed += 1;
                            } else {
                                caller.requests_succeeded += 1;
                            }
                        }
                        Ok(())
                    }
                }
            };
            check().map_err(|reason| {
                format!("{reason}: {} session {session} call {id}", window.label())
            })?;
        }
        if tickets.next().is_some() || attempts.next().is_some() {
            return Err(COVERAGE.into());
        }
        Ok(())
    }

    fn reconcile(&self, mut log: Ledger) -> Result<Coverage, Error> {
        for (id, host) in log.hosts {
            let actual = &self.telemetry.per_host[&id];
            if host.tx_bytes != actual.tx_bytes
                || host.rx_bytes != actual.rx_bytes
                || host.per_operation != actual.per_operation
                || host.requests_sent != actual.requests_sent
                || host.requests_succeeded != actual.requests_succeeded
                || host.requests_failed != actual.requests_failed
                || host.requests_received != actual.requests_received
                || host.streams_opened != actual.streams_opened
                || actual.streams_open_failed != 0
                || host.streams_received != actual.streams_received
                || host.stream_chunks_sent != actual.stream_chunks_sent
                || host.stream_chunks_received != actual.stream_chunks_received
                || host.tor_circuits_opened != actual.tor_circuits_opened
                || host.tor_circuits_reused != actual.tor_circuits_reused
                || host.tor_circuits_closed != actual.tor_circuits_closed
            {
                return Err(format!("{COVERAGE}: host {id} telemetry").into());
            }
            log.coverage.sent += host.tx_bytes;
            log.coverage.received += host.rx_bytes;
            log.coverage.circuits += usize::try_from(host.tor_circuits_opened)?;
            log.coverage.circuit_reuses += usize::try_from(host.tor_circuits_reused)?;
        }
        Ok(log.coverage)
    }
}
