//! Call preparation, fault and timing decisions, wire delivery, and byte accounting.

use std::sync::Arc;

use collective_runtime::{CancellationToken, DurationNs};
use collective_transport::{
    Bytes, CallKind, OperationId, PeerContext, PeerHandler, TransportError, TransportKind,
};

use crate::host::{HostId, HostState};
use crate::trace::TraceEventKind;

use super::fault::{FaultCallContext, FaultDecision, SimFaultAction};
use super::profile::{
    DropRate, NetworkProfile, ResolvedPath, TorCircuitProfile, direct_leg_jitter_bounds,
    direct_one_way_base_delays, resolve_path, sample_quantized_jitter, tor_leg_jitter_bounds,
    tor_one_way_base_delays,
};
use super::queue::{HostLinkQueues, RxProgress, WireDelivery, deliver_wire_frame};
use super::scoped::Destination;
use super::telemetry::CallAccounting;
use super::tor::TorCircuit;
use super::transfer::{
    ActiveRx, ActiveTransfer, PreparedCall, RxByteGuard, RxSlotGuard, TransferLease, TransferPhase,
    TransferPhaseGuard, TransferRegistrationGuard,
};
use super::{OutboundWireCounter, ScopedEventKind, SimNetwork};

impl PreparedCall {
    pub(super) fn context(&self) -> PeerContext {
        if let Some(link) = &self.connection {
            return link.context().child();
        }
        PeerContext::new(self.transport_kind, self.target_host_cancel.child_token())
            .with_source(Some(self.from_peer.clone()))
    }
}

impl SimNetwork {
    pub(super) fn prepare_call(
        self: &Arc<Self>,
        from_host: HostId,
        expected_boot_generation: u64,
        destination: Destination<'_>,
        op: OperationId,
        kind: Option<CallKind>,
        accounting: CallAccounting,
    ) -> Result<PreparedCall, TransportError> {
        let mut state = self.state.lock().expect("sim network lock poisoned");

        let caller_state = {
            let Some(caller) = state.hosts.get(&from_host) else {
                return Err(TransportError::Cancelled);
            };
            if caller.boot_generation != expected_boot_generation
                || matches!(caller.state, HostState::Stopped | HostState::Departed)
            {
                return Err(TransportError::Cancelled);
            }
            caller.state
        };

        if caller_state == HostState::Sleeping {
            return Err(TransportError::Unreachable);
        }

        // Acquire outbound concurrency permit if configured on caller host.
        let outbound_permit = {
            let caller = state
                .hosts
                .get(&from_host)
                .expect("validated caller must exist");
            match &caller.outbound_sem {
                Some(sem) => match Arc::clone(sem).try_acquire_owned() {
                    Ok(permit) => Some(permit),
                    Err(_) => return Err(TransportError::Overloaded),
                },
                None => None,
            }
        };

        let (to_host, connection) = match destination {
            Destination::Peer(peer) => (
                *state
                    .peer_to_host
                    .get(peer)
                    .ok_or(TransportError::Unreachable)?,
                None,
            ),
            Destination::Channel(link) => (link.host(), Some(link)),
        };

        let (
            from_peer,
            caller_profile,
            caller_queues,
            to_peer,
            target_state,
            target_reachability,
            target_profile,
            target_max_request_bytes,
            target_queues,
            target_inbound_sem,
            target_host_cancel,
        ) = {
            let caller = state
                .hosts
                .get(&from_host)
                .expect("validated caller must exist");
            let Some(target) = state.hosts.get(&to_host) else {
                return Err(TransportError::Unreachable);
            };
            (
                caller.peer_id.clone(),
                caller.profile,
                caller.queues.clone(),
                target.peer_id.clone(),
                target.state,
                target.reachability,
                target.profile,
                target.max_request_bytes,
                target.queues.clone(),
                target.inbound_sem.clone(),
                target.host_cancel.clone(),
            )
        };

        // Sleeping, stopped, or permanently departed hosts fail dials
        // immediately with Unreachable (ADR 0005).
        if target_state != HostState::Running {
            return Err(TransportError::Unreachable);
        }

        let required = connection.map(|link| link.kind());
        let Some(path) = resolve_path(
            &caller_profile,
            &target_profile,
            target_reachability,
            required,
        ) else {
            return Err(TransportError::Unreachable);
        };

        // Forward partition check (one-way or symmetric).
        if state.partitions.contains(&(from_host, to_host)) {
            return Err(TransportError::Unreachable);
        }

        let call_id = state.next_call_id;
        state.next_call_id = state
            .next_call_id
            .checked_add(1)
            .expect("sim network call id counter exhausted");

        let transfer_id = state.next_transfer_id;
        state.next_transfer_id = state
            .next_transfer_id
            .checked_add(1)
            .expect("sim network transfer id counter exhausted");

        let transport_kind = match path {
            ResolvedPath::Direct if connection.is_some() => TransportKind::DirectTcp,
            ResolvedPath::Direct => TransportKind::Sim,
            ResolvedPath::Tor => TransportKind::Tor,
        };
        // Only the original caller's counter excludes a request from edit
        // accounting. Neither session observations nor a meter change that.
        let counter_scoped = accounting.counter.is_some();
        let (from_peer, to_peer, wire_counter, responder_counter) = if let Some(link) = connection {
            let (client, server) = link.peers();
            self.observe(
                link.id,
                ScopedEventKind::Transfer {
                    call: call_id,
                    transport: transport_kind,
                    op: op.clone(),
                    kind,
                },
            );
            (
                client.clone(),
                server.clone(),
                Some(OutboundWireCounter::observed(
                    self, link.id, call_id, from_host,
                )),
                Some(OutboundWireCounter::observed(
                    self, link.id, call_id, to_host,
                )),
            )
        } else if let Some(meter) = accounting.meter {
            let (outbound, inbound) =
                meter.bind(self, call_id, from_host, to_host, accounting.counter);
            (from_peer, to_peer, Some(outbound), Some(inbound))
        } else {
            (from_peer, to_peer, accounting.counter, None)
        };
        let disconnect = CancellationToken::new();
        let lease = TransferLease::new(
            op,
            outbound_permit,
            wire_counter,
            responder_counter,
            counter_scoped,
        );
        state.active_transfers.insert(
            transfer_id,
            ActiveTransfer {
                from: from_host,
                to: to_host,
                session: connection.map(|link| link.id),
                phase: TransferPhase::Idle,
                tor_circuit_id: None,
                disconnect: disconnect.clone(),
                lease: lease.clone(),
            },
        );

        Ok(PreparedCall {
            call_id,
            transfer_id,
            from_host,
            to_host,
            from_peer,
            to_peer,
            connection: connection.cloned(),
            path,
            transport_kind,
            caller_profile,
            target_profile,
            target_max_request_bytes,
            caller_queues,
            target_queues,
            target_inbound_sem,
            target_host_cancel,
            transfer_guard: TransferRegistrationGuard::new(
                Arc::clone(self),
                transfer_id,
                lease.clone(),
            ),
            disconnect,
            lease,
        })
    }

    pub(super) fn evaluate_fault(
        &self,
        prepared: &PreparedCall,
        op: &OperationId,
        kind: CallKind,
        payload: &Bytes,
    ) -> Option<SimFaultAction> {
        let hooks = {
            let state = self.state.lock().expect("sim network lock poisoned");
            state.faults.snapshot_hooks()
        };

        if !hooks.is_empty() {
            let ctx = FaultCallContext {
                call_id: prepared.call_id,
                sim_time_ns: self.scheduler.now().as_nanos(),
                from_host: prepared.from_host,
                to_host: prepared.to_host,
                from_peer: prepared.from_peer.clone(),
                to_peer: prepared.to_peer.clone(),
                op: op.clone(),
                kind,
                transport: prepared.transport_kind,
                payload: payload.clone(),
            };
            for hook in hooks {
                if let FaultDecision::Inject(action) = hook.on_call(&ctx) {
                    self.core.record_trace(
                        Some(prepared.from_host),
                        TraceEventKind::NetFaultInjected,
                        format!(
                            "call={} to={} op={} fault={}",
                            prepared.call_id,
                            prepared.to_host,
                            op,
                            action.tag()
                        ),
                    );
                    return Some(action);
                }
            }
        }

        let rule_fault = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            state
                .faults
                .take_rule_fault(prepared.from_host, prepared.to_host, op)
        };
        if let Some(action) = &rule_fault {
            self.core.record_trace(
                Some(prepared.from_host),
                TraceEventKind::NetFaultInjected,
                format!(
                    "call={} to={} op={} fault={}",
                    prepared.call_id,
                    prepared.to_host,
                    op,
                    action.tag()
                ),
            );
        }
        rule_fault
    }

    fn sample_leg_delay(
        &self,
        path: ResolvedPath,
        caller_profile: &NetworkProfile,
        target_profile: &NetworkProfile,
        is_forward: bool,
    ) -> DurationNs {
        let (base, max_jitter, quantum) = match path {
            ResolvedPath::Direct => {
                let a = caller_profile.access_link();
                let b = target_profile.access_link();
                let (fwd, ret) = direct_one_way_base_delays(a, b);
                let (max_j, q) = direct_leg_jitter_bounds(a, b);
                (if is_forward { fwd } else { ret }, max_j, q)
            }
            ResolvedPath::Tor => {
                let a = caller_profile
                    .tor_circuit()
                    .unwrap_or_else(TorCircuitProfile::standard);
                let b = target_profile
                    .tor_circuit()
                    .unwrap_or_else(TorCircuitProfile::standard);
                let (fwd, ret) = tor_one_way_base_delays(a, b);
                let (max_j, q) = tor_leg_jitter_bounds(a, b);
                (if is_forward { fwd } else { ret }, max_j, q)
            }
        };

        if max_jitter.is_zero() {
            return base;
        }
        let jitter = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            sample_quantized_jitter(max_jitter, quantum, &mut state.jitter_rng)
        };
        base.saturating_add(jitter)
    }

    fn sample_drop(
        &self,
        path: ResolvedPath,
        caller_profile: &NetworkProfile,
        target_profile: &NetworkProfile,
        mid_stream: bool,
    ) -> bool {
        let a_link = caller_profile.access_link();
        let b_link = target_profile.access_link();
        let mut rates: [DropRate; 4] = [
            if mid_stream {
                a_link.mid_stream_drop_rate
            } else {
                a_link.drop_rate
            },
            if mid_stream {
                b_link.mid_stream_drop_rate
            } else {
                b_link.drop_rate
            },
            DropRate::ZERO,
            DropRate::ZERO,
        ];
        if path == ResolvedPath::Tor {
            if let Some(a_tor) = caller_profile.tor_circuit() {
                rates[2] = if mid_stream {
                    a_tor.mid_stream_drop_rate
                } else {
                    a_tor.drop_rate
                };
            }
            if let Some(b_tor) = target_profile.tor_circuit() {
                rates[3] = if mid_stream {
                    b_tor.mid_stream_drop_rate
                } else {
                    b_tor.drop_rate
                };
            }
        }
        if rates.iter().all(|r| r.is_zero()) {
            return false;
        }

        let mut state = self.state.lock().expect("sim network lock poisoned");
        for rate in rates {
            if rate.sample(&mut state.drop_rng) {
                return true;
            }
        }
        false
    }

    pub(super) fn lookup_target_handler(
        &self,
        call: &PreparedCall,
    ) -> Result<Arc<dyn PeerHandler>, TransportError> {
        if let Some(connection) = &call.connection {
            return Ok(connection.handler(call.call_id));
        }
        let state = self.state.lock().expect("sim network lock poisoned");
        let Some(target) = state.hosts.get(&call.to_host) else {
            return Err(TransportError::Unreachable);
        };
        if target.state != HostState::Running {
            return Err(TransportError::Unreachable);
        }
        target.handler.clone().ok_or(TransportError::Unreachable)
    }

    pub(super) fn check_return_path_live(
        &self,
        from_host: HostId,
        to_host: HostId,
    ) -> Result<(), TransportError> {
        let state = self.state.lock().expect("sim network lock poisoned");
        let target_running = state
            .hosts
            .get(&to_host)
            .is_some_and(|h| h.state == HostState::Running);
        if !target_running {
            return Err(TransportError::Unreachable);
        }
        if state.partitions.contains(&(to_host, from_host)) {
            return Err(TransportError::Unreachable);
        }
        Ok(())
    }

    fn begin_rx_bytes(
        self: &Arc<Self>,
        host_id: HostId,
        op: OperationId,
        progress: RxProgress,
        counter: Option<OutboundWireCounter>,
        counter_scoped: bool,
    ) -> RxByteGuard {
        let rx_id = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let id = state.next_rx_id;
            state.next_rx_id = state
                .next_rx_id
                .checked_add(1)
                .expect("sim network rx tracker id exhausted");
            if let Some(host) = state.hosts.get_mut(&host_id) {
                host.active_rx.insert(
                    id,
                    ActiveRx {
                        op,
                        progress,
                        counter,
                        counter_scoped,
                    },
                );
            }
            id
        };
        RxByteGuard::new(Arc::clone(self), host_id, rx_id)
    }

    pub(super) fn finish_rx_bytes(&self, host_id: HostId, rx_id: u64, completed_full: bool) {
        let now = self.scheduler.now();
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if let Some(host) = state.hosts.get_mut(&host_id)
            && let Some(active) = host.active_rx.remove(&rx_id)
        {
            let bytes = if completed_full {
                active.progress.total_bytes
            } else {
                active.progress.bytes_at(now)
            };
            host.telemetry.rx_bytes = host.telemetry.rx_bytes.saturating_add(bytes);
            if bytes > 0 {
                if !active.counter_scoped {
                    let entry = host.unscoped_rx_by_op.entry(active.op.clone()).or_insert(0);
                    *entry = entry.saturating_add(bytes);
                }
                host.telemetry
                    .per_operation
                    .entry(active.op)
                    .or_default()
                    .add_rx(bytes);
            }
            if let Some(counter) = active.counter {
                counter.add_rx(bytes);
            }
        }
    }

    pub(super) fn drop_connection(
        &self,
        transfer_id: u64,
        circuit: Option<&Arc<TorCircuit>>,
        reason: &'static str,
    ) {
        let session = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let Some(transfer) = state.active_transfers.get(&transfer_id) else {
                return;
            };
            let (from, session) = (transfer.from, transfer.session);
            if let Some(host) = state.hosts.get_mut(&from) {
                host.telemetry.network_drops = host.telemetry.network_drops.saturating_add(1);
            }
            session
        };
        if let Some(circuit) = circuit {
            self.collapse_tor_circuit(circuit, reason);
        }
        if let Some(id) = session {
            self.end_session(id);
        }
    }

    pub(super) fn record_request_sent(&self, from_host: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&from_host) {
            host.telemetry.requests_sent = host.telemetry.requests_sent.saturating_add(1);
        }
    }

    pub(super) fn record_request_received(&self, to_host: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&to_host) {
            host.telemetry.requests_received = host.telemetry.requests_received.saturating_add(1);
        }
    }

    pub(super) fn record_request_completed(
        &self,
        from_host: HostId,
        call_id: Option<u64>,
        result: Result<usize, TransportError>,
    ) {
        let call_tag = match call_id {
            Some(id) => format!("call={id}"),
            None => "call=none".to_string(),
        };
        let detail = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            if let Some(host) = state.hosts.get_mut(&from_host) {
                match result {
                    Ok(bytes) => {
                        host.telemetry.requests_succeeded =
                            host.telemetry.requests_succeeded.saturating_add(1);
                        format!("{call_tag} outcome=ok resp_bytes={bytes}")
                    }
                    Err(err) => {
                        host.telemetry.requests_failed =
                            host.telemetry.requests_failed.saturating_add(1);
                        host.telemetry.record_error(err);
                        format!("{call_tag} outcome=err error={err:?}")
                    }
                }
            } else {
                match result {
                    Ok(bytes) => format!("{call_tag} outcome=ok resp_bytes={bytes}"),
                    Err(err) => format!("{call_tag} outcome=err error={err:?}"),
                }
            }
        };
        self.core
            .record_trace(Some(from_host), TraceEventKind::NetRequestCompleted, detail);
    }

    pub(super) fn record_stream_open_result(
        &self,
        from_host: HostId,
        result: Result<(), TransportError>,
    ) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&from_host) {
            match result {
                Ok(()) => {
                    host.telemetry.streams_opened = host.telemetry.streams_opened.saturating_add(1);
                }
                Err(err) => {
                    host.telemetry.streams_open_failed =
                        host.telemetry.streams_open_failed.saturating_add(1);
                    host.telemetry.record_error(err);
                }
            }
        }
    }

    pub(super) fn record_stream_received(&self, to_host: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&to_host) {
            host.telemetry.streams_received = host.telemetry.streams_received.saturating_add(1);
        }
    }

    pub(super) fn record_stream_chunk_stats(&self, from_host: HostId, to_host: HostId) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(target) = state.hosts.get_mut(&to_host) {
            target.telemetry.stream_chunks_sent =
                target.telemetry.stream_chunks_sent.saturating_add(1);
        }
        if let Some(caller) = state.hosts.get_mut(&from_host) {
            caller.telemetry.stream_chunks_received =
                caller.telemetry.stream_chunks_received.saturating_add(1);
        }
    }

    pub(super) fn record_stream_error(&self, from_host: HostId, err: TransportError) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        if let Some(host) = state.hosts.get_mut(&from_host) {
            host.telemetry.record_error(err);
        }
    }

    pub(super) async fn deliver_forward_leg(
        self: &Arc<Self>,
        prepared: &PreparedCall,
        circuit: Option<&Arc<TorCircuit>>,
        bytes: u64,
        allow_drop: bool,
    ) -> Result<(), TransportError> {
        let _phase =
            TransferPhaseGuard::enter(self, prepared.transfer_id, TransferPhase::Forward, circuit)?;

        let delay = self.sample_leg_delay(
            prepared.path,
            &prepared.caller_profile,
            &prepared.target_profile,
            true,
        );
        let dropped = allow_drop
            && self.sample_drop(
                prepared.path,
                &prepared.caller_profile,
                &prepared.target_profile,
                false,
            );

        let rx_slot = if !dropped && bytes > 0 {
            let slot = prepared.lease.alloc_rx_slot();
            Some(RxSlotGuard::new(prepared.lease.clone(), slot))
        } else {
            None
        };
        let on_rx_started = rx_slot.as_ref().map(|slot_guard| {
            let net = Arc::clone(self);
            let to_host = prepared.to_host;
            let lease = prepared.lease.clone();
            let slot = slot_guard.slot;
            let op = lease.op().clone();
            Box::new(move |progress: RxProgress| {
                if lease.is_disconnected() {
                    return;
                }
                let guard = net.begin_rx_bytes(
                    to_host,
                    op,
                    progress,
                    lease.responder_wire_counter(),
                    lease.counter_scoped(),
                );
                lease.store_rx_guard(slot, guard);
            }) as Box<dyn FnOnce(RxProgress) + Send + 'static>
        });

        let delivery = WireDelivery {
            scheduler: self.scheduler.clone(),
            bytes,
            sender_uplink: Arc::clone(&prepared.caller_queues.uplink),
            sender_uplink_bps: prepared.caller_profile.access_link().uplink_bps,
            sender_tx_counter: prepared.lease.outbound_wire_counter(),
            sender_op: Some(prepared.lease.op().clone()),
            sender_counter_scoped: prepared.lease.counter_scoped(),
            receiver_downlink: Arc::clone(&prepared.target_queues.downlink),
            receiver_downlink_bps: prepared.target_profile.access_link().downlink_bps,
            tor_circuit_queue: circuit.map(|c| c.fwd_queue()),
            one_way_delay: delay,
            disconnect: &prepared.disconnect,
            cancel_tracker: prepared.lease.cancel_tracker(),
            on_rx_started,
        };
        deliver_wire_frame(delivery).await?;

        if circuit.is_some_and(|c| c.is_closed()) {
            return Err(TransportError::Unreachable);
        }

        if dropped {
            self.drop_connection(prepared.transfer_id, circuit, "dropped");
            return Err(TransportError::Unreachable);
        }

        if let Some(slot_guard) = rx_slot {
            slot_guard.finish();
        }
        if let Some(c) = circuit {
            c.touch_activity(self.scheduler.now());
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn deliver_return_leg(
        self: &Arc<Self>,
        transfer_id: u64,
        from_host: HostId,
        to_host: HostId,
        path: ResolvedPath,
        caller_profile: &NetworkProfile,
        target_profile: &NetworkProfile,
        caller_queues: &HostLinkQueues,
        target_queues: &HostLinkQueues,
        circuit: Option<&Arc<TorCircuit>>,
        disconnect: &CancellationToken,
        lease: &TransferLease,
        bytes: u64,
        mid_stream: bool,
        allow_drop: bool,
    ) -> Result<(), TransportError> {
        let _phase = TransferPhaseGuard::enter(self, transfer_id, TransferPhase::Return, circuit)?;

        let delay = self.sample_leg_delay(path, caller_profile, target_profile, false);
        let dropped =
            allow_drop && self.sample_drop(path, caller_profile, target_profile, mid_stream);

        let rx_slot = if !dropped && bytes > 0 {
            let slot = lease.alloc_rx_slot();
            Some(RxSlotGuard::new(lease.clone(), slot))
        } else {
            None
        };
        let on_rx_started = rx_slot.as_ref().map(|slot_guard| {
            let net = Arc::clone(self);
            let lease_clone = lease.clone();
            let slot = slot_guard.slot;
            let op = lease_clone.op().clone();
            Box::new(move |progress: RxProgress| {
                if lease_clone.is_disconnected() {
                    return;
                }
                let guard = net.begin_rx_bytes(
                    from_host,
                    op,
                    progress,
                    lease_clone.outbound_wire_counter(),
                    lease_clone.counter_scoped(),
                );
                lease_clone.store_rx_guard(slot, guard);
            }) as Box<dyn FnOnce(RxProgress) + Send + 'static>
        });

        let delivery = WireDelivery {
            scheduler: self.scheduler.clone(),
            bytes,
            sender_uplink: Arc::clone(&target_queues.uplink),
            sender_uplink_bps: target_profile.access_link().uplink_bps,
            sender_tx_counter: lease.responder_wire_counter(),
            sender_op: Some(lease.op().clone()),
            sender_counter_scoped: lease.counter_scoped(),
            receiver_downlink: Arc::clone(&caller_queues.downlink),
            receiver_downlink_bps: caller_profile.access_link().downlink_bps,
            tor_circuit_queue: circuit.map(|c| c.rev_queue()),
            one_way_delay: delay,
            disconnect,
            cancel_tracker: lease.cancel_tracker(),
            on_rx_started,
        };
        deliver_wire_frame(delivery).await?;

        self.check_return_path_live(from_host, to_host)?;
        if circuit.is_some_and(|c| c.is_closed()) {
            return Err(TransportError::Unreachable);
        }

        if dropped {
            self.drop_connection(transfer_id, circuit, "collapsed");
            return Err(TransportError::Unreachable);
        }

        if let Some(slot_guard) = rx_slot {
            slot_guard.finish();
        }
        if let Some(c) = circuit {
            c.touch_activity(self.scheduler.now());
        }
        Ok(())
    }
}
