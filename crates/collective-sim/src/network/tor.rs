//! Simulated 6-hop Tor circuit setup, reuse, expiry, rotation, and collapse.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_runtime::{DurationNs, Either, InstantNs, select_biased};
use collective_transport::TransportError;

use crate::executor::EventId;
use crate::host::{HostId, HostState};
use crate::trace::TraceEventKind;

use super::profile::{
    ResolvedPath, TorCircuitProfile, effective_tor_circuit_bps, sample_quantized_jitter,
    tor_setup_bounds,
};
use super::queue::LinkQueue;
use super::transfer::{PreparedCall, TransferPhase, TransferPhaseGuard};
use super::{CircuitAction, ScopedEventKind, SimNetwork, SimNetworkState};

/// Only address-only traffic shares a slot by host pair. A scoped circuit
/// belongs to one channel from the instant setup starts, before either
/// endpoint has proved an identity.
pub(super) type CircuitKey = (HostId, HostId, Option<u64>);

enum TorCircuitStatus {
    Building {
        event_id: Option<EventId>,
        waiters: BTreeMap<u64, Waker>,
        next_waiter_id: u64,
    },
    Ready,
    /// Gracefully retired from the pool due to `max_lifetime` rotation while
    /// existing active users finish draining. Distinct from `Closed` (collapse).
    Retired,
    Closed,
}

struct TorCircuitInner {
    status: TorCircuitStatus,
    established_at: Option<InstantNs>,
    last_activity_at: InstantNs,
    active_users: usize,
    close_recorded: bool,
}

pub(super) struct TorCircuit {
    pub(super) id: u64,
    from: HostId,
    to: HostId,
    session: Option<u64>,
    circuit_bps: u64,
    idle_expiry: DurationNs,
    max_lifetime: Option<DurationNs>,
    setup_delay_ns: u64,
    fwd_queue: Arc<LinkQueue>,
    rev_queue: Arc<LinkQueue>,
    inner: Mutex<TorCircuitInner>,
}

impl TorCircuit {
    fn key(&self) -> CircuitKey {
        (self.from, self.to, self.session)
    }

    fn observe(&self, network: &SimNetwork, action: CircuitAction) {
        if let Some(session) = self.session {
            network.observe(
                session,
                ScopedEventKind::Circuit {
                    circuit: self.id,
                    action,
                },
            );
        }
    }

    fn expired(&self, inner: &TorCircuitInner, now: InstantNs) -> Option<&'static str> {
        if inner.active_users == 0
            && now.saturating_duration_since(inner.last_activity_at) >= self.idle_expiry
        {
            Some("idle_expired")
        } else if self.max_lifetime.is_some_and(|limit| {
            inner
                .established_at
                .is_some_and(|at| now.saturating_duration_since(at) >= limit)
        }) {
            Some("rotated")
        } else {
            None
        }
    }

    pub(super) fn is_closed(&self) -> bool {
        self.inner
            .lock()
            .is_ok_and(|inner| matches!(inner.status, TorCircuitStatus::Closed))
    }

    pub(super) fn should_close_on_one_way_partition(&self) -> bool {
        let inner = self.inner.lock().expect("tor circuit lock poisoned");
        matches!(inner.status, TorCircuitStatus::Building { .. }) || inner.active_users == 0
    }

    pub(super) fn touch_activity(&self, now: InstantNs) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.last_activity_at = now;
        }
    }

    pub(super) fn fwd_queue(&self) -> (Arc<LinkQueue>, u64) {
        (Arc::clone(&self.fwd_queue), self.circuit_bps)
    }

    pub(super) fn rev_queue(&self) -> (Arc<LinkQueue>, u64) {
        (Arc::clone(&self.rev_queue), self.circuit_bps)
    }
}

pub(super) struct CircuitUseGuard {
    network: Arc<SimNetwork>,
    circuit: Arc<TorCircuit>,
    active: bool,
}

impl CircuitUseGuard {
    fn new(network: Arc<SimNetwork>, circuit: Arc<TorCircuit>) -> Self {
        Self {
            network,
            circuit,
            active: true,
        }
    }
}

impl Drop for CircuitUseGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        self.network.release_tor_circuit_use(&self.circuit);
    }
}

enum TorCircuitAcquire {
    Ready(Arc<TorCircuit>, CircuitUseGuard),
    Building(Arc<TorCircuit>, CircuitUseGuard),
}

struct WaitTorCircuitFuture {
    circuit: Arc<TorCircuit>,
    waiter_id: Option<u64>,
}

impl Future for WaitTorCircuitFuture {
    type Output = Result<(), TransportError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let (poll_res, displaced_waker) = {
            let mut inner = this
                .circuit
                .inner
                .lock()
                .expect("tor circuit lock poisoned");
            match &mut inner.status {
                TorCircuitStatus::Ready | TorCircuitStatus::Retired => {
                    this.waiter_id = None;
                    (Poll::Ready(Ok(())), None)
                }
                TorCircuitStatus::Closed => {
                    this.waiter_id = None;
                    (Poll::Ready(Err(TransportError::Unreachable)), None)
                }
                TorCircuitStatus::Building {
                    waiters,
                    next_waiter_id,
                    ..
                } => {
                    if let Some(id) = this.waiter_id {
                        let old = waiters.insert(id, cx.waker().clone());
                        (Poll::Pending, old)
                    } else {
                        let id = *next_waiter_id;
                        *next_waiter_id = next_waiter_id
                            .checked_add(1)
                            .expect("tor circuit waiter counter exhausted");
                        waiters.insert(id, cx.waker().clone());
                        this.waiter_id = Some(id);
                        (Poll::Pending, None)
                    }
                }
            }
        };
        drop(displaced_waker);
        poll_res
    }
}

impl Drop for WaitTorCircuitFuture {
    fn drop(&mut self) {
        let Some(waiter_id) = self.waiter_id.take() else {
            return;
        };
        let removed = {
            let Ok(mut inner) = self.circuit.inner.lock() else {
                return;
            };
            if let TorCircuitStatus::Building { waiters, .. } = &mut inner.status {
                waiters.remove(&waiter_id)
            } else {
                None
            }
        };
        drop(removed);
    }
}

impl SimNetwork {
    pub(crate) fn active_tor_circuit_count(&self) -> usize {
        self.state
            .lock()
            .expect("sim network lock poisoned")
            .tor_circuits
            .len()
    }

    pub(crate) fn has_active_tor_circuit(&self, from: HostId, to: HostId) -> bool {
        let state = self.state.lock().expect("sim network lock poisoned");
        let now = self.scheduler.now();
        state
            .tor_circuits
            .range((from, to, None)..=(from, to, Some(u64::MAX)))
            .any(|(_, circuit)| {
                let inner = circuit.inner.lock().expect("tor circuit lock poisoned");
                match inner.status {
                    TorCircuitStatus::Closed | TorCircuitStatus::Retired => false,
                    TorCircuitStatus::Building { .. } => true,
                    TorCircuitStatus::Ready => circuit.expired(&inner, now).is_none(),
                }
            })
    }

    pub(super) fn close_circuit_locked(
        &self,
        state: &mut SimNetworkState,
        circuit: &Arc<TorCircuit>,
        reason: &'static str,
        cancelled_events: &mut Vec<EventId>,
        wake_waiters: &mut Vec<Waker>,
    ) {
        let should_record_close = {
            let mut inner = circuit.inner.lock().expect("tor circuit lock poisoned");
            let record = inner.established_at.is_some() && !inner.close_recorded;
            if record {
                inner.close_recorded = true;
            }
            match core::mem::replace(&mut inner.status, TorCircuitStatus::Closed) {
                TorCircuitStatus::Building {
                    mut event_id,
                    waiters,
                    ..
                } => {
                    if let Some(id) = event_id.take() {
                        cancelled_events.push(id);
                    }
                    wake_waiters.extend(waiters.into_values());
                }
                TorCircuitStatus::Ready | TorCircuitStatus::Retired | TorCircuitStatus::Closed => {}
            }
            record
        };

        circuit.observe(self, CircuitAction::Closed);
        if should_record_close {
            if let Some(host) = state.hosts.get_mut(&circuit.from) {
                host.telemetry.tor_circuits_closed =
                    host.telemetry.tor_circuits_closed.saturating_add(1);
            }
            self.core.record_trace(
                Some(circuit.from),
                TraceEventKind::NetTorCircuitClosed,
                format!("circuit={} to={} reason={reason}", circuit.id, circuit.to),
            );
        }
    }

    pub(super) fn retire_circuit_locked(
        &self,
        state: &mut SimNetworkState,
        circuit: &Arc<TorCircuit>,
        reason: &'static str,
    ) {
        let should_record_close = {
            let mut inner = circuit.inner.lock().expect("tor circuit lock poisoned");
            if matches!(inner.status, TorCircuitStatus::Ready) {
                inner.status = TorCircuitStatus::Retired;
            }
            let record = inner.established_at.is_some() && !inner.close_recorded;
            if record {
                inner.close_recorded = true;
            }
            record
        };

        if should_record_close {
            if let Some(host) = state.hosts.get_mut(&circuit.from) {
                host.telemetry.tor_circuits_closed =
                    host.telemetry.tor_circuits_closed.saturating_add(1);
            }
            self.core.record_trace(
                Some(circuit.from),
                TraceEventKind::NetTorCircuitClosed,
                format!("circuit={} to={} reason={reason}", circuit.id, circuit.to),
            );
        }
    }

    /// Hard-collapse `circuit`, removing it from the pool (if still active),
    /// marking it [`TorCircuitStatus::Closed`], and eagerly disconnecting every
    /// active transfer bound to this circuit generation with
    /// [`TransportError::Unreachable`].
    pub(super) fn collapse_tor_circuit(&self, circuit: &Arc<TorCircuit>, reason: &'static str) {
        let (disconnected, cancelled_events, wake_waiters) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let mut cancelled_events = Vec::new();
            let mut wake_waiters = Vec::new();
            if state
                .tor_circuits
                .get(&circuit.key())
                .is_some_and(|c| c.id == circuit.id)
            {
                state.tor_circuits.remove(&circuit.key());
            }
            self.close_circuit_locked(
                &mut state,
                circuit,
                reason,
                &mut cancelled_events,
                &mut wake_waiters,
            );
            let disconnected = Self::take_matching_transfers_locked(&mut state, |t| {
                t.tor_circuit_id == Some(circuit.id)
            });
            (disconnected, cancelled_events, wake_waiters)
        };

        for event_id in cancelled_events {
            let _ = self.scheduler.cancel_event(event_id);
        }
        for waker in wake_waiters {
            waker.wake();
        }
        Self::disconnect_transfers_outside_lock(disconnected);
    }

    fn release_tor_circuit_use(&self, circuit: &Arc<TorCircuit>) {
        let now = self.scheduler.now();
        let (cancelled_event, wake_waiters) = {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            let Ok(mut inner) = circuit.inner.lock() else {
                return;
            };
            inner.active_users = inner.active_users.saturating_sub(1);
            inner.last_activity_at = now;

            if inner.active_users == 0 && matches!(inner.status, TorCircuitStatus::Building { .. })
            {
                let mut cancelled_event = None;
                let mut wake_waiters = Vec::new();
                if let TorCircuitStatus::Building {
                    mut event_id,
                    waiters,
                    ..
                } = core::mem::replace(&mut inner.status, TorCircuitStatus::Closed)
                {
                    cancelled_event = event_id.take();
                    wake_waiters.extend(waiters.into_values());
                }
                if state
                    .tor_circuits
                    .get(&circuit.key())
                    .is_some_and(|c| c.id == circuit.id)
                {
                    state.tor_circuits.remove(&circuit.key());
                    circuit.observe(self, CircuitAction::Closed);
                }
                (cancelled_event, wake_waiters)
            } else {
                (None, Vec::new())
            }
        };

        if let Some(event_id) = cancelled_event {
            let _ = self.scheduler.cancel_event(event_id);
        }
        for waker in wake_waiters {
            waker.wake();
        }
    }

    fn acquire_tor_circuit(
        self: &Arc<Self>,
        key: CircuitKey,
        allow_build: bool,
        caller_tor: TorCircuitProfile,
        target_tor: TorCircuitProfile,
    ) -> Result<TorCircuitAcquire, TransportError> {
        let (from, to, session) = key;
        let now = self.scheduler.now();
        let (outcome, cancelled_events, wake_waiters) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let mut cancelled_events = Vec::new();
            let mut wake_waiters = Vec::new();

            if let Some(existing) = state.tor_circuits.get(&key).cloned() {
                enum Check {
                    ReuseReady,
                    JoinBuilding,
                    Remove(&'static str),
                    DropClosed,
                }
                let check = {
                    let mut inner = existing.inner.lock().expect("tor circuit lock poisoned");
                    match inner.status {
                        TorCircuitStatus::Closed | TorCircuitStatus::Retired => Check::DropClosed,
                        TorCircuitStatus::Building { .. } => {
                            inner.active_users = inner.active_users.saturating_add(1);
                            inner.last_activity_at = now;
                            Check::JoinBuilding
                        }
                        TorCircuitStatus::Ready => {
                            if let Some(reason) = existing.expired(&inner, now) {
                                Check::Remove(reason)
                            } else {
                                inner.active_users = inner.active_users.saturating_add(1);
                                inner.last_activity_at = now;
                                Check::ReuseReady
                            }
                        }
                    }
                };

                match check {
                    Check::ReuseReady => {
                        existing.observe(self, CircuitAction::Reused);
                        if let Some(h) = state.hosts.get_mut(&from) {
                            h.telemetry.tor_circuits_reused =
                                h.telemetry.tor_circuits_reused.saturating_add(1);
                        }
                        self.core.record_trace(
                            Some(from),
                            TraceEventKind::NetTorCircuitReused,
                            format!("circuit={} to={to}", existing.id),
                        );
                        let guard = CircuitUseGuard::new(Arc::clone(self), Arc::clone(&existing));
                        return Ok(TorCircuitAcquire::Ready(existing, guard));
                    }
                    Check::JoinBuilding => {
                        if let Some(h) = state.hosts.get_mut(&from) {
                            h.telemetry.tor_circuits_reused =
                                h.telemetry.tor_circuits_reused.saturating_add(1);
                        }
                        self.core.record_trace(
                            Some(from),
                            TraceEventKind::NetTorCircuitReused,
                            format!("circuit={} to={to} coalesced=true", existing.id),
                        );
                        let guard = CircuitUseGuard::new(Arc::clone(self), Arc::clone(&existing));
                        return Ok(TorCircuitAcquire::Building(existing, guard));
                    }
                    Check::Remove(reason) => {
                        if !allow_build {
                            return Err(TransportError::Unreachable);
                        }
                        state.tor_circuits.remove(&key);
                        // If no active users remain, close the circuit fully.
                        // If active users remain on a rotating circuit, retire
                        // it gracefully so draining streams continue cleanly
                        // without triggering collapse.
                        let active_users = existing
                            .inner
                            .lock()
                            .expect("tor circuit lock poisoned")
                            .active_users;
                        if active_users == 0 {
                            self.close_circuit_locked(
                                &mut state,
                                &existing,
                                reason,
                                &mut cancelled_events,
                                &mut wake_waiters,
                            );
                        } else {
                            self.retire_circuit_locked(&mut state, &existing, reason);
                        }
                    }
                    Check::DropClosed => {
                        state.tor_circuits.remove(&key);
                    }
                }
            }

            // Building a new 6-hop Tor rendezvous circuit requires bidirectional
            // connectivity between `from` and `to`.
            if !allow_build
                || state.partitions.contains(&(from, to))
                || state.partitions.contains(&(to, from))
            {
                (
                    Err(TransportError::Unreachable),
                    cancelled_events,
                    wake_waiters,
                )
            } else {
                let (base_setup, setup_jitter_max, quantum) =
                    tor_setup_bounds(caller_tor, target_tor);
                let jitter = sample_quantized_jitter(setup_jitter_max, quantum, &mut state.tor_rng);
                let setup_delay = base_setup.saturating_add(jitter);
                let circuit_bps = effective_tor_circuit_bps(caller_tor, target_tor);

                let id = state.next_circuit_id;
                state.next_circuit_id = state
                    .next_circuit_id
                    .checked_add(1)
                    .expect("tor circuit id counter exhausted");

                let fwd_queue = LinkQueue::new(self.scheduler.clone());
                let rev_queue = LinkQueue::new(self.scheduler.clone());

                if setup_delay.is_zero() {
                    let circuit = Arc::new(TorCircuit {
                        id,
                        from,
                        to,
                        session,
                        circuit_bps,
                        idle_expiry: caller_tor.idle_expiry,
                        max_lifetime: caller_tor.max_lifetime,
                        setup_delay_ns: 0,
                        fwd_queue,
                        rev_queue,
                        inner: Mutex::new(TorCircuitInner {
                            status: TorCircuitStatus::Ready,
                            established_at: Some(now),
                            last_activity_at: now,
                            active_users: 1,
                            close_recorded: false,
                        }),
                    });
                    state.tor_circuits.insert(key, Arc::clone(&circuit));
                    circuit.observe(self, CircuitAction::Opened);
                    if let Some(h) = state.hosts.get_mut(&from) {
                        h.telemetry.tor_circuits_opened =
                            h.telemetry.tor_circuits_opened.saturating_add(1);
                    }
                    self.core.record_trace(
                        Some(from),
                        TraceEventKind::NetTorCircuitOpened,
                        format!("circuit={id} to={to} setup_ns=0"),
                    );
                    let guard = CircuitUseGuard::new(Arc::clone(self), Arc::clone(&circuit));
                    (
                        Ok(TorCircuitAcquire::Ready(circuit, guard)),
                        cancelled_events,
                        wake_waiters,
                    )
                } else {
                    let net_clone = Arc::clone(self);
                    let event_id = self.scheduler.schedule_after(setup_delay, move || {
                        net_clone.complete_tor_circuit_build(id, key);
                    });
                    let circuit = Arc::new(TorCircuit {
                        id,
                        from,
                        to,
                        session,
                        circuit_bps,
                        idle_expiry: caller_tor.idle_expiry,
                        max_lifetime: caller_tor.max_lifetime,
                        setup_delay_ns: setup_delay.as_nanos(),
                        fwd_queue,
                        rev_queue,
                        inner: Mutex::new(TorCircuitInner {
                            status: TorCircuitStatus::Building {
                                event_id: Some(event_id),
                                waiters: BTreeMap::new(),
                                next_waiter_id: 0,
                            },
                            established_at: None,
                            last_activity_at: now,
                            active_users: 1,
                            close_recorded: false,
                        }),
                    });
                    state.tor_circuits.insert(key, Arc::clone(&circuit));
                    circuit.observe(self, CircuitAction::Building);
                    let guard = CircuitUseGuard::new(Arc::clone(self), Arc::clone(&circuit));
                    (
                        Ok(TorCircuitAcquire::Building(circuit, guard)),
                        cancelled_events,
                        wake_waiters,
                    )
                }
            }
        };

        for event_id in cancelled_events {
            let _ = self.scheduler.cancel_event(event_id);
        }
        for waker in wake_waiters {
            waker.wake();
        }
        outcome
    }

    fn complete_tor_circuit_build(&self, circuit_id: u64, key: CircuitKey) {
        let (from, to, _) = key;
        let now = self.scheduler.now();
        let waiters = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let Some(circuit) = state.tor_circuits.get(&key).cloned() else {
                return;
            };
            if circuit.id != circuit_id {
                return;
            }

            let both_running = state
                .hosts
                .get(&from)
                .is_some_and(|h| h.state == HostState::Running)
                && state
                    .hosts
                    .get(&to)
                    .is_some_and(|h| h.state == HostState::Running);
            let partitioned =
                state.partitions.contains(&(from, to)) || state.partitions.contains(&(to, from));

            if !both_running || partitioned {
                state.tor_circuits.remove(&key);
                circuit.observe(self, CircuitAction::Closed);
                let mut inner = circuit.inner.lock().expect("tor circuit lock poisoned");
                match core::mem::replace(&mut inner.status, TorCircuitStatus::Closed) {
                    TorCircuitStatus::Building { waiters, .. } => {
                        waiters.into_values().collect::<Vec<_>>()
                    }
                    TorCircuitStatus::Ready
                    | TorCircuitStatus::Retired
                    | TorCircuitStatus::Closed => Vec::new(),
                }
            } else {
                let mut inner = circuit.inner.lock().expect("tor circuit lock poisoned");
                let wakers = match core::mem::replace(&mut inner.status, TorCircuitStatus::Ready) {
                    TorCircuitStatus::Building { waiters, .. } => {
                        waiters.into_values().collect::<Vec<_>>()
                    }
                    TorCircuitStatus::Ready
                    | TorCircuitStatus::Retired
                    | TorCircuitStatus::Closed => Vec::new(),
                };
                inner.established_at = Some(now);
                inner.last_activity_at = now;
                drop(inner);

                circuit.observe(self, CircuitAction::Opened);
                if let Some(h) = state.hosts.get_mut(&from) {
                    h.telemetry.tor_circuits_opened =
                        h.telemetry.tor_circuits_opened.saturating_add(1);
                }
                self.core.record_trace(
                    Some(from),
                    TraceEventKind::NetTorCircuitOpened,
                    format!(
                        "circuit={circuit_id} to={to} setup_ns={}",
                        circuit.setup_delay_ns
                    ),
                );
                wakers
            }
        };

        for waker in waiters {
            waker.wake();
        }
    }

    fn bind_transfer_tor_circuit(
        &self,
        transfer_id: u64,
        circuit_id: u64,
    ) -> Result<(), TransportError> {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        let Some(transfer) = state.active_transfers.get_mut(&transfer_id) else {
            return Err(TransportError::Unreachable);
        };
        transfer.tor_circuit_id = Some(circuit_id);
        Ok(())
    }

    pub(super) async fn ensure_tor_circuit(
        self: &Arc<Self>,
        prepared: &PreparedCall,
    ) -> Result<Option<Arc<TorCircuit>>, TransportError> {
        if prepared.path != ResolvedPath::Tor {
            return Ok(None);
        }
        let caller_tor = prepared
            .caller_profile
            .tor_circuit()
            .ok_or(TransportError::Unreachable)?;
        let target_tor = prepared
            .target_profile
            .tor_circuit()
            .ok_or(TransportError::Unreachable)?;

        let session = prepared.connection.as_ref().map(|link| link.id);
        let key = (prepared.from_host, prepared.to_host, session);
        // A verified channel can never silently reconnect on another circuit.
        let allow_build = prepared
            .connection
            .as_ref()
            .is_none_or(|link| !link.established());
        let acquired = self
            .acquire_tor_circuit(key, allow_build, caller_tor, target_tor)
            .inspect_err(|_| {
                if let Some(id) = session {
                    self.end_session(id);
                }
            })?;
        match acquired {
            TorCircuitAcquire::Ready(circuit, guard) => {
                prepared.lease.set_circuit_guard(guard)?;
                self.bind_transfer_tor_circuit(prepared.transfer_id, circuit.id)?;
                if circuit.is_closed() {
                    return Err(TransportError::Unreachable);
                }
                Ok(Some(circuit))
            }
            TorCircuitAcquire::Building(circuit, guard) => {
                prepared.lease.set_circuit_guard(guard)?;
                self.bind_transfer_tor_circuit(prepared.transfer_id, circuit.id)?;
                let _phase = TransferPhaseGuard::enter(
                    self,
                    prepared.transfer_id,
                    TransferPhase::TorSetup,
                    Some(&circuit),
                )?;
                let wait_fut = pin!(WaitTorCircuitFuture {
                    circuit: Arc::clone(&circuit),
                    waiter_id: None,
                });
                match select_biased(prepared.disconnect.cancelled(), wait_fut).await {
                    Either::First(()) => Err(TransportError::Unreachable),
                    Either::Second(Ok(())) => {
                        if circuit.is_closed() || prepared.lease.is_disconnected() {
                            Err(TransportError::Unreachable)
                        } else {
                            Ok(Some(circuit))
                        }
                    }
                    Either::Second(Err(err)) => Err(err),
                }
            }
        }
    }
}
