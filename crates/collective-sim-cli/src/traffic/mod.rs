//! Opt-in accounting for the ordinary whole-DAG runner. Only the runner
//! knows the work that initiated a request. The network knows the charge.
//! Join them here, never in a peer header, handler or placement decision.

pub(crate) mod repair;
mod report;
pub(crate) mod resilience;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use collective_host::{
    GetObjectRequest, HasObjectRequest, HasObjectResponse, OP_GET_OBJECT, OP_HAS_OBJECT,
    OP_LIST_ROOTS,
};
use collective_object::Cid;
use collective_runtime::Clock;
use collective_sim::{
    HostId, NetworkTelemetrySnapshot, OperationWireTelemetry, RequestWireMeter,
    RequestWireSnapshot, SimClock,
};
use collective_transport::{Bytes, OperationId, PeerId, TransportError};

pub(crate) use report::{Batch, execute};

pub(crate) const MAX_ATTEMPTS: usize = 65_536;

/// Explicit work is scoped to a future poll, not to a machine or a time
/// interval. One host can fetch the very same object for two purposes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Origin {
    Read { seq: u64, eligible: bool },
    Initial,
    Edit(usize),
    Maintenance,
    Coordination,
    Unattributed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    InFlight,
    Ok,
    Absent,
    IntegrityMismatch,
    Error(TransportError),
}

impl Outcome {
    fn failed(self) -> bool {
        matches!(self, Self::Error(_) | Self::IntegrityMismatch)
    }

    fn retryable(self) -> bool {
        // The host's outer timeout can drop the transport future
        // (Cancelled) before the transport's own timeout fires.
        matches!(
            self,
            Self::Error(
                TransportError::TimedOut | TransportError::Overloaded | TransportError::Cancelled
            )
        )
    }
}

struct Attempt {
    caller: HostId,
    op: OperationId,
    origin: Origin,
    background: bool,
    start_ns: u64,
    end_ns: Option<u64>,
    retry_of: Option<usize>,
    alternate_source: bool,
    duplicate_of: Option<usize>,
    outcome: Outcome,
    last: Option<RequestWireSnapshot>,
}

#[derive(Clone, Default)]
struct Window {
    measured: bool,
    waves: BTreeSet<usize>,
    edit: Option<usize>,
}

struct Charge {
    attempt: usize,
    caller: OperationWireTelemetry,
    responder: OperationWireTelemetry,
}

#[derive(Default)]
struct Ledger {
    repairs: Option<repair::Log>,
    targets: BTreeMap<Cid, (Origin, u64)>,
    first_get: BTreeMap<(HostId, Cid), usize>,
    previous_get: BTreeMap<(HostId, Option<Origin>), (Cid, PeerId, usize)>,
    attempts: Vec<Attempt>,
    meters: BTreeMap<usize, RequestWireMeter>,
    window: Window,
    intervals: Vec<(Window, Vec<Charge>)>,
    network: Option<NetworkTelemetrySnapshot>,
    overflow: bool,
}

impl Ledger {
    /// Sample at the *same event* as the scorecard, even for instantaneous
    /// links. A live counter is cumulative; only the increment belongs to
    /// this interval. A finished request needs no further samples.
    fn cut(&mut self) {
        let mut charges = Vec::new();
        self.meters.retain(|&id, meter| {
            let attempt = &mut self.attempts[id];
            if let Some(now) = meter.snapshot() {
                let previous = attempt.last.replace(now);
                let caller = now
                    .caller_wire
                    .saturating_sub(previous.map(|s| s.caller_wire).unwrap_or_default());
                let responder = now
                    .responder_wire
                    .saturating_sub(previous.map(|s| s.responder_wire).unwrap_or_default());
                if caller.total_wire_bytes() != 0 || responder.total_wire_bytes() != 0 {
                    charges.push(Charge {
                        attempt: id,
                        caller,
                        responder,
                    });
                }
            }
            attempt.outcome == Outcome::InFlight
        });
        self.intervals.push((self.window.clone(), charges));
    }
}

#[derive(Clone, Default)]
pub(crate) struct Probe(Arc<Mutex<Ledger>>);

impl Probe {
    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        self.0.lock().expect("traffic ledger poisoned")
    }

    pub(crate) fn publish(&self, origin: Origin, targets: &BTreeSet<Cid>, deadline_ns: u64) {
        let mut ledger = self.ledger();
        if let Origin::Edit(index) = origin {
            ledger.cut();
            ledger.window.edit = Some(index);
        }
        ledger.targets.extend(
            targets
                .iter()
                .cloned()
                .map(|cid| (cid, (origin, deadline_ns))),
        );
    }

    pub(crate) fn close_goal(&self, origin: Origin) {
        let mut ledger = self.ledger();
        if let Origin::Edit(_) = origin {
            ledger.cut();
            ledger.window.edit = None;
        }
        for (cause, _) in ledger.targets.values_mut() {
            if *cause == origin {
                *cause = Origin::Maintenance;
            }
        }
    }

    pub(crate) fn warm(&self) {
        let mut ledger = self.ledger();
        ledger.cut();
        ledger.window.measured = true;
    }

    pub(crate) fn wave(&self, index: usize, open: bool) {
        let mut ledger = self.ledger();
        ledger.cut();
        if open {
            ledger.window.waves.insert(index);
        } else {
            ledger.window.waves.remove(&index);
        }
    }

    pub(crate) fn freeze(&self, network: NetworkTelemetrySnapshot) {
        let mut ledger = self.ledger();
        ledger.cut();
        ledger.network = Some(network);
    }

    pub(crate) fn monitor(&self, clock: SimClock, replicating: bool) -> Monitor {
        Monitor {
            probe: self.clone(),
            clock,
            replicating,
        }
    }
}

pub(crate) struct Monitor {
    probe: Probe,
    clock: SimClock,
    replicating: bool,
}

impl Monitor {
    /// The whole-DAG runner has one serialized reconciler per participant.
    /// Its unscoped probes and pulls inherit an outstanding publication
    /// goal only for that goal's actual CIDs. Old objects, even inside an
    /// edit, are maintenance. Unknown calls never default to repair.
    pub(crate) fn begin(
        &self,
        caller: HostId,
        peer: &PeerId,
        op: OperationId,
        payload: &[u8],
        task: Option<Origin>,
        meter: RequestWireMeter,
    ) -> Option<Pending<'_>> {
        let mut ledger = self.probe.ledger();
        let id = ledger.attempts.len();
        if id == MAX_ATTEMPTS {
            ledger.overflow = true;
            return None;
        }
        let start_ns = self.clock.now().as_nanos();
        let cid = if op == OP_GET_OBJECT {
            GetObjectRequest::decode(payload)
                .ok()
                .map(GetObjectRequest::into_cid)
        } else if op == OP_HAS_OBJECT {
            HasObjectRequest::decode(payload)
                .ok()
                .map(HasObjectRequest::into_cid)
        } else {
            None
        };
        let mut origin = task.unwrap_or_else(|| {
            if !self.replicating {
                return Origin::Unattributed;
            }
            if op == OP_LIST_ROOTS {
                return Origin::Maintenance;
            }
            match cid.as_ref().and_then(|key| ledger.targets.get(key)) {
                Some(&(goal, deadline)) if start_ns <= deadline => goal,
                Some(_) => Origin::Maintenance,
                None => Origin::Unattributed,
            }
        });

        let mut retry_of = None;
        let mut alternate_source = false;
        let mut duplicate_of = None;
        let lane = (caller, task);
        let previous = ledger.previous_get.remove(&lane);
        if op == OP_GET_OBJECT
            && let Some(key) = &cid
        {
            let first = *ledger.first_get.entry((caller, key.clone())).or_insert(id);
            duplicate_of = (first != id).then_some(first);
            if let Some((last_key, last_peer, prev)) = previous
                && last_key == *key
                && ledger.attempts[prev].outcome.failed()
            {
                let last = &ledger.attempts[prev];
                origin = last.origin;
                alternate_source = last_peer != *peer;
                if last_peer == *peer && last.outcome.retryable() {
                    retry_of = Some(prev);
                }
            }
            ledger
                .previous_get
                .insert(lane, (key.clone(), peer.clone(), id));
        }
        let background = self.replicating && task.is_none();
        if background
            && let Some(log) = &mut ledger.repairs
            && let Some(cid) = &cid
        {
            log.call(id, peer, cid);
        }
        ledger.meters.insert(id, meter);
        ledger.attempts.push(Attempt {
            caller,
            op: op.clone(),
            origin,
            background,
            start_ns,
            end_ns: None,
            retry_of,
            alternate_source,
            duplicate_of,
            outcome: Outcome::InFlight,
            last: None,
        });
        Some(Pending {
            monitor: self,
            id,
            op,
            cid,
            outcome: Outcome::Error(TransportError::Cancelled),
        })
    }
}

/// A dropped future has a real outcome even if it never returns a Result.
/// Sample counters later, after the transport's own drop guards have run.
pub(crate) struct Pending<'a> {
    monitor: &'a Monitor,
    id: usize,
    op: OperationId,
    cid: Option<Cid>,
    outcome: Outcome,
}

impl Pending<'_> {
    pub(crate) fn complete(mut self, result: &Result<Bytes, TransportError>) {
        self.outcome = match result {
            Err(err) => Outcome::Error(*err),
            Ok(bytes) if self.op == OP_HAS_OBJECT => match HasObjectResponse::decode(bytes) {
                Ok(response) if response.is_present() => Outcome::Ok,
                Ok(_) => Outcome::Absent,
                Err(_) => Outcome::Error(TransportError::MalformedResponse),
            },
            Ok(bytes)
                if self.op == OP_GET_OBJECT
                    && self
                        .cid
                        .as_ref()
                        .is_some_and(|cid| cid.verify_raw_bytes(bytes).is_err()) =>
            {
                Outcome::IntegrityMismatch
            }
            Ok(_) => Outcome::Ok,
        };
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        let mut ledger = self.monitor.probe.ledger();
        if ledger.network.is_none() {
            ledger.attempts[self.id].outcome = self.outcome;
            ledger.attempts[self.id].end_ns = Some(self.monitor.clock.now().as_nanos());
        }
    }
}
