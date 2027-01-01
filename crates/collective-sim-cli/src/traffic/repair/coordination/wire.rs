//! Composition and fault injection only. No decision has access to another
//! host's slot, clock, inventory, schedule or log.

use std::sync::{Arc, Mutex};

use collective_host::{
    GetObjectRequest, HasObjectRequest, HasObjectResponse, Host, OP_GET_OBJECT, OP_HAS_OBJECT,
    PeerClient,
};
use collective_object::Cid;
use collective_runtime::{BoxFuture, Clock, DurationNs};
use collective_sim::{
    FaultCallContext, FaultDecision, HostContext, HostId, NetworkFaultHook, SimFaultAction,
    Simulator,
};
use collective_transport::{
    BoxChunkStream, Bytes, OperationId, PeerContext, PeerHandler, PeerId, PeerTransport,
    TransportError,
};

use super::Arm;
use super::fixture::{CONTRIBUTORS, DESKTOPS, Fault};
use super::policy::{Gate, INTENT, LIFETIME, Local, RPC_LIMIT};
use crate::runner::RunError;
use crate::scorecard::NANOS_PER_SEC as S;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::traffic::repair) struct Note {
    pub host: HostId,
    pub at: u64,
    pub action: &'static str,
    pub ns: u64,
}

#[derive(Default)]
struct Log {
    notes: Vec<Note>,
    invalid: bool,
}

pub(crate) struct Race {
    arm: Arm,
    fault: Fault,
    log: Arc<Mutex<Log>>,
}

impl Race {
    pub(super) fn new(arm: Arm, fault: Fault) -> Self {
        Self {
            arm,
            fault,
            log: Arc::default(),
        }
    }

    pub(in crate::traffic::repair) fn fresh(&self) -> Self {
        Self::new(self.arm, self.fault)
    }

    pub(in crate::traffic::repair) fn audit(&self) -> Result<Vec<Note>, RunError> {
        let log = self.log.lock().expect("race log");
        if log.invalid {
            return Err(RunError::new(
                "out-of-scope intent or incomplete coordination log",
            ));
        }
        Ok(log.notes.clone())
    }

    pub(crate) fn install(&self, sim: &mut Simulator, root: &Cid) {
        sim.add_fault_hook(Arc::new(Script {
            fault: self.fault,
            root: root.clone(),
            intents: self.arm == Arm::Intent,
            log: self.log.clone(),
        }));
    }

    pub(crate) fn wire_host(
        &self,
        host: &mut Host,
        ctx: &HostContext,
        transport: Arc<dyn PeerTransport>,
    ) -> Result<Arc<dyn PeerHandler>, RunError> {
        let id = ctx.host_id();
        let peer = |slot| HostId(slot as u64).to_peer_id();
        let mut handler = host.peer_handler();
        if self.arm != Arm::Independent && DESKTOPS.contains(&(id.as_u64() as usize)) {
            let other = DESKTOPS
                .map(peer)
                .into_iter()
                .find(|p| p != ctx.peer_id())
                .expect("other desktop");
            let local = Local::default();
            let log = self.log.clone();
            let clock = ctx.clock_arc();
            let gate = Gate {
                arm: self.arm,
                me: ctx.peer_id().clone(),
                other: other.clone(),
                contacts: CONTRIBUTORS
                    .map(peer)
                    .into_iter()
                    .filter(|p| p != ctx.peer_id())
                    .collect(),
                clock: clock.clone(),
                rng: Mutex::new(ctx.rng_source().derive_chacha("repair-jitter-v1")),
                client: PeerClient::new(transport).with_default_timeout(RPC_LIMIT),
                local: local.clone(),
                note: Box::new(move |action, ns| {
                    let mut log = log.lock().expect("race log");
                    if log.notes.len() >= 256 {
                        log.invalid = true;
                    } else {
                        log.notes.push(Note {
                            host: id,
                            at: clock.now().as_nanos(),
                            action,
                            ns,
                        });
                    }
                }),
            };
            if !host.set_repair_trial(Box::new(gate)) {
                return Err(RunError::new("cannot install isolated repair gate"));
            }
            if self.arm == Arm::Intent {
                handler = Arc::new(Offers {
                    inner: handler,
                    local,
                    other,
                    clock: ctx.clock_arc(),
                    delayed: self.fault == Fault::Delayed,
                });
            }
        }
        if self.fault == Fault::Return {
            handler = Arc::new(SlowReply {
                inner: handler,
                clock: ctx.clock_arc(),
            });
        }
        Ok(handler)
    }
}

/// One simulated public pool. Channel labels limit the fixture to the
/// enrolled pair; they are not proof of identity or permission to read.
struct Offers {
    inner: Arc<dyn PeerHandler>,
    other: PeerId,
    local: Local,
    clock: Arc<dyn Clock>,
    delayed: bool,
}

impl PeerHandler for Offers {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        if op != INTENT {
            return self.inner.handle_request(ctx, op, payload);
        }
        Box::pin(async move {
            if ctx.source() != Some(&self.other) {
                return Err(TransportError::Rejected);
            }
            let root = Cid::from_canonical_bytes(&payload).map_err(|_| TransportError::Rejected)?;
            let remaining = self.local.remaining(&root, self.clock.now().as_nanos());
            if self.delayed {
                self.clock.sleep(DurationNs::from_millis(1500)).await;
            }
            Ok(Bytes::copy_from_slice(&remaining.to_be_bytes()))
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.inner.handle_stream(ctx, op, payload)
    }
}

/// Delay the actual bytes, not a replacement payload. A disk can wake
/// between a negative probe and the completion of the original transfer.
struct SlowReply {
    inner: Arc<dyn PeerHandler>,
    clock: Arc<dyn Clock>,
}

impl PeerHandler for SlowReply {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        let slow = op == OP_GET_OBJECT
            && (180 * S..183 * S).contains(&self.clock.now().as_nanos())
            && DESKTOPS
                .iter()
                .any(|&slot| ctx.source() == Some(&HostId(slot as u64).to_peer_id()));
        let response = self.inner.handle_request(ctx, op, payload);
        Box::pin(async move {
            let bytes = response.await?;
            if slow {
                self.clock.sleep(DurationNs::from_secs(3)).await;
            }
            Ok(bytes)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.inner.handle_stream(ctx, op, payload)
    }
}

struct Script {
    fault: Fault,
    root: Cid,
    intents: bool,
    log: Arc<Mutex<Log>>,
}

impl NetworkFaultHook for Script {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        let pair = (call.from_host.as_u64(), call.to_host.as_u64());
        if call.op == INTENT
            && (!self.intents
                || !matches!(pair, (2, 3) | (3, 2))
                || Cid::from_canonical_bytes(&call.payload).is_err())
        {
            self.log.lock().expect("race log").invalid = true;
            return FaultDecision::Inject(SimFaultAction::Fail(TransportError::Rejected));
        }
        if !(120 * S..240 * S).contains(&call.sim_time_ns) {
            return FaultDecision::PassThrough;
        }
        let action = match self.fault {
            Fault::Asymmetric if pair == (2, 3) => {
                SimFaultAction::Fail(TransportError::Unreachable)
            }
            Fault::Interrupted(slot)
                if pair.0 == slot
                    && call.op == OP_GET_OBJECT
                    && GetObjectRequest::decode(&call.payload)
                        .is_ok_and(|r| r.cid() != &self.root) =>
            {
                SimFaultAction::SilentDrop
            }
            Fault::Misleading if pair.0 == 3 && call.op == OP_GET_OBJECT => {
                SimFaultAction::Fail(TransportError::Overloaded)
            }
            Fault::Misleading if pair == (2, 3) && call.op == INTENT => {
                SimFaultAction::ReturnBytes(Bytes::copy_from_slice(&LIFETIME.to_be_bytes()))
            }
            Fault::Misleading
                if pair == (2, 3)
                    && call.op == OP_HAS_OBJECT
                    && HasObjectRequest::decode(&call.payload)
                        .is_ok_and(|r| r.cid() == &self.root)
                    && (182 * S..195 * S).contains(&call.sim_time_ns) =>
            {
                SimFaultAction::ReturnBytes(HasObjectResponse::present_complete().encode())
            }
            Fault::Misleading
                if pair == (2, 3)
                    && call.op == OP_GET_OBJECT
                    && GetObjectRequest::decode(&call.payload)
                        .is_ok_and(|r| r.cid() == &self.root)
                    && (182 * S..195 * S).contains(&call.sim_time_ns) =>
            {
                SimFaultAction::ReturnBytes(Bytes::from_static(b"stale reply"))
            }
            _ => return FaultDecision::PassThrough,
        };
        FaultDecision::Inject(action)
    }
}
