//! A host-wide delta around a concurrent lookup would charge its siblings
//! too. Meter every transport attempt, including drops, then join by the
//! simulator's call ID with the independent wire hook.

use std::sync::{Arc, Mutex};

use collective_host::OP_GET_OBJECT;
use collective_object::Cid;
use collective_runtime::{BoxFuture, Clock};
use collective_sim::{FaultCallContext, HostContext, RequestWireMeter, SimClock, SimPeerTransport};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerId, PeerTransport, StreamOptions,
    TransportError,
};

use super::batch::Collector;
use super::wire::{self, Item, Receipt};
use super::{Error, RAW_LIMIT};
use crate::config::sha256_hex;

#[derive(Debug, PartialEq, Eq)]
pub(in crate::filesystem::corpus::reads) struct Call {
    pub id: u64,
    pub cids: Vec<Cid>,
    pub request_sha256: Option<String>,
    pub receipt: Option<Receipt>,
    pub start_ns: u64,
    pub end_ns: u64,
    pub issued_at_end: usize,
    pub wave: u64,
    pub attempt: u64,
    pub request_bytes: u64,
    pub reply_bytes: u64,
    pub publisher_tx: u64,
    pub outcome: Result<(), TransportError>,
    pub late: bool,
}

impl Call {
    pub fn raw_reply_bytes(&self) -> u64 {
        match &self.receipt {
            Some(receipt) => receipt
                .items
                .iter()
                .map(|(_, item)| match item {
                    Item::Raw(n) => *n as u64,
                    _ => 0,
                })
                .sum(),
            None if self.cids.len() == 1 => self.reply_bytes,
            None => 0, // No complete batch frame to classify.
        }
    }
}

struct Attempt {
    meter: RequestWireMeter,
    cap: usize,
    end: Option<(u64, usize)>,
    outcome: Result<(), TransportError>,
    at_stop: Option<u64>,
}

#[derive(Default)]
pub(super) struct Ledger {
    attempts: Vec<Attempt>,
    stopped: bool,
}

impl Ledger {
    pub fn len(&self) -> usize {
        self.attempts.len()
    }

    pub fn stop(&mut self) {
        self.stopped = true;
        for attempt in &mut self.attempts {
            if attempt.end.is_none() {
                attempt.at_stop = attempt
                    .meter
                    .snapshot()
                    .map(|s| s.caller_wire.tx_bytes + s.responder_wire.tx_bytes);
            }
        }
    }

    pub fn reconcile(self, hooks: &[FaultCallContext]) -> Result<(Vec<Call>, u64), Error> {
        if self.attempts.len() != hooks.len() {
            return Err("page meters disagree with simulator call count".into());
        }
        let mut calls = Vec::new();
        let mut late_bytes = 0;
        for (attempt, hook) in self.attempts.into_iter().zip(hooks) {
            let s = attempt.meter.snapshot().ok_or("unbound page request")?;
            let cids = wire::requested(&hook.op, &hook.payload)?;
            let (end_ns, issued_at_end) = attempt.end.ok_or("undrained page request")?;
            let request_bytes = s.caller_wire.tx_bytes;
            let reply_bytes = s.caller_wire.rx_bytes;
            let publisher_tx = s.responder_wire.tx_bytes;
            if s.call_id != hook.call_id
                || (s.caller, s.responder) != (hook.from_host, hook.to_host)
                || attempt.cap != RAW_LIMIT
                || end_ns < hook.sim_time_ns
                || request_bytes > hook.payload.len() as u64
                || s.responder_wire.rx_bytes > request_bytes
                || reply_bytes > publisher_tx
                || (attempt.outcome.is_ok()
                    && (request_bytes != hook.payload.len() as u64 || reply_bytes != publisher_tx))
            {
                return Err(format!("inconsistent page call {}", hook.call_id).into());
            }
            if let Some(sent) = attempt.at_stop {
                late_bytes += (request_bytes + publisher_tx)
                    .checked_sub(sent)
                    .ok_or("page wire counters went backwards")?;
            }
            calls.push(Call {
                id: s.call_id,
                request_sha256: (cids.len() > 1).then(|| sha256_hex(&hook.payload)),
                cids,
                receipt: None,
                start_ns: hook.sim_time_ns,
                end_ns,
                issued_at_end,
                wave: 0,
                attempt: 0,
                request_bytes,
                reply_bytes,
                publisher_tx,
                outcome: attempt.outcome,
                late: attempt.at_stop.is_some() && attempt.outcome.is_ok(),
            });
        }
        Ok((calls, late_bytes))
    }
}

pub(super) struct Metered {
    inner: SimPeerTransport,
    clock: SimClock,
    ledger: Arc<Mutex<Ledger>>,
    caller: PeerId,
    collector: Option<Arc<Collector>>,
}

impl Metered {
    pub fn new(
        ctx: &HostContext,
        ledger: &Arc<Mutex<Ledger>>,
        collector: Option<Arc<Collector>>,
    ) -> Self {
        Self {
            inner: ctx.transport().clone(),
            clock: ctx.clock().clone(),
            ledger: ledger.clone(),
            caller: ctx.peer_id().clone(),
            collector,
        }
    }
}

// A caller timeout can drop the transport future instead of awaiting Err.
struct Pending<'a> {
    meter: &'a Metered,
    index: usize,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        let mut ledger = self.meter.ledger.lock().expect("page meter poisoned");
        // Clocks alone cannot distinguish issuing a second request before
        // or after cancelling its sibling at the very same instant.
        let issued = ledger.len();
        ledger.attempts[self.index].end = Some((self.meter.clock.now().as_nanos(), issued));
    }
}

impl PeerTransport for Metered {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if payload.len() > wire::REQUEST_LIMIT || opts.max_response_bytes > RAW_LIMIT {
                return Err(TransportError::Rejected);
            }
            if op == OP_GET_OBJECT
                && let Some(collector) = &self.collector
                && let Some(mut wait) = collector.collect(&self.caller, peer, &payload, &opts)?
            {
                return wait.recv().await.ok_or(TransportError::Cancelled)?;
            }
            let cap = opts.max_response_bytes;
            let (meter, request) = self.inner.measured_request(peer, op, payload, opts, None);
            let index = {
                let mut ledger = self.ledger.lock().expect("page meter poisoned");
                let index = ledger.len();
                let at_stop = ledger.stopped.then_some(0);
                ledger.attempts.push(Attempt {
                    meter,
                    cap,
                    end: None,
                    outcome: Err(TransportError::Cancelled),
                    at_stop,
                });
                index
            };
            let _pending = Pending { meter: self, index };
            let result = request.await;
            self.ledger.lock().expect("page meter poisoned").attempts[index].outcome =
                result.as_ref().map(|_| ()).map_err(|e| *e);
            result
        })
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.inner.open_stream(peer, op, payload, opts)
    }
}
