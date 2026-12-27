//! Measure the existing fetch sources without changing their peer selection,
//! retries or stream lifetime. A fetch can deliver no object yet cost wire
//! bytes. Conversely, a failed dial to an offline peer costs a retry but 0 B.

use std::sync::Mutex;

use collective_host::{
    FetchedShardObjectBatch, FetchedShardRecord, GetManifestPageRequest, GetObjectRequest,
    GetShardDescriptorRequest, GetShardObjectsRequest, OP_GET_MANIFEST_PAGE, OP_GET_OBJECT,
    OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS, ShardAdmissionTelemetry, ShardFetchError,
    ShardFetchRequest, ShardFetchSource,
};
use collective_object::{BuiltShard, Cid, ShardId};
use collective_runtime::BoxFuture;
use collective_sim::{FaultCallContext, FaultDecision, HostContext, NetworkFaultHook};
use collective_transport::{CallKind, TransportError, TransportKind};

use super::{Arm, Error, Fixture, OPTIONS, PROVIDERS, READER};

#[derive(Default)]
pub(super) struct Calls(Mutex<Vec<FaultCallContext>>);

impl NetworkFaultHook for Calls {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        self.0
            .lock()
            .expect("transfer call log poisoned")
            .push(call.clone());
        FaultDecision::PassThrough
    }
}

impl Calls {
    /// Both controls fetch the same descriptor and single manifest page
    /// before asking for any objects.
    fn payload_calls(
        &self,
        shard: &BuiltShard,
        transport: TransportKind,
    ) -> Result<impl ExactSizeIterator<Item = FaultCallContext>, Error> {
        let log = std::mem::take(&mut *self.0.lock().expect("transfer call log poisoned"));
        let [descriptor, page, ..] = log.as_slice() else {
            return Err("missing shard metadata requests".into());
        };
        if log
            .iter()
            .any(|c| c.from_host != READER || c.transport != transport)
        {
            return Err("unexpected caller or transport in transfer".into());
        }
        if descriptor.to_host != PROVIDERS[0]
            || descriptor.op != OP_GET_SHARD_DESCRIPTOR
            || GetShardDescriptorRequest::decode(&descriptor.payload)?.shard_id()
                != shard.shard_id()
            || page.to_host != PROVIDERS[0]
            || page.op != OP_GET_MANIFEST_PAGE
            || GetManifestPageRequest::decode(&page.payload)?.page_cid()
                != shard.manifest().manifest_root()
        {
            return Err("wrong transfer metadata requests".into());
        }
        Ok(log.into_iter().skip(2))
    }
}

struct Pull {
    pending: Vec<Cid>,
    attempt: u32,
    request_bytes: u64,
    sent: u64,
    received: u64,
    result: Result<FetchedShardObjectBatch, ShardFetchError>,
}

impl Pull {
    fn check_call(
        &self,
        call: &FaultCallContext,
        arm: Arm,
        shard: &ShardId,
        provider: usize,
    ) -> Result<(), Error> {
        let correct = match arm {
            Arm::Point => {
                call.op == OP_GET_OBJECT
                    && call.kind == CallKind::Request
                    && Some(GetObjectRequest::decode(&call.payload)?.cid()) == self.pending.first()
            }
            Arm::Stream => {
                let request = GetShardObjectsRequest::decode(&call.payload)?;
                call.op == OP_GET_SHARD_OBJECTS
                    && call.kind == CallKind::OpenStream
                    && request.shard_id() == shard
                    && request.cids() == self.pending
            }
        };
        if !correct
            || PROVIDERS.get(provider) != Some(&call.to_host)
            || self.request_bytes != call.payload.len() as u64
        {
            return Err("wrong provider or request for non-pending transfer bytes".into());
        }
        Ok(())
    }
}

pub(super) struct Meter<'a> {
    arm: Arm,
    source: Box<dyn ShardFetchSource>,
    reader: &'a HostContext,
    providers: &'a [HostContext; 2],
    pulls: Mutex<Vec<Pull>>,
}

impl<'a> Meter<'a> {
    pub fn new(arm: Arm, reader: &'a HostContext, providers: &'a [HostContext; 2]) -> Self {
        Self {
            arm,
            source: arm.source(reader),
            reader,
            providers,
            pulls: Mutex::default(),
        }
    }

    // Exactly one active pull, no background traffic. Count each uplink
    // once, including departed hosts; bytes in flight need not have arrived.
    fn counters(&self) -> (u64, u64, u64) {
        let reader = self.reader.transport().telemetry();
        let sent = self
            .providers
            .iter()
            .map(|p| p.transport().telemetry().tx_bytes)
            .sum();
        (reader.tx_bytes, sent, reader.rx_bytes)
    }
}

impl ShardFetchSource for Meter<'_> {
    fn fetch_descriptor<'a>(
        &'a self,
        id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        self.source.fetch_descriptor(id, request)
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        self.source.fetch_manifest_page(cid, request)
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        Box::pin(async move {
            let attempt = request.attempt;
            let before = self.counters();
            let result = self.source.fetch_objects(cids, request).await;
            let after = self.counters();
            self.pulls
                .lock()
                .expect("transfer pull log poisoned")
                .push(Pull {
                    pending: cids.to_vec(),
                    attempt,
                    request_bytes: after.0 - before.0,
                    sent: after.1 - before.1,
                    received: after.2 - before.2,
                    result: result.clone(),
                });
            result
        })
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Traffic {
    pub verified_bytes: u64,
    pub objects_by_provider: [u64; 2],
    pub payload_calls: u64,
    pub wire_bytes: u64,
    pub retries: u32,
    /// Union of failed and retried pulls, including their request or stream
    /// open (if any). A successful retry can carry useful, non-duplicate data.
    pub duplicate_retry_bytes: u64,
    /// Only repeated raw body offsets; excludes all stream headers.
    pub duplicate_body_bytes: u64,
    pub partial_sent_bytes: u64,
    pub partial_received_bytes: u64,
}

impl Meter<'_> {
    pub fn audit(
        self,
        fixture: &Fixture,
        transport: TransportKind,
        calls: &Calls,
        telemetry: &ShardAdmissionTelemetry,
        departures: usize,
    ) -> Result<Traffic, Error> {
        let shard = &fixture.shard;
        if telemetry.peer_faults != 0 || !telemetry.penalized_peers.is_empty() {
            return Err("unexpected peer fault during transfer".into());
        }
        let mut calls = calls.payload_calls(shard, transport)?;
        let (requests, sent, received) = self.counters();
        let mut traffic = Traffic {
            payload_calls: calls.len() as u64,
            wire_bytes: requests + sent,
            ..Traffic::default()
        };
        let mut pending = fixture.missing.clone();
        let mut provider = 0;
        let mut attempt = 0;
        let mut prefix = 0;
        let metadata =
            (shard.descriptor_bytes().len() + shard.manifest().manifest_metadata_bytes()) as u64;
        let mut complete_wire = metadata;
        for pull in self.pulls.into_inner().expect("transfer pull log poisoned") {
            let cid = pending.first().ok_or("pull after completion")?;
            if !pending.iter().eq(&pull.pending)
                || pull.attempt != attempt
                || attempt > OPTIONS.intake_caps.max_retries_per_item
            {
                return Err("wrong pending CIDs or per-item retry count".into());
            }
            if pull.request_bytes > 0 {
                let call = calls.next().ok_or("unobserved object request")?;
                pull.check_call(&call, self.arm, shard.shard_id(), provider)?;
            }
            traffic.retries += u32::from(attempt > 0);
            if attempt > 0 || pull.result.is_err() {
                traffic.duplicate_retry_bytes += pull.request_bytes + pull.sent;
            }
            // Both sources restart an interrupted object at byte zero.
            let (raw, header) = fixture.response_lengths(cid, self.arm);
            let body = pull.sent.saturating_sub(header);
            traffic.duplicate_body_bytes += body.min(prefix);
            prefix = prefix.max(body);
            match pull.result {
                Ok(batch) => {
                    let [item] = batch.items.as_slice() else {
                        return Err("expected one object per control pull".into());
                    };
                    fixture.verify(&item.cid, &item.raw_bytes)?;
                    let peer = PROVIDERS
                        .get(provider)
                        .ok_or("object after source exhaustion")?;
                    if &item.cid != cid
                        || pull.sent != raw + header
                        || pull.received != pull.sent
                        || batch.peer != Some(peer.to_peer_id())
                    {
                        return Err("unexpected or duplicate transfer response".into());
                    }
                    traffic.objects_by_provider[provider] += 1;
                    traffic.verified_bytes += raw;
                    complete_wire += pull.sent;
                    pending.pop_first();
                    prefix = 0;
                    attempt = 0;
                }
                Err(err) if err.error == TransportError::Unreachable => {
                    if pull.sent > 0 {
                        if pull.received <= header
                            || pull.received > pull.sent
                            || body >= raw
                            || err.peer != PROVIDERS.get(provider).map(|id| id.to_peer_id())
                        {
                            return Err("expected a partial object at provider loss".into());
                        }
                        traffic.partial_sent_bytes += pull.sent;
                        traffic.partial_received_bytes += pull.received;
                        provider += 1;
                    }
                    attempt += 1;
                }
                Err(err) => return Err(err.into()),
            }
        }
        if calls.next().is_some() || provider != departures {
            return Err("unexpected transfer calls or missing partial response".into());
        }
        if traffic.retries != telemetry.total_retries
            || traffic.retries > OPTIONS.intake_caps.max_total_retries
        {
            return Err("inconsistent or over-budget transfer retries".into());
        }
        if traffic.verified_bytes != telemetry.object_wire_bytes
            || telemetry.wire_bytes_received != metadata + traffic.verified_bytes
            || sent != complete_wire + traffic.partial_sent_bytes
            || received != complete_wire + traffic.partial_received_bytes
            || traffic.wire_bytes > OPTIONS.intake_caps.max_total_wire_bytes
        {
            return Err("inconsistent or over-budget transfer wire bytes".into());
        }
        Ok(traffic)
    }
}
