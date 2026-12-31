//! Measure the controls and bind each pipeline stream to one provider.
//! A fetch can deliver no object yet cost wire bytes. Conversely, a failed
//! dial to an offline peer costs a retry but 0 B.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use collective_host::{
    FetchedShardObjectBatch, FetchedShardRecord, GetManifestPageRequest, GetObjectRequest,
    GetShardDescriptorRequest, GetShardObjectsRequest, OP_GET_MANIFEST_PAGE, OP_GET_OBJECT,
    OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS, PeerShardFetchSource, ShardAdmissionTelemetry,
    ShardFetchError, ShardFetchPipeline, ShardFetchRequest, ShardFetchSource,
};
use collective_object::{BuiltShard, Cid, ShardId};
use collective_runtime::{BoxFuture, Clock};
use collective_sim::{
    FaultCallContext, FaultDecision, HostContext, NetworkFaultHook, OutboundWireCounter,
};
use collective_transport::{CallKind, TransportError, TransportKind};

use super::{Arm, DRAFT, Error, Fixture, OPTIONS, PROVIDERS, READER, TIMEOUT};
use crate::runner::{AttemptScopedTransport, WithWireCounter};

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
    /// All arms fetch the same descriptor and single manifest page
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
    lane: Option<usize>,
    started_ns: u64,
    finished_ns: u64,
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
            Arm::Stream | Arm::Pipeline => {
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
    lane: Option<(usize, OutboundWireCounter)>,
    pulls: Arc<Mutex<Vec<Pull>>>,
}

impl<'a> Meter<'a> {
    pub fn new(arm: Arm, reader: &'a HostContext, providers: &'a [HostContext; 2]) -> Self {
        Self {
            arm,
            source: arm.source(reader),
            reader,
            providers,
            lane: None,
            pulls: Arc::default(),
        }
    }

    // Each provider has only one active pull. On concurrent streams isolate
    // the reader's counter too: sibling traffic must not enter either delta.
    fn counters(&self) -> (u64, u64, u64) {
        if let Some((index, counter)) = &self.lane {
            let sent = self.providers[*index].transport().telemetry().tx_bytes;
            return (counter.tx_bytes(), sent, counter.rx_bytes());
        }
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
    fn object_pipeline(&self) -> Option<ShardFetchPipeline<'_>> {
        if self.arm != Arm::Pipeline {
            return None;
        }
        let transport = Arc::new(AttemptScopedTransport::new(self.reader.transport().clone()));
        Some(ShardFetchPipeline::new(std::array::from_fn(|index| {
            let peer = PROVIDERS[index].to_peer_id();
            let source = PeerShardFetchSource::new(
                transport.clone(),
                vec![peer.clone()],
                Vec::new(),
                TIMEOUT,
                DRAFT,
            );
            (
                peer,
                Meter {
                    arm: Arm::Stream,
                    source: Box::new(source),
                    reader: self.reader,
                    providers: self.providers,
                    lane: Some((index, OutboundWireCounter::new())),
                    pulls: self.pulls.clone(),
                },
            )
        })))
    }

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
            let started_ns = self.reader.clock().now().as_nanos();
            let before = self.counters();
            let fetch = self.source.fetch_objects(cids, request);
            let result = if let Some((_, counter)) = &self.lane {
                WithWireCounter::new(counter.clone(), fetch)
                    .await
                    .map_err(|err| err.with_received_bytes(counter.rx_bytes() - before.2))
            } else {
                fetch.await
            };
            let after = self.counters();
            self.pulls
                .lock()
                .expect("transfer pull log poisoned")
                .push(Pull {
                    lane: self.lane.as_ref().map(|(index, _)| *index),
                    started_ns,
                    finished_ns: self.reader.clock().now().as_nanos(),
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
    pub retry_slots_charged: u32,
    /// Union of failed and retried pulls, including their request or stream
    /// open (if any). A successful retry can carry useful, non-duplicate data.
    pub duplicate_retry_bytes: u64,
    /// Only repeated raw body offsets; excludes all stream headers.
    pub duplicate_body_bytes: u64,
    pub partial_sent_bytes: u64,
    pub partial_received_bytes: u64,
    pub interruptions: usize,
    /// Time covered by successful pulls on both peers, including stream opens.
    pub concurrent_verified_ns: u64,
}

impl Meter<'_> {
    fn initial_assignments(
        &self,
        fixture: &Fixture,
        calls: &VecDeque<FaultCallContext>,
    ) -> Result<[BTreeSet<Cid>; 2], Error> {
        let mut assigned = [BTreeSet::new(), BTreeSet::new()];
        if self.arm == Arm::Pipeline {
            for call in calls.iter().take(PROVIDERS.len()) {
                let index = PROVIDERS
                    .iter()
                    .position(|id| *id == call.to_host)
                    .ok_or("unknown pipeline provider")?;
                let request = GetShardObjectsRequest::decode(&call.payload)?;
                assigned[index].extend(request.cids().iter().cloned());
            }
            if assigned.iter().any(BTreeSet::is_empty)
                || !assigned[0].is_disjoint(&assigned[1])
                || !assigned[0].union(&assigned[1]).eq(&fixture.missing)
            {
                return Err("pipeline did not split the missing inventory disjointly".into());
            }
        }
        Ok(assigned)
    }

    pub fn audit(
        self,
        fixture: &Fixture,
        transport: TransportKind,
        calls: &Calls,
        telemetry: &ShardAdmissionTelemetry,
    ) -> Result<Traffic, Error> {
        let shard = &fixture.shard;
        if telemetry.peer_faults != 0 || !telemetry.penalized_peers.is_empty() {
            return Err("unexpected peer fault during transfer".into());
        }
        let mut calls: VecDeque<_> = calls.payload_calls(shard, transport)?.collect();
        let mut assigned = self.initial_assignments(fixture, &calls)?;
        let (requests, sent, received) = self.counters();
        let mut traffic = Traffic {
            payload_calls: calls.len() as u64,
            wire_bytes: requests + sent,
            retry_slots_charged: telemetry.total_retries,
            ..Traffic::default()
        };
        let mut pending = fixture.missing.clone();
        let mut attempts = BTreeMap::new();
        let mut prefixes = BTreeMap::new();
        let mut verified_intervals = Vec::new();
        let metadata =
            (shard.descriptor_bytes().len() + shard.manifest().manifest_metadata_bytes()) as u64;
        let mut complete_wire = metadata;
        let pulls = std::mem::take(&mut *self.pulls.lock().expect("transfer pull log poisoned"));
        for pull in pulls {
            let provider = pull.lane.unwrap_or(traffic.interruptions);
            let expected = if self.arm == Arm::Pipeline {
                if pull.lane.is_none() || provider < traffic.interruptions {
                    return Err("unbound or stale pipeline pull".into());
                }
                if assigned[provider].is_empty() {
                    if traffic.interruptions != 1 || pull.request_bytes == 0 {
                        return Err("unexpected pipeline stream restart".into());
                    }
                    assigned[provider] = pending.clone();
                }
                &assigned[provider]
            } else {
                &pending
            };
            let cid = expected.first().ok_or("pull after completion")?.clone();
            let attempt = attempts.get(&cid).copied().unwrap_or(0);
            if !expected.iter().eq(&pull.pending)
                || pull.attempt != attempt
                || attempt > OPTIONS.intake_caps.max_retries_per_item
            {
                return Err("wrong pending CIDs or per-item retry count".into());
            }
            if pull.request_bytes > 0 {
                // A later stream open can produce the first completed pull.
                let index = calls
                    .iter()
                    .position(|call| PROVIDERS.get(provider) == Some(&call.to_host))
                    .ok_or("unobserved object request")?;
                let call = calls.remove(index).expect("matched provider request");
                pull.check_call(&call, self.arm, shard.shard_id(), provider)?;
            }
            traffic.retries += u32::from(attempt > 0);
            if attempt > 0 || pull.result.is_err() {
                traffic.duplicate_retry_bytes += pull.request_bytes + pull.sent;
            }
            // Only re-sending the same CID repeats a partial body.
            let (raw, header) = fixture.response_lengths(&cid, self.arm);
            let body = pull.sent.saturating_sub(header);
            let prefix = prefixes.entry(cid.clone()).or_insert(0);
            traffic.duplicate_body_bytes += body.min(*prefix);
            *prefix = (*prefix).max(body);
            match pull.result {
                Ok(batch) => {
                    let [item] = batch.items.as_slice() else {
                        return Err("expected one object per pull".into());
                    };
                    fixture.verify(&item.cid, &item.raw_bytes)?;
                    let peer = PROVIDERS
                        .get(provider)
                        .ok_or("object after source exhaustion")?;
                    if item.cid != cid
                        || pull.sent != raw + header
                        || pull.received != pull.sent
                        || batch.peer != Some(peer.to_peer_id())
                        || !pending.remove(&cid)
                    {
                        return Err("unexpected or duplicate transfer response".into());
                    }
                    traffic.objects_by_provider[provider] += 1;
                    traffic.verified_bytes += raw;
                    complete_wire += pull.sent;
                    if self.arm == Arm::Pipeline {
                        assigned[provider].remove(&cid);
                        for &(other, start, end) in &verified_intervals {
                            if other != provider {
                                traffic.concurrent_verified_ns +=
                                    u64::saturating_sub(end, pull.started_ns.max(start));
                            }
                        }
                        verified_intervals.push((provider, pull.started_ns, pull.finished_ns));
                    }
                }
                Err(err) if err.error == TransportError::Unreachable => {
                    if pull.sent > 0 {
                        if pull.received <= header
                            || pull.received > pull.sent
                            || body >= raw
                            || provider != traffic.interruptions
                            || err.peer != PROVIDERS.get(provider).map(|id| id.to_peer_id())
                        {
                            return Err("expected a partial object at provider loss".into());
                        }
                        traffic.partial_sent_bytes += pull.sent;
                        traffic.partial_received_bytes += pull.received;
                        traffic.interruptions += 1;
                    }
                    attempts.insert(cid, attempt + 1);
                }
                Err(err) => return Err(err.into()),
            }
        }
        if !calls.is_empty() {
            return Err("unaccounted transfer calls".into());
        }
        // The first loss reserves one retry even if the surviving provider
        // disappears before draining its own assignment. Count actual pulls
        // in the report, and check both against the shared admission cap.
        let (charged_retries, failed_intake) = if self.arm == Arm::Pipeline {
            (
                u32::from(traffic.interruptions > 0),
                traffic.partial_received_bytes,
            )
        } else {
            (traffic.retries, 0)
        };
        if charged_retries != traffic.retry_slots_charged
            || traffic.retries > charged_retries
            || charged_retries > OPTIONS.intake_caps.max_total_retries
        {
            return Err("inconsistent or over-budget transfer retries".into());
        }
        if traffic.verified_bytes + failed_intake != telemetry.object_wire_bytes
            || telemetry.wire_bytes_received != metadata + telemetry.object_wire_bytes
            || sent != complete_wire + traffic.partial_sent_bytes
            || received != complete_wire + traffic.partial_received_bytes
            || traffic.wire_bytes > OPTIONS.intake_caps.max_total_wire_bytes
        {
            return Err("inconsistent or over-budget transfer wire bytes".into());
        }
        Ok(traffic)
    }
}
