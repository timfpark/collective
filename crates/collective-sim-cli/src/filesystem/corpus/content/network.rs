//! Replay the simulator's single-CID GetObject exchange. Its ordinary object
//! store verifies draft CIDs only, so keep both arms in identical checked maps.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::{GetObjectRequest, OP_GET_OBJECT, encode_get_object_request_with_policy};
use collective_object::{Cid, FormatPolicy, verify_and_decode_envelope};
use collective_runtime::{BoxFuture, Clock};
use collective_sim::{HostConfig, HostContext, Simulator};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerContext, PeerHandler, PeerId,
    PeerTransport, TransportError, TransportKind,
};

use super::super::{READER_BUDGET, graph::Objects};
use super::fixture::{BOUNDS, Read, STAGES, Source, Trial, read};
use super::{Error, Json, object};
use crate::filesystem::ReadLog;
use crate::read_sim::Links;
use crate::suite::DEFAULT_PR_SMOKE_SEEDS;

struct Provider {
    objects: Objects,
    policy: FormatPolicy,
}

impl PeerHandler for Provider {
    fn handle_request<'a>(
        &'a self,
        _: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if op != OP_GET_OBJECT {
                return Err(TransportError::Rejected);
            }
            let get = GetObjectRequest::decode_with_policy(&payload, self.policy)
                .map_err(|_| TransportError::Rejected)?;
            self.objects
                .get(get.cid())
                .cloned()
                .map(Bytes::from_owner)
                .ok_or(TransportError::NotFound)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}

struct Cache {
    ctx: HostContext,
    source: PeerId,
    policy: FormatPolicy,
    held: Objects,
    lookups: Vec<Cid>,
}

impl Cache {
    /// Only expand new objects: a helper starts each edit holding the complete
    /// prior edition. A range reader never follows the returned links.
    async fn fetch(&mut self, cid: &Cid) -> Result<Vec<Cid>, Error> {
        if self.held.contains_key(cid) {
            return Ok(Vec::new());
        }
        cid.check_verifiable(self.policy)?;
        if self.held.len() >= READER_BUDGET as usize / BOUNDS.max_raw_object_bytes {
            return Err("content cache exceeds object budget".into());
        }
        let request = encode_get_object_request_with_policy(
            &GetObjectRequest::new(cid.clone()),
            self.policy,
        )?;
        let opts = CallOptions::default().with_idempotent(true);
        let raw = self
            .ctx
            .transport()
            .request(&self.source, OP_GET_OBJECT, request, opts)
            .await?;
        let envelope = verify_and_decode_envelope(cid, &raw, &BOUNDS, self.policy)?;
        self.held.insert(cid.clone(), Arc::from(raw.as_ref()));
        Ok(envelope.into_parts().1)
    }

    async fn retain(&mut self, root: &Cid) -> Result<(), Error> {
        let mut pending = vec![root.clone()];
        while let Some(cid) = pending.pop() {
            pending.extend(self.fetch(&cid).await?);
        }
        Ok(())
    }
}

impl Source for &mut Cache {
    async fn load(&mut self, cid: &Cid) -> Result<Arc<[u8]>, Error> {
        self.fetch(cid).await?;
        self.lookups.push(cid.clone());
        Ok(self.held[cid].clone())
    }
}

enum Step {
    Open { query: Read, retained: bool },
    Retain(usize),
}

async fn measure(
    client: &mut Cache,
    trial: &Trial,
    step: Step,
    log: &ReadLog,
    transport: TransportKind,
) -> Result<Json, Error> {
    let mut expected = BTreeSet::new();
    let first = &trial.editions[0];
    client.lookups.clear();
    let before = client.ctx.transport().telemetry();
    let start = client.ctx.clock().now();
    let useful = match step {
        Step::Open { query, .. } => {
            let bytes = read(trial.arm, &first.root, query, &mut *client).await?;
            if bytes != trial.workload.expected(0, query) {
                return Err("incorrect simulated file read".into());
            }
            expected.extend(first.path.objects.keys());
            if matches!(query, Read::Whole) {
                expected.insert(trial.tail());
            }
            bytes.len()
        }
        Step::Retain(i) => {
            let edition = &trial.editions[i];
            client.retain(edition.root.cid()).await?;
            expected.extend(edition.path.objects.keys());
            if i == 0 {
                expected.extend(trial.shared.batch.objects.keys());
            }
            trial.workload.useful_write_bytes(i)
        }
    };
    let elapsed = client.ctx.clock().now().as_nanos() - start.as_nanos();
    let after = client.ctx.transport().telemetry();
    let calls = log.take_requests(&client.ctx, transport)?;
    let verified = match step {
        Step::Open { .. } => &client.lookups,
        Step::Retain(_) => &calls,
    };
    let raw_bytes: u64 = expected
        .iter()
        .map(|cid| trial.objects[*cid].len() as u64)
        .sum();
    let request_bytes = after.tx_bytes - before.tx_bytes;
    let reply_bytes = after.rx_bytes - before.rx_bytes;
    let retained = matches!(step, Step::Open { retained: true, .. });
    if verified.iter().collect::<BTreeSet<_>>() != expected
        || verified.len() != expected.len()
        || after.requests_sent - before.requests_sent != calls.len() as u64
        || (retained && (before != after || !calls.is_empty()))
        || (!retained && (&calls != verified || reply_bytes != raw_bytes))
    {
        return Err("unrelated, missing or repeated content traffic".into());
    }
    Ok(object([
        ("useful_bytes", Json::uint(useful as u64)),
        ("verified_objects", Json::uint(verified.len() as u64)),
        ("verified_raw_bytes", Json::uint(raw_bytes)),
        ("requests", Json::uint(calls.len() as u64)),
        ("request_bytes", Json::uint(request_bytes)),
        ("reply_bytes", Json::uint(reply_bytes)),
        ("wire_bytes", Json::uint(request_bytes + reply_bytes)),
        ("latency_ns", Json::uint(elapsed)),
    ]))
}

pub(super) fn run(
    sim: &mut Simulator,
    config: &HostConfig,
    transport: TransportKind,
    trial: Arc<Trial>,
) -> Result<Json, Error> {
    let source = sim.add_host(config.clone())?;
    let policy = trial.arm.policy();
    let log = Arc::new(ReadLog::with_policy(source.host_id(), policy));
    sim.add_fault_hook(log.clone());
    if !source.register_handler(Arc::new(Provider {
        objects: trial.objects.clone(),
        policy,
    })) {
        return Err("cannot register content provider".into());
    }
    let mut new_cache = || -> Result<_, Error> {
        Ok(Cache {
            ctx: sim.add_host(config.clone())?,
            source: source.peer_id().clone(),
            policy,
            held: Objects::new(),
            lookups: Vec::new(),
        })
    };
    let whole = new_cache()?;
    let range = new_cache()?;
    let mut helper = new_cache()?;
    let observations = sim.block_on(async move {
        let mut results = BTreeMap::new();
        for (name, query, mut client) in
            [("whole", Read::Whole, whole), ("range", Read::Range, range)]
        {
            for (phase, retained) in [("cold", false), ("retained", true)] {
                let step = Step::Open { query, retained };
                let sample = measure(&mut client, &trial, step, &log, transport).await?;
                results.insert(format!("{phase}_{name}"), sample);
            }
        }
        for (i, stage) in STAGES.into_iter().enumerate() {
            let sample = measure(&mut helper, &trial, Step::Retain(i), &log, transport).await?;
            results.insert(format!("copy_{stage}"), sample);
        }
        if helper.held != trial.objects {
            return Err("helper did not retain the exact union".into());
        }
        trial.verify_retained(&helper.held)?;
        Ok::<_, Error>(Json::Object(results))
    })??;
    Ok(object([
        (
            "trace_fingerprint",
            Json::string(sim.trace_fingerprint().to_hex()),
        ),
        ("observations", observations),
    ]))
}

pub fn simulate(links: &Links, trial: &Arc<Trial>) -> Result<Json, Error> {
    let mut profiles = BTreeMap::new();
    for (name, transport) in links.profiles() {
        let (_, config) = links.broadband(name, READER_BUDGET)?;
        let mut runs = Vec::new();
        for seed in DEFAULT_PR_SMOKE_SEEDS {
            let replay = || {
                run(
                    &mut Simulator::with_seed(seed),
                    &config,
                    transport,
                    trial.clone(),
                )
            };
            let first = replay()?;
            if first != replay()? {
                return Err(format!("{name}/{seed}: content replay mismatch").into());
            }
            runs.push(object([("seed", Json::uint(seed)), ("run", first)]));
        }
        profiles.insert(name.into(), Json::Array(runs));
    }
    Ok(Json::Object(profiles))
}
