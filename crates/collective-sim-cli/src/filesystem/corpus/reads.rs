//! FSX-03: one publisher per seed, two independent reader sessions per request.
//! The one-shot reader never sees the browsing reader's cache or Tor circuit.

mod audit;
mod pages;
mod report;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use collective_host::CachePolicy;
use collective_object::Cid;
use collective_runtime::CancellationToken;
use collective_sim::{
    FaultCallContext, FaultDecision, HostConfig, HostId, NetworkFaultHook, SimFaultAction,
    Simulator, TraceFingerprint,
};
use collective_storage::LocalStore;
use collective_transport::{TransportError, TransportKind};

use super::graph::{Graph, Objects};
use super::identity::Nodes;
use super::{Answer, Case, Error, Fault, Op, READER_BUDGET, Request, WINDOW};
use crate::filesystem::{ReadLog, Session, host};
use audit::Access;
use pages::{Schedule, Trial, wire};
#[cfg(feature = "compression-trial")]
pub(super) use report::compression;
pub(crate) use report::execute;
pub(super) use report::{adaptive, measure, retrieval_policy};

pub(super) const RETRIES: u32 = 1;
const CACHE: CachePolicy = CachePolicy::OpportunisticDurable;
pub(super) const CACHE_NAME: &str = "opportunistic_durable";
pub(super) const PHASES: [(&str, &str); 4] = [
    ("one_shot", "empty"),
    ("cold_list", "empty"),
    ("after_listing", "metadata_warm"),
    ("repeat", "retained"),
];

pub(super) struct Target {
    case: Case,
    pub(super) request: Request,
    pub(super) parent_listing: usize,
    access: Option<Access>,
}

impl Target {
    pub(super) fn lookups(&self) -> Option<&[Cid]> {
        self.access.as_ref().map(|access| access.cids.as_slice())
    }

    pub(super) fn fault_cid(&self) -> Result<&Cid, Error> {
        self.access
            .as_ref()
            .ok_or("unsupported fault target")?
            .fault_cid(self)
    }

    pub(super) fn kind(&self) -> &'static str {
        if matches!(self.case, Case::Parallel | Case::Batch) {
            match (&self.request.op, &self.request.expected, self.request.fault) {
                (Op::List(None), Answer::Listing(257, _), _) => return "listing_257",
                (Op::List(None), Answer::Listing(1, _), _) => return "one_object",
                (Op::Lookup, _, Some(Fault::Interrupt)) => return "interrupted_proof",
                (Op::Read, _, Some(Fault::Corrupt)) => return "corrupt_data",
                _ => {}
            }
        }
        self.case.operation(&self.request)
    }
}

impl Request {
    pub(super) fn kind(&self) -> &'static str {
        match (&self.op, &self.expected) {
            (Op::Lookup, Answer::Absent) if self.fault == Some(Fault::Corrupt) => "corrupt_proof",
            (Op::Lookup, Answer::Absent) if self.fault == Some(Fault::DropOnce) => "retry_proof",
            (Op::Lookup, Answer::Absent) if self.fault.is_some() => "missing_proof",
            (Op::Lookup, _) if self.fault.is_some() => "missing_file",
            (Op::Lookup, Answer::Absent) => "lookup_miss",
            (Op::Lookup, _) => "path_hit",
            (Op::List(Some(_)), _) => "first_listing",
            (Op::List(None), _) => "complete_listing",
            (Op::Read, Answer::Bytes(bytes)) if bytes.is_empty() => "empty_file",
            (Op::Read, Answer::Bytes(bytes)) if bytes.len() <= WINDOW => "first_page",
            (Op::Read, _) => "sequential_read",
            (Op::Range(_, label), _) => label,
        }
    }
}

struct Plan {
    targets: Vec<Target>,
    objects: Objects,
}

pub(super) fn targets(
    case: Case,
    requests: Vec<Request>,
    graphs: &[Option<Graph>],
) -> Result<Vec<Target>, Error> {
    // Even the cache-priming operations have answers frozen by FSX-01.
    let listings: BTreeMap<_, _> = requests
        .iter()
        .enumerate()
        .filter(|(_, r)| matches!(r.op, Op::List(None)))
        .map(|(i, r)| ((r.target, r.path.clone()), i))
        .collect();
    let mut targets = Vec::new();
    for request in requests {
        let parent = request.path.rsplit_once('/').map_or("", |(p, _)| p);
        let parent_listing = *listings
            .get(&(request.target, parent.to_owned()))
            .ok_or_else(|| format!("no parent listing for '{}'", request.path))?;
        let playback = matches!(case, Case::PersonalWeb { .. }) && matches!(request.op, Op::Read);
        let access = graphs[request.target]
            .as_ref()
            .map(|graph| Access::plan(graph, &request, playback))
            .transpose()?;
        targets.push(Target {
            case,
            request,
            parent_listing,
            access,
        });
    }
    Ok(targets)
}

impl Plan {
    fn new(case: Case, requests: Vec<Request>, graphs: Vec<Option<Graph>>) -> Result<Self, Error> {
        let targets = targets(case, requests, &graphs)?;
        let mut objects = Objects::new();
        for graph in graphs.into_iter().flatten() {
            if case == Case::Catalogs {
                // The publisher has every catalog page but no file objects.
                for cid in Nodes::read(&graph)?.pages {
                    objects
                        .entry(cid.clone())
                        .or_insert_with(|| Arc::clone(&graph.objects[&cid]));
                }
            } else {
                objects.extend(graph.objects);
            }
        }
        Ok(Self { targets, objects })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Sample {
    case: Case,
    #[cfg(feature = "compression-trial")]
    compression: bool,
    start_ns: u64,
    elapsed_ns: u64,
    first_window_ns: Option<u64>,
    failure: Option<String>,
    lookups: Vec<Cid>,
    requests: Vec<Cid>,
    local_hits: u64,
    retries: u64,
    round_trips: u64,
    corrupt_rejections: u64,
    metadata_objects: u64,
    metadata_bytes: u64,
    metadata_requests: u64,
    directory_requests: u64,
    directory_calls: Vec<u64>,
    metadata_request_bytes: u64,
    metadata_reply_bytes: u64,
    inline_payload_bytes: u64,
    leaf_payload_bytes: u64,
    remote_body_bytes: u64,
    request_bytes: u64,
    reply_bytes: u64,
    useful_bytes: u64,
    cache_bytes: u64,
    pages: Option<pages::Metrics>,
}

impl Sample {
    fn network_calls(&self) -> u64 {
        self.pages
            .as_ref()
            .map_or(self.requests.len(), |m| m.calls.len()) as u64
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Visit {
    one_shot: Option<Sample>,
    cold_list: Option<Sample>,
    after_listing: Option<Sample>,
    repeat: Option<Sample>,
}

#[derive(Debug, PartialEq, Eq)]
struct Run {
    trace: TraceFingerprint,
    visits: Vec<Visit>,
}

async fn visit(
    plan: &Plan,
    index: usize,
    cold: &Session,
    browse: &Session,
    trial: Option<&Trial>,
) -> Result<Visit, Error> {
    let target = &plan.targets[index];
    let listing = &plan.targets[target.parent_listing];
    let objects = &plan.objects;
    let one_shot = cold
        .measure(target, objects, &[], target.request.fault, trial)
        .await?;
    let cold_list = browse.measure(listing, objects, &[], None, trial).await?;
    // Do not label a subsequent attempt "warm" if its prerequisite failed.
    let mut after_listing = None;
    let mut repeat = None;
    if cold_list.failure.is_none() {
        let open = browse
            .measure(target, objects, &cold_list.lookups, None, trial)
            .await?;
        if open.failure.is_none() {
            // A complete listing can also have retained sibling pages that
            // the target's point proof never needed.
            let held = [cold_list.lookups.as_slice(), &open.lookups].concat();
            repeat = Some(browse.measure(target, objects, &held, None, trial).await?);
        }
        after_listing = Some(open);
    }
    Ok(Visit {
        one_shot: Some(one_shot),
        cold_list: Some(cold_list),
        after_listing,
        repeat,
    })
}

/// Fail the same logical step in each layout, not the same call ordinal.
/// The browsing reader and subsequent retained read stay fault-free.
pub(super) struct ObjectFault {
    reader: HostId,
    cid: Cid,
    fault: Fault,
    dropped: AtomicBool,
    interrupt: CancellationToken,
}

pub(super) fn object_fault(
    reader: HostId,
    cid: Cid,
    fault: Fault,
    interrupt: CancellationToken,
) -> Arc<ObjectFault> {
    Arc::new(ObjectFault {
        reader,
        cid,
        fault,
        dropped: AtomicBool::new(false),
        interrupt,
    })
}

impl NetworkFaultHook for ObjectFault {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        if call.from_host == self.reader
            && wire::requested(&call.op, &call.payload).is_ok_and(|cids| cids.contains(&self.cid))
        {
            FaultDecision::Inject(match self.fault {
                // Only the publisher can withhold or damage one item without
                // replacing the rest of a real multi-object reply.
                Fault::Missing | Fault::Corrupt if call.op == wire::GET_MANY => {
                    return FaultDecision::PassThrough;
                }
                Fault::Missing => SimFaultAction::Fail(TransportError::NotFound),
                Fault::Corrupt => SimFaultAction::bit_flip(0, 1),
                Fault::DropOnce if self.dropped.swap(true, Ordering::SeqCst) => {
                    return FaultDecision::PassThrough;
                }
                Fault::DropOnce => SimFaultAction::SilentDrop,
                Fault::Interrupt => {
                    self.interrupt.cancel();
                    return FaultDecision::PassThrough;
                }
            })
        } else {
            FaultDecision::PassThrough
        }
    }
}

fn run(
    sim: &mut Simulator,
    config: &HostConfig,
    transport: TransportKind,
    plan: &Arc<Plan>,
    schedule: Option<Schedule>,
) -> Result<Run, Error> {
    let source = sim.add_host(config.clone())?;
    let publisher = host(&source, RETRIES, CACHE)?;
    let store = source.store().clone();
    let archive = Arc::clone(plan);
    sim.block_on(async move {
        for (cid, bytes) in &archive.objects {
            store.put_object(cid, Arc::clone(bytes)).await?;
        }
        store.flush().await
    })??;
    if schedule != Some(Schedule::Batch) && !source.register_handler(publisher.peer_handler()) {
        return Err("could not register archive publisher".into());
    }
    let log = Arc::new(ReadLog::new(source.host_id()));
    sim.add_fault_hook(log.clone());
    let session = |sim: &mut Simulator, trial: Option<&Trial>| -> Result<Session, Error> {
        let ctx = sim.add_host(HostConfig {
            storage_budget_bytes: READER_BUDGET,
            ..config.clone()
        })?;
        if let Some(trial) = trial {
            let reader = trial.host(&ctx)?;
            Ok(Session::with_host(ctx, &source, &log, transport, reader))
        } else {
            Session::new(ctx, &source, &log, transport, RETRIES, CACHE)
        }
    };
    let mut visits = Vec::new();
    for (index, target) in plan.targets.iter().enumerate() {
        if target.access.is_none() {
            visits.push(Visit::default());
            continue;
        }
        let trial = schedule.map(Trial::new);
        let cold = session(sim, trial.as_ref())?;
        let browse = session(sim, trial.as_ref())?;
        let ids = [cold.ctx.host_id(), browse.ctx.host_id()];
        let fault = if let Some(fault) = target.request.fault {
            Some(object_fault(
                ids[0],
                target.fault_cid()?.clone(),
                fault,
                trial
                    .as_ref()
                    .map(|t| t.interrupt.clone())
                    .unwrap_or_default(),
            ))
        } else {
            None
        };
        if schedule == Some(Schedule::Batch)
            && !source.register_handler(Arc::new(wire::Publisher {
                host: publisher.peer_handler(),
                fault: fault.clone(),
            }))
        {
            return Err("could not register batch publisher".into());
        }
        let hook = fault.map(|f| sim.add_fault_hook(f));
        let data = Arc::clone(plan);
        let before_tx = schedule.map(|_| source.transport().telemetry().tx_bytes);
        let result = sim.block_on(async move {
            let result = visit(&data, index, &cold, &browse, trial.as_ref()).await;
            cold.reader.shutdown();
            browse.reader.shutdown();
            result
        })?;
        if hook.is_some_and(|id| !sim.remove_fault_hook(id)) {
            return Err("lost archive fault hook".into());
        }
        let visit =
            result.map_err(|e| format!("request {index} '{}': {e}", target.request.path))?;
        if let Some(before_tx) = before_tx {
            let mut sent = 0;
            for sample in [
                &visit.one_shot,
                &visit.cold_list,
                &visit.after_listing,
                &visit.repeat,
            ] {
                let metrics = sample
                    .as_ref()
                    .and_then(|s| s.pages.as_ref())
                    .ok_or("missing scheduled read observation")?;
                sent += metrics.publisher_tx();
            }
            if source.transport().telemetry().tx_bytes - before_tx != sent {
                return Err("page ledger disagrees with publisher traffic".into());
            }
        }
        visits.push(visit);
        for id in ids {
            sim.depart_host(id)?;
        }
    }
    publisher.shutdown();
    Ok(Run {
        trace: sim.trace_fingerprint(),
        visits,
    })
}
