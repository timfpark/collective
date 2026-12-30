//! FSX-03: one publisher per seed, two independent reader sessions per request.
//! The one-shot reader never sees the browsing reader's cache or Tor circuit.

mod audit;
mod report;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use collective_host::{CachePolicy, GetObjectRequest, OP_GET_OBJECT};
use collective_object::Cid;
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
pub(crate) use report::execute;
pub(super) use report::measure;

pub(super) const RETRIES: u32 = 1;
const CACHE: CachePolicy = CachePolicy::OpportunisticDurable;
pub(super) const CACHE_NAME: &str = "opportunistic_durable";
pub(super) const PHASES: [(&str, &str); 4] = [
    ("one_shot", "empty"),
    ("cold_list", "empty"),
    ("after_listing", "metadata_warm"),
    ("repeat", "retained"),
];

struct Target {
    case: Case,
    request: Request,
    parent_listing: usize,
    access: Option<Access>,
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

impl Plan {
    fn new(case: Case, requests: Vec<Request>, graphs: Vec<Option<Graph>>) -> Result<Self, Error> {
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
            let access = graphs[request.target]
                .as_ref()
                .map(|graph| Access::plan(graph, &request))
                .transpose()?;
            targets.push(Target {
                case,
                request,
                parent_listing,
                access,
            });
        }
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
) -> Result<Visit, Error> {
    let target = &plan.targets[index];
    let listing = &plan.targets[target.parent_listing];
    let objects = &plan.objects;
    let one_shot = cold
        .measure(target, objects, &[], target.request.fault)
        .await?;
    let cold_list = browse.measure(listing, objects, &[], None).await?;
    // Do not label a subsequent attempt "warm" if its prerequisite failed.
    let mut after_listing = None;
    let mut repeat = None;
    if cold_list.failure.is_none() {
        let open = browse
            .measure(target, objects, &cold_list.lookups, None)
            .await?;
        if open.failure.is_none() {
            // A complete listing can also have retained sibling pages that
            // the target's point proof never needed.
            let held = [cold_list.lookups.as_slice(), &open.lookups].concat();
            repeat = Some(browse.measure(target, objects, &held, None).await?);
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
struct LastObjectFault {
    reader: HostId,
    cid: Cid,
    fault: Fault,
    dropped: AtomicBool,
}

impl NetworkFaultHook for LastObjectFault {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        if call.from_host == self.reader
            && call.op == OP_GET_OBJECT
            && GetObjectRequest::decode(&call.payload).is_ok_and(|r| r.cid() == &self.cid)
        {
            FaultDecision::Inject(match self.fault {
                Fault::Missing => SimFaultAction::Fail(TransportError::NotFound),
                Fault::Corrupt => SimFaultAction::bit_flip(0, 1),
                Fault::DropOnce if self.dropped.swap(true, Ordering::SeqCst) => {
                    return FaultDecision::PassThrough;
                }
                Fault::DropOnce => SimFaultAction::SilentDrop,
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
    if !source.register_handler(publisher.peer_handler()) {
        return Err("could not register archive publisher".into());
    }
    let log = Arc::new(ReadLog::new(source.host_id()));
    sim.add_fault_hook(log.clone());
    let session = |sim: &mut Simulator| -> Result<Session, Error> {
        let ctx = sim.add_host(HostConfig {
            storage_budget_bytes: READER_BUDGET,
            ..config.clone()
        })?;
        Session::new(ctx, &source, &log, transport, RETRIES, CACHE)
    };
    let mut visits = Vec::new();
    for (index, target) in plan.targets.iter().enumerate() {
        let Some(access) = &target.access else {
            visits.push(Visit::default());
            continue;
        };
        let cold = session(sim)?;
        let browse = session(sim)?;
        let ids = [cold.ctx.host_id(), browse.ctx.host_id()];
        let hook = target.request.fault.map(|fault| {
            sim.add_fault_hook(Arc::new(LastObjectFault {
                reader: ids[0],
                cid: access
                    .cids
                    .last()
                    .expect("verified path includes root")
                    .clone(),
                fault,
                dropped: AtomicBool::new(false),
            }))
        });
        let data = Arc::clone(plan);
        let result = sim.block_on(async move {
            let result = visit(&data, index, &cold, &browse).await;
            cold.reader.shutdown();
            browse.reader.shutdown();
            result
        })?;
        if hook.is_some_and(|id| !sim.remove_fault_hook(id)) {
            return Err("lost archive fault hook".into());
        }
        visits.push(result.map_err(|e| format!("request {index} '{}': {e}", target.request.path))?);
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
