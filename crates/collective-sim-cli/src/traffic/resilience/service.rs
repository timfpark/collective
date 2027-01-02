//! Topology observations at every power or partition change. A failed
//! request is not evidence that an online reader has no honest route.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use collective_runtime::InstantNs;
use collective_sim::{
    FaultCallContext, FaultDecision, HostId, NetworkFaultHook, SimFaultAction, Simulator,
};

use super::fixture::{Condition, Draw, PROVIDERS};
use super::{Error, Json, SECOND, count, object};
use crate::config::ScenarioManifest;
use crate::runner::{ReadReceipt, RunError, record_fatal};
use crate::stage2::{SeedStage2Telemetry, fairness::Load, verified_durable_object};

const CUT: u64 = 30 * SECOND;
pub(crate) const ISOLATION_WINDOW: u64 = 5 * SECOND;

struct MobileLink {
    slots: BTreeSet<HostId>,
    seconds: BTreeSet<u64>,
}

impl NetworkFaultHook for MobileLink {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        if (self.slots.contains(&call.from_host) || self.slots.contains(&call.to_host))
            && self.seconds.contains(&(call.sim_time_ns / SECOND))
        {
            FaultDecision::Inject(SimFaultAction::mid_stream_drop(0))
        } else {
            FaultDecision::PassThrough
        }
    }
}

struct Snapshot {
    at: u64,
    /// None is offline; Some(false) is online with no compatible route.
    connected: Vec<Option<bool>>,
}

impl Snapshot {
    fn observe(sim: &Simulator, honest: usize) -> Result<Self, RunError> {
        let mut online = Vec::new();
        let mut links = Vec::new();
        for i in 0..honest {
            let id = HostId::new(i as u64);
            online.push(sim.host_is_reachable(id)?);
            links.push((
                sim.host_network_profile(id)?,
                sim.host_reachability_mode(id)?,
            ));
        }
        let connected = links
            .iter()
            .enumerate()
            .map(|(i, (source, _))| {
                online[i].then(|| {
                    links.iter().enumerate().any(|(j, (target, reach))| {
                        let (a, b) = (HostId::new(i as u64), HostId::new(j as u64));
                        i != j
                            && online[j]
                            && !sim.is_partitioned(a, b)
                            && !sim.is_partitioned(b, a)
                            && ((source.can_dial_direct() && target.accepts_direct_inbound(*reach))
                                || (source.can_dial_tor() && target.accepts_tor_inbound(*reach)))
                    })
                })
            })
            .collect();
        Ok(Self {
            at: sim.now().as_nanos(),
            connected,
        })
    }
}

pub(crate) struct Service {
    mobile: Arc<MobileLink>,
    cut: Vec<HostId>,
    heal: Option<u64>,
    samples: Arc<Mutex<Vec<Snapshot>>>,
    pub(super) reads: Vec<ReadReceipt>,
    pub(super) free_at_end: Vec<usize>,
    pub(super) final_min_copies: Option<u64>,
}

impl Condition {
    fn partition(self, draw: &Draw) -> Result<(Vec<HostId>, Option<u64>), Error> {
        let slot = |i: usize| HostId::new(i as u64);
        Ok(match self {
            Condition::Interruption => {
                let reader = draw
                    .manifest
                    .hosts
                    .honest_hosts
                    .iter()
                    .find(|h| {
                        h.cohort.as_deref() == Some("nat_broadband") && h.storage_budget_bytes == 0
                    })
                    .ok_or("missing outbound reader")?;
                (vec![slot(reader.index)], Some(46 * SECOND))
            }
            Condition::ProviderLoss => (PROVIDERS.map(slot).to_vec(), Some(135 * SECOND)),
            _ => (Vec::new(), None),
        })
    }

    pub(crate) fn connectivity(self, draw: &Draw, rows: Vec<Json>) -> Result<Json, Error> {
        let (cut, heal) = self.partition(draw)?;
        Ok(connectivity(&cut, heal, rows))
    }
}

fn connectivity(cut: &[HostId], heal: Option<u64>, rows: Vec<Json>) -> Json {
    object([
        ("window_ns", Json::uint(ISOLATION_WINDOW)),
        (
            "partitioned_slots",
            Json::Array(cut.iter().map(|h| Json::uint(h.as_u64())).collect()),
        ),
        ("cut_ns", Json::opt_uint(heal.map(|_| CUT))),
        ("heal_ns", Json::opt_uint(heal)),
        ("per_host", Json::Array(rows)),
    ])
}

impl Service {
    pub(super) fn new(draw: &Draw, condition: Condition) -> Result<Self, Error> {
        let mobile = MobileLink {
            slots: draw
                .manifest
                .hosts
                .honest_hosts
                .iter()
                .filter(|h| h.cohort.as_deref() == Some("mobile"))
                .map(|h| HostId::new(h.index as u64))
                .collect(),
            seconds: draw.mobile_loss_seconds.clone(),
        };
        let (cut, heal) = condition.partition(draw)?;
        Ok(Self {
            mobile: Arc::new(mobile),
            cut,
            heal,
            samples: Arc::default(),
            reads: Vec::new(),
            free_at_end: Vec::new(),
            final_min_copies: None,
        })
    }

    pub(crate) fn schedule(
        &self,
        sim: &mut Simulator,
        manifest: &ScenarioManifest,
        fatal: &Arc<Mutex<Option<RunError>>>,
    ) -> Result<(), RunError> {
        sim.add_fault_hook(self.mobile.clone());
        let n = manifest.hosts.honest_hosts.len();
        let initial = sim
            .host_store(HostId::new(PROVIDERS[0] as u64))?
            .durable_object_cids();
        let mut instants = BTreeSet::from([manifest.windows.t_warm_ns(), CUT]);
        instants.extend(self.heal);
        instants.extend(manifest.departures.iter().map(|d| d.at_ns));
        for at in instants {
            let cut = self.cut.clone();
            let heal = self.heal == Some(at);
            let initial = initial.clone();
            let samples = self.samples.clone();
            let fatal = fatal.clone();
            sim.schedule_action_at(InstantNs::from_nanos(at), move |sim| {
                let mut observe = || -> Result<Snapshot, RunError> {
                    if at == CUT {
                        for id in PROVIDERS {
                            let store = sim.host_store(HostId::new(id as u64))?;
                            if initial.is_empty()
                                || initial
                                    .iter()
                                    .any(|cid| verified_durable_object(&store, cid).is_none())
                            {
                                return Err(RunError::new(
                                    "missing verified provider before shared loss",
                                ));
                            }
                        }
                        if !cut.is_empty() {
                            let others: Vec<_> = sim
                                .host_ids()
                                .into_iter()
                                .filter(|id| !cut.contains(id))
                                .collect();
                            sim.partition_groups(&cut, &others)?;
                        }
                    } else if heal {
                        sim.heal_all_partitions();
                    }
                    Snapshot::observe(sim, n)
                };
                match observe() {
                    Ok(sample) => samples.lock().expect("service samples").push(sample),
                    Err(err) => record_fatal(&fatal, err),
                }
            })?;
        }
        Ok(())
    }

    /// A post-deadline inventory is diagnostic only. Never move the repair
    /// deadline or give a name, announcement or non-honest slot copy credit.
    pub(crate) fn finish(
        &mut self,
        sim: &Simulator,
        stage: &SeedStage2Telemetry,
        mut receipts: Vec<ReadReceipt>,
    ) -> Result<(), RunError> {
        receipts.sort_by_key(|r| r.seq);
        self.reads = receipts;
        let mut stores = Vec::new();
        for &slot in stage.per_host_window_wire.keys() {
            let id = HostId::new(slot);
            self.free_at_end.push(
                sim.host_outbound_available_permits(id)?
                    .ok_or_else(|| RunError::new("unbounded service caller"))?,
            );
            if !sim.host_state(id)?.is_departed() {
                stores.push(sim.host_store(id)?);
            }
        }
        self.final_min_copies = stage
            .editions
            .iter()
            .flat_map(|e| e.occurrence_paths.iter().flatten())
            .map(|cid| {
                stores
                    .iter()
                    .filter(|s| verified_durable_object(s, cid).is_some())
                    .count() as u64
            })
            .min();
        Ok(())
    }

    pub(super) fn isolation(&self, hosts: &[Load], start: u64, end: u64) -> Result<Json, Error> {
        let samples = self.samples.lock().expect("service samples");
        if samples.first().map(|s| s.at) != Some(start) {
            return Err("missing opening connectivity snapshot".into());
        }
        let mut rows = Vec::new();
        for (id, host) in hosts.iter().enumerate().filter(|(_, h)| h.slot.honest) {
            let mut online = 0;
            let mut intervals = Vec::new();
            let mut since = None;
            for (i, sample) in samples.iter().enumerate() {
                let next = samples.get(i + 1).map_or(end, |s| s.at);
                let connected = sample.connected.get(id).ok_or("missing honest slot")?;
                if connected.is_some() {
                    online += next - sample.at;
                }
                if *connected == Some(false) {
                    since.get_or_insert(sample.at);
                } else if let Some(begin) = since.take() {
                    intervals.push((begin, sample.at));
                }
            }
            if let Some(begin) = since {
                intervals.push((begin, end));
            }
            if online != host.measured.online_ns {
                return Err("connectivity and sender timelines disagree".into());
            }
            rows.push(object([
                ("host", count(id)),
                ("online_ns", Json::uint(online)),
                ("right_censored", Json::Bool(since.is_some())),
                (
                    "isolated_intervals_ns",
                    Json::Array(
                        intervals
                            .into_iter()
                            .map(|(a, b)| Json::Array(vec![Json::uint(a), Json::uint(b)]))
                            .collect(),
                    ),
                ),
            ]));
        }
        Ok(connectivity(&self.cut, self.heal, rows))
    }
}
