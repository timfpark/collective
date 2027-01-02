//! HE-06 small objects and offered reads. Only the driver knows which
//! computer will lose its root table, leave, sleep or miss an update.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, OnceLock};

use collective_host::{Host, HostProtocolStateDiagnostics};
use collective_runtime::{DurationNs, InstantNs, TaskGroup, TaskGroupHandle};
use collective_sim::{HostId, Simulator};
use collective_transport::PeerHandler;

use super::{Error, Json, count, cpu::Cpu, digest};
use crate::config::{
    DatasetSpec, DepartureEventSpec, HostSelectionSpec, LoadedScenario, ReadTarget,
    ReaderInitialCache, ScenarioManifest, SleepOutageSpec, WorkloadSpec,
};
use crate::runner::{Isolation, RunError, record_fatal, seeded_requests};
use crate::scorecard::NANOS_PER_SEC;

pub(super) const HOSTS: usize = 5;
pub(super) const MATCHED: usize = 16;
pub(super) const CASES: [&str; 5] = [
    "identical",
    "sparse-delta",
    "high-churn",
    "changed-epoch",
    "disconnected-rejoining",
];
const HOUR: u64 = 3600 * NANOS_PER_SEC;
pub(super) const WARM: u64 = HOUR / 2;
pub(super) const STEADY: u64 = 18 * HOUR;

pub(crate) struct Catalog {
    pub(crate) roots: usize,
    pub(super) exact: bool,
    reset: bool,
    pub(super) initial: OnceLock<Vec<HostProtocolStateDiagnostics>>,
    pub(super) cpu: [Cpu; HOSTS],
    pub(super) history: [Arc<AtomicU64>; HOSTS],
}

impl Catalog {
    pub(crate) fn tasks(&self, slot: usize, tasks: &TaskGroupHandle) -> TaskGroup {
        self.cpu[slot].tasks(tasks)
    }

    pub(crate) fn handler(
        &self,
        slot: usize,
        handler: Arc<dyn PeerHandler>,
    ) -> Arc<dyn PeerHandler> {
        self.cpu[slot].handler(handler)
    }

    pub(crate) fn snapshot(&self, hosts: &[Arc<Host>]) {
        self.initial
            .set(
                hosts
                    .iter()
                    .map(|h| h.protocol_state_diagnostics())
                    .collect(),
            )
            .expect("one initial inventory snapshot");
    }

    pub(crate) fn schedule(
        &self,
        sim: &mut Simulator,
        hosts: &[Arc<Host>],
        fatal: &Arc<Mutex<Option<RunError>>>,
    ) -> Result<(), RunError> {
        if self.reset {
            // A new tracking generation, not a new disk or a network identity.
            // Rediscovery must use the normal peer poll, not a driver refill.
            let host = hosts[4].clone();
            let expected = self.roots;
            let error = fatal.clone();
            sim.schedule_action_at(InstantNs::from_nanos(WARM + 4 * HOUR), move |_| {
                let roots = host.tracked_roots();
                if roots.len() != expected || !roots.iter().all(|r| host.untrack_root(r)) {
                    record_fatal(&error, RunError::new("incomplete inventory epoch reset"));
                }
            })?;
        }
        Ok(())
    }
}

pub(super) struct Fixture {
    pub manifest: ScenarioManifest,
    pub demand_sha256: Json,
    pub isolation: Option<Isolation>,
    pub catalog: Catalog,
}

impl Fixture {
    pub fn new(
        source: &LoadedScenario,
        profile: &str,
        seed: u64,
        roots: usize,
        case: &str,
    ) -> Result<Self, Error> {
        let mut m = source.manifest.clone();
        m.hosts.honest_hosts.truncate(HOSTS);
        for host in &mut m.hosts.honest_hosts {
            host.cohort = Some(
                match host.index {
                    0 | 2 | 4 => "fiber",
                    3 if profile == "dual" => "tor",
                    _ => "broadband",
                }
                .into(),
            );
        }
        m.hosts.reader_initial_cache = ReaderInitialCache::RootOnly;
        let DatasetSpec::Dag(dag) = &mut m.dataset else {
            return Err("inventory requires the public smoke DAG".into());
        };
        dag.initial_replica_hosts = vec![2, 4];
        let rep = m.replication.as_mut().ok_or("missing replication")?;
        rep.participating_hosts = (0..HOSTS).collect();
        rep.announce_initial_roots = false;
        rep.reconcile_interval = DurationNs::from_nanos(3 * HOUR);
        rep.initial_jitter_max = DurationNs::from_nanos(WARM / 2);
        rep.warmup_convergence_window = DurationNs::from_nanos(WARM);
        if !matches!(roots, 1 | MATCHED)
            || !CASES.contains(&case)
            || !rep.enabled
            || rep.k_target != 3
            || !rep.discover_roots_from_peers
            || !m.edition_retirements.is_empty()
            || !m.hostile_peers.is_empty()
            || (dag.min_leaf_bytes, dag.max_leaf_bytes, dag.leaf_count) != (1024, 1024, 8)
        {
            return Err("unexpected inventory inputs".into());
        }

        let workload = m.workload.as_mut().ok_or("missing read workload")?;
        workload
            .periodic
            .as_mut()
            .ok_or("missing periodic reads")?
            .reader_hosts = vec![1, 3];
        workload
            .random
            .as_mut()
            .ok_or("missing random reads")?
            .reader_hosts = vec![1, 3];
        let mut requests = seeded_requests(&m, seed);
        let mut demand = Vec::new();
        for request in &mut requests {
            let ReadTarget::DagLeaf { leaf_index } = request.target else {
                return Err("expected leaf reads".into());
            };
            request.at_ns = WARM + 600 * (request.at_ns - m.windows.t_warm_ns());
            demand.push(Json::Array(vec![
                Json::uint(request.at_ns),
                count(request.reader_host),
                count(leaf_index),
            ]));
        }
        m.workload = Some(WorkloadSpec {
            requests,
            periodic: None,
            random: None,
        });
        m.windows.warmup = DurationNs::from_nanos(WARM);
        m.windows.measurement = DurationNs::from_nanos(STEADY);
        m.name = format!("he-19-{roots}-{case}");
        m.max_steps = Some(1_000_000);
        m.sleep_outages.clear();
        m.departures.clear();
        let rejoin = case == "disconnected-rejoining";
        if case == "sparse-delta" || rejoin {
            m.edits.truncate(1);
            let edit = m.edits.first_mut().ok_or("missing smoke edit")?;
            edit.at_ns = WARM + 8 * HOUR;
            edit.convergence_deadline_ns = 4 * HOUR;
            edit.announce = true;
        } else {
            m.edits.clear();
        }
        if case == "high-churn" {
            m.departures.push(DepartureEventSpec {
                selection: HostSelectionSpec::Explicit(vec![4]),
                at_ns: WARM + HOUR,
                repair_horizon_ns: 7 * HOUR,
                k_target_override: None,
            });
            for hour in [2, 8] {
                m.sleep_outages.push(SleepOutageSpec {
                    selection: HostSelectionSpec::Explicit(vec![2]),
                    sleep_at_ns: WARM + hour * HOUR,
                    duration_ns: 2 * HOUR,
                    until_ns: WARM + STEADY,
                    repeat_interval_ns: None,
                    stagger_max_ns: 0,
                });
            }
        }
        Ok(Self {
            manifest: m,
            demand_sha256: digest(&Json::Array(demand))?,
            isolation: rejoin.then_some(Isolation {
                host: HostId(4),
                start_ns: WARM + 7 * HOUR,
                end_ns: WARM + 11 * HOUR,
            }),
            catalog: Catalog {
                roots,
                exact: false,
                reset: case == "changed-epoch",
                initial: OnceLock::new(),
                cpu: Default::default(),
                history: Default::default(),
            },
        })
    }
}
