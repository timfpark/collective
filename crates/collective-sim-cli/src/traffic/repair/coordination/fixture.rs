//! A nine-minute slice around the HE-08 campus loss. Only the driver sees
//! the calendar. Both office machines start the ordinary timer together.

use collective_runtime::DurationNs;
use collective_sim::HostId;

use super::{Error, Json, count, digest, freeze_demand, object};
use crate::config::{
    DatasetSpec, DepartureEventSpec, EditTargetSpec, HostSelectionSpec, LoadedScenario,
    ScenarioManifest, SleepOutageSpec,
};
use crate::runner::{Isolation, calendar::population};
use crate::scorecard::NANOS_PER_SEC as S;

pub(super) const DESKTOPS: [usize; 2] = [2, 3];
pub(super) const CONTRIBUTORS: [usize; 5] = [0, 2, 3, 4, 6];
pub(super) const CASES: [&str; 13] = [
    "simultaneous",
    "shifted",
    "asymmetric",
    "delayed",
    "interrupted",
    "abandoned",
    "no-room",
    "misleading",
    "return",
    "partition",
    "second-loss",
    "last-source",
    "edit",
];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Fault {
    None,
    Asymmetric,
    Delayed,
    Interrupted(u64),
    Misleading,
    Return,
}

pub(super) struct Trial {
    pub manifest: ScenarioManifest,
    pub fixed: Json,
    pub isolation: Option<Isolation>,
    pub fault: Fault,
}

impl Trial {
    pub fn new(source: &LoadedScenario, seed: u64, case: &str) -> Result<Self, Error> {
        let window = population::loss_window(seed, case == "shifted")?;
        let mut m = source.manifest.clone();
        m.name = format!("coordination-{case}");
        m.max_steps = Some(100_000);
        m.hosts.honest_hosts.truncate(7);
        let hosts = &mut m.hosts.honest_hosts;
        hosts[1].cohort = Some("broadband".into());
        hosts[5].cohort = Some("mobile".into());
        for (slot, (link, bytes)) in [2, 3, 4, 6].into_iter().zip(window.contributors) {
            hosts[slot].cohort = Some(link.into());
            hosts[slot].storage_budget_bytes = bytes;
        }
        let DatasetSpec::Dag(dag) = &mut m.dataset else {
            return Err("coordination requires the smoke DAG".into());
        };
        dag.depth = 1;
        dag.leaf_count = 2;
        dag.initial_replica_hosts = vec![4, 6];
        let rep = m.replication.as_mut().ok_or("missing replication")?;
        rep.participating_hosts = CONTRIBUTORS.to_vec();
        rep.announce_initial_roots = false;
        rep.initial_jitter_max = DurationNs::ZERO;
        if !rep.enabled
            || rep.k_target != 3
            || dag.initial_holder_hosts().len() != 3
            || !m.edition_retirements.is_empty()
            || m.windows.t_end_ns() != 540 * S
        {
            return Err("expected three initial copies at target".into());
        }
        let workload = m.workload.as_mut().ok_or("missing demand")?;
        workload
            .periodic
            .as_mut()
            .ok_or("missing periodic reads")?
            .reader_hosts = vec![1, 5];
        workload
            .random
            .as_mut()
            .ok_or("missing random reads")?
            .reader_hosts = vec![1, 5];
        let demand = freeze_demand(&mut m, seed, 5)?;
        let loss = |host, at_ns| DepartureEventSpec {
            selection: HostSelectionSpec::Explicit(vec![host]),
            at_ns,
            repair_horizon_ns: 165 * S,
            k_target_override: None,
        };
        let sleep = |host, start, end| SleepOutageSpec {
            selection: HostSelectionSpec::Explicit(vec![host]),
            sleep_at_ns: start,
            duration_ns: end - start,
            until_ns: m.windows.t_end_ns(),
            repeat_interval_ns: None,
            stagger_max_ns: 0,
        };
        m.departures = vec![loss(4, 120 * S)];
        m.sleep_outages.clear();
        for (host, awake) in DESKTOPS.into_iter().zip(window.desktops_awake) {
            if !awake {
                m.sleep_outages.push(sleep(host, 0, m.windows.t_end_ns()));
            }
        }
        if case == "edit" {
            m.edits.truncate(1);
            let edit = m.edits.first_mut().ok_or("missing smoke edit")?;
            edit.at_ns = 390 * S;
            edit.target = EditTargetSpec::LeafIndex(0);
        } else {
            m.edits.clear();
        }
        let mut isolation = None;
        let mut fault = Fault::None;
        match case {
            "simultaneous" | "shifted" | "edit" => {}
            "asymmetric" => fault = Fault::Asymmetric,
            "delayed" => fault = Fault::Delayed,
            "interrupted" => {
                fault = Fault::Interrupted(2);
                m.departures.push(loss(2, 202 * S));
            }
            "abandoned" => {
                fault = Fault::Interrupted(3);
                m.departures.push(loss(3, 186 * S));
            }
            "no-room" => m.hosts.honest_hosts[3].storage_budget_bytes = 128,
            "misleading" => fault = Fault::Misleading,
            "return" => {
                m.departures.clear();
                m.sleep_outages.push(sleep(4, 120 * S, 183 * S));
                fault = Fault::Return;
            }
            "partition" => {
                m.departures.clear();
                isolation = Some(Isolation {
                    host: HostId(4),
                    start_ns: 120 * S,
                    end_ns: 205 * S,
                });
            }
            "second-loss" => m.departures.push(loss(6, 184 * S)),
            "last-source" => m.departures[0].selection = HostSelectionSpec::Explicit(vec![4, 6]),
            _ => return Err("unknown coordination case".into()),
        }
        let fixed = object([
            ("case", Json::string(case)),
            ("seed", Json::uint(seed)),
            ("population_sha256", Json::string(window.schedule_sha256)),
            (
                "desktops_awake",
                Json::Array(window.desktops_awake.map(Json::Bool).into()),
            ),
            ("read_attempts", count(demand.len())),
            ("demand_sha256", digest(&Json::Array(demand))?),
            ("edit_count", count(m.edits.len())),
            (
                "budgets_bytes",
                Json::Array(
                    m.hosts
                        .honest_hosts
                        .iter()
                        .map(|h| Json::uint(h.storage_budget_bytes))
                        .collect(),
                ),
            ),
        ]);
        Ok(Self {
            manifest: m,
            fixed,
            isolation,
            fault,
        })
    }
}
