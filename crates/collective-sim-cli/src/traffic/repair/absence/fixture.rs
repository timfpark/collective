//! Eight in-memory variants of one retained edition. Freeze the reads
//! before generating any hidden events. Neither schedule nor seed enters
//! a reconciliation decision.

use collective_runtime::DeterministicRng;
use collective_sim::{HostId, Simulator};

use crate::config::{
    DatasetSpec, DepartureEventSpec, HostSelectionSpec, LoadedScenario, ScenarioManifest,
    SleepOutageSpec,
};
use crate::runner::Isolation;
use crate::scorecard::NANOS_PER_SEC as S;

use super::{Error, Json, count, digest, object, sensitivity};

pub(super) const PRIMARY: &str = "ordinary-sleep";
pub(super) const LOSS: &str = "permanent-loss";
pub(super) const CASES: [&str; 8] = [
    "always-on",
    PRIMARY,
    LOSS,
    "irregular",
    "partition",
    "second-loss",
    "interrupted",
    "no-source",
];
pub(super) const FIRST_WAKE: u64 = 270 * S;
pub(super) const HORIZON: u64 = 165 * S;

pub(super) struct Trial {
    pub manifest: ScenarioManifest,
    pub isolation: Option<Isolation>,
    pub fixed: Json,
}

fn slots(hosts: &[usize]) -> Json {
    Json::Array(hosts.iter().copied().map(count).collect())
}

impl Trial {
    pub fn new(source: &LoadedScenario, seed: u64, case: &str) -> Result<Self, Error> {
        let mut m = source.manifest.clone();
        m.name = format!("absence-{case}");
        m.max_steps = Some(1_000_000);
        m.edits.clear();
        let DatasetSpec::Dag(dag) = &mut m.dataset else {
            return Err("absence experiment requires the smoke DAG".into());
        };
        dag.initial_replica_hosts = vec![2, 4];
        let rep = m.replication.as_mut().ok_or("missing replication")?;
        rep.participating_hosts = vec![0, 2, 3, 4, 10];
        rep.announce_initial_roots = false;
        if !rep.enabled || rep.k_target != 3 || !m.edition_retirements.is_empty() {
            return Err("expected one retained edition initially at k=3".into());
        }
        let demand = sensitivity::freeze_demand(&mut m, seed, 8)?;
        let mut sleeps = Vec::new();
        let mut losses = Vec::new();
        let mut isolation = None;
        match case {
            "always-on" => {}
            PRIMARY => sleeps.extend([(120 * S, FIRST_WAKE), (330 * S, 480 * S)]),
            LOSS => losses.push((120 * S, vec![2])),
            "irregular" => {
                let mut rng = Simulator::with_seed(seed)
                    .scenario_rng()
                    .derive_chacha("absence-v1");
                sleeps.push((
                    rng.gen_range_u64(120, 161) * S,
                    rng.gen_range_u64(385, 456) * S,
                ));
            }
            "partition" => {
                isolation = Some(Isolation {
                    host: HostId::new(2),
                    start_ns: 120 * S,
                    end_ns: FIRST_WAKE,
                });
            }
            "second-loss" => {
                sleeps.push((120 * S, FIRST_WAKE));
                losses.push((220 * S, vec![4]));
            }
            "interrupted" => losses.extend([(120 * S, vec![2]), (190 * S, vec![3])]),
            "no-source" => losses.push((120 * S, vec![0, 2, 4])),
            _ => return Err("unknown absence case".into()),
        }
        let mut schedule = Vec::new();
        let end = m.windows.t_end_ns();
        m.sleep_outages = sleeps
            .into_iter()
            .map(|(start, wake)| {
                schedule.push(object([
                    ("sleep", count(2)),
                    ("at_ns", Json::uint(start)),
                    ("wake_ns", Json::uint(wake)),
                ]));
                SleepOutageSpec {
                    selection: HostSelectionSpec::Explicit(vec![2]),
                    sleep_at_ns: start,
                    duration_ns: wake - start,
                    until_ns: end,
                    repeat_interval_ns: None,
                    stagger_max_ns: 0,
                }
            })
            .collect();
        if let Some(cut) = isolation {
            schedule.push(object([
                ("isolate", Json::uint(cut.host.as_u64())),
                ("at_ns", Json::uint(cut.start_ns)),
                ("heal_ns", Json::uint(cut.end_ns)),
            ]));
        }
        m.departures = losses
            .into_iter()
            .map(|(at_ns, hosts)| {
                schedule.push(object([
                    ("lost", slots(&hosts)),
                    ("at_ns", Json::uint(at_ns)),
                    ("deadline_ns", Json::uint(at_ns + HORIZON)),
                ]));
                DepartureEventSpec {
                    selection: HostSelectionSpec::Explicit(hosts),
                    at_ns,
                    repair_horizon_ns: HORIZON,
                    k_target_override: None,
                }
            })
            .collect();
        let rep = m.replication.as_ref().expect("checked replication");
        let schedule = Json::Array(schedule);
        let fixed = object([
            ("seed", Json::uint(seed)),
            ("case", Json::string(case)),
            ("source_manifest_sha256", Json::string(&source.sha256)),
            (
                "initial_holders",
                slots(
                    &m.dataset
                        .initial_holder_hosts()
                        .into_iter()
                        .collect::<Vec<_>>(),
                ),
            ),
            ("participants", slots(&rep.participating_hosts)),
            ("configured_k", count(rep.k_target)),
            ("interval_ns", Json::uint(rep.reconcile_interval.as_nanos())),
            (
                "announce_initial_roots",
                Json::Bool(rep.announce_initial_roots),
            ),
            ("edits", count(m.edits.len())),
            ("max_steps", Json::opt_uint(m.max_steps)),
            ("t_warm_ns", Json::uint(m.windows.t_warm_ns())),
            ("t_end_ns", Json::uint(end)),
            ("read_attempts", count(demand.len())),
            ("demand_sha256", digest(&Json::Array(demand))?),
            ("schedule_sha256", digest(&schedule)?),
            ("schedule", schedule),
        ]);
        Ok(Self {
            manifest: m,
            isolation,
            fixed,
        })
    }
}
