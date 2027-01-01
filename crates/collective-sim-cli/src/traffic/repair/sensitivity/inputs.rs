//! Derive one retained edition and a fixed request list from the locked
//! smoke workload. Only the trial driver sees future outages or the answers.

use collective_runtime::DurationNs;
use collective_sim::DropRate;
use collective_transport::ReachabilityMode;

use super::{Error, Json, count, digest, object};
use crate::config::{
    DatasetSpec, DepartureEventSpec, HostSelectionSpec, LinkProfileConfig, LoadedLinkProfile,
    LoadedScenario, ProfileTransportMode, ReadTarget, ScenarioManifest, SleepOutageSpec,
    WorkloadSpec,
};
use crate::runner::seeded_requests;

pub(super) const CASES: [&str; 4] = ["no-churn", "sleep", "permanent-loss", "simultaneous-repair"];
pub(super) const FACTORS: [&str; 6] = [
    "latency",
    "bandwidth",
    "loss",
    "nat",
    "request-timeout",
    "reconcile-interval",
];

fn slots(ids: &[usize]) -> Json {
    Json::Array(ids.iter().copied().map(count).collect())
}

pub(super) struct Trial {
    pub seed: u64,
    pub manifest: ScenarioManifest,
    pub fixed: Json,
}

pub(in crate::traffic::repair) fn freeze_demand(
    manifest: &mut ScenarioManifest,
    seed: u64,
    spacing: u64,
) -> Result<Vec<Json>, Error> {
    let mut requests = seeded_requests(manifest, seed);
    let mut demand = Vec::new();
    let warm = manifest.windows.t_warm_ns();
    for request in &mut requests {
        let ReadTarget::DagLeaf { leaf_index } = request.target else {
            return Err("expected a DAG read".into());
        };
        if !manifest.windows.is_read_eligible(request.at_ns) {
            return Err("sensitivity requires eligible reads".into());
        }
        request.at_ns = warm + (request.at_ns - warm) * spacing;
        if !manifest.windows.is_read_eligible(request.at_ns) {
            return Err("spaced read outside measurement".into());
        }
        demand.push(Json::Array(vec![
            Json::uint(request.at_ns),
            count(request.reader_host),
            count(leaf_index),
        ]));
    }
    manifest.workload = Some(WorkloadSpec {
        requests,
        periodic: None,
        random: None,
    });
    Ok(demand)
}

impl Trial {
    pub fn new(source: &LoadedScenario, case: &str, seed: u64) -> Result<Self, Error> {
        let mut manifest = source.manifest.clone();
        manifest.name = format!("sensitivity-{case}");
        manifest.max_steps = Some(1_000_000);
        manifest.edits.clear();
        let DatasetSpec::Dag(dag) = &mut manifest.dataset else {
            return Err("sensitivity requires the smoke DAG".into());
        };
        dag.initial_replica_hosts = vec![1, 2];
        let holders = dag.initial_holder_hosts();
        let rep = manifest.replication.as_mut().ok_or("missing replication")?;
        rep.participating_hosts = vec![0, 1, 2, 3, 10];
        rep.announce_initial_roots = false;
        if !rep.enabled || holders.len() != rep.k_target || !manifest.edition_retirements.is_empty()
        {
            return Err("expected one retained edition initially at target".into());
        }

        let demand = freeze_demand(&mut manifest, seed, 1)?;

        let end = manifest.windows.t_end_ns();
        let second = 1_000_000_000;
        let loss = matches!(case, "permanent-loss" | "simultaneous-repair");
        let departure = loss.then_some(DepartureEventSpec {
            at_ns: 120 * second,
            repair_horizon_ns: 165 * second,
            selection: HostSelectionSpec::Explicit(vec![2]),
            k_target_override: None,
        });
        let outage = match case {
            "sleep" => Some((vec![2], 120 * second, 300 * second)),
            // Both spare contributors wake with a reconciliation timer overdue.
            "simultaneous-repair" => Some((vec![3, 10], 60 * second, 195 * second)),
            "no-churn" | "permanent-loss" => None,
            _ => return Err("unknown sensitivity case".into()),
        };
        let rep = manifest.replication.as_ref().expect("checked replication");
        let fixed = object([
            ("source_manifest_sha256", Json::string(&source.sha256)),
            ("case", Json::string(case)),
            ("seed", Json::uint(seed)),
            ("max_steps", Json::opt_uint(manifest.max_steps)),
            ("t_warm_ns", Json::uint(manifest.windows.t_warm_ns())),
            ("t_end_ns", Json::uint(end)),
            (
                "read_timeout_ns",
                Json::uint(manifest.windows.read_timeout.as_nanos()),
            ),
            ("read_attempts", count(demand.len())),
            ("demand_sha256", digest(&Json::Array(demand))?),
            ("edits", count(manifest.edits.len())),
            (
                "initial_holders",
                slots(&holders.into_iter().collect::<Vec<_>>()),
            ),
            ("configured_k", count(rep.k_target)),
            ("participants", slots(&rep.participating_hosts)),
            (
                "announce_initial_roots",
                Json::Bool(rep.announce_initial_roots),
            ),
            (
                "budgets_bytes",
                Json::Array(
                    manifest
                        .hosts
                        .honest_hosts
                        .iter()
                        .map(|h| Json::uint(h.storage_budget_bytes))
                        .collect(),
                ),
            ),
            (
                "sleep",
                outage.as_ref().map_or(Json::Null, |(hosts, start, wake)| {
                    object([
                        ("hosts", slots(hosts)),
                        ("at_ns", Json::uint(*start)),
                        ("wake_ns", Json::uint(*wake)),
                    ])
                }),
            ),
            (
                "departure",
                departure.as_ref().map_or(Json::Null, |d| {
                    object([
                        ("host", Json::uint(2)),
                        ("at_ns", Json::uint(d.at_ns)),
                        ("repair_horizon_ns", Json::uint(d.repair_horizon_ns)),
                    ])
                }),
            ),
        ]);
        manifest.departures = departure.into_iter().collect();
        manifest.sleep_outages = outage
            .into_iter()
            .map(|(ids, start, wake)| SleepOutageSpec {
                selection: HostSelectionSpec::Explicit(ids),
                sleep_at_ns: start,
                duration_ns: wake - start,
                stagger_max_ns: 0,
                repeat_interval_ns: None,
                until_ns: end,
            })
            .collect();
        Ok(Self {
            seed,
            manifest,
            fixed,
        })
    }
}

/// One of two calibrated controls or a single change to direct. The access
/// link is never switched to a circuit to model an individual factor.
#[derive(Clone)]
pub(super) struct Arm {
    pub profile: LinkProfileConfig,
    pub timeout: DurationNs,
    pub interval: DurationNs,
}

impl Arm {
    pub fn control(source: &LoadedScenario, link: &LoadedLinkProfile) -> Result<Self, Error> {
        let m = &source.manifest;
        if m.hosts
            .honest_hosts
            .iter()
            .any(|h| h.reachability_override.is_some() || h.link_overrides != Default::default())
            || link
                .config
                .cohorts
                .values()
                .any(|c| c.transport_mode.is_some() || c.tor_circuit.is_some())
        {
            return Err("sensitivity requires unmodified cohort links".into());
        }
        Ok(Self {
            profile: link.config.clone(),
            timeout: m.hosts.request_timeout,
            interval: m
                .replication
                .as_ref()
                .ok_or("missing replication")?
                .reconcile_interval,
        })
    }

    pub fn vary(&self, factor: &str) -> Result<Self, Error> {
        if self.profile.transport_mode != ProfileTransportMode::Direct {
            return Err("one-factor trials require direct links".into());
        }
        let mut arm = self.clone();
        match factor {
            "request-timeout" => arm.timeout = DurationNs::from_millis(15),
            "reconcile-interval" => arm.interval = DurationNs::from_secs(30),
            _ => {
                for cohort in arm.profile.cohorts.values_mut() {
                    match factor {
                        "latency" => cohort.link.base_rtt = DurationNs::from_millis(250),
                        "bandwidth" => cohort.link.uplink_bps = 256_000,
                        "loss" => cohort.link.drop_rate = DropRate::from_basis_points(500),
                        "nat" => {
                            if cohort.reachability == Some(ReachabilityMode::NatRestricted) {
                                cohort.reachability = Some(ReachabilityMode::PublicDirect);
                            }
                        }
                        _ => return Err("unknown sensitivity factor".into()),
                    }
                }
            }
        }
        Ok(arm)
    }

    pub fn parameters(&self) -> Result<Json, Error> {
        let mut cohorts = std::collections::BTreeMap::new();
        for (name, c) in &self.profile.cohorts {
            let link = c.link;
            let (_, mode) = self.profile.resolve_cohort(Some(name), None)?;
            cohorts.insert(
                name.clone(),
                object([
                    ("base_rtt_ns", Json::uint(link.base_rtt.as_nanos())),
                    ("max_jitter_ns", Json::uint(link.max_jitter.as_nanos())),
                    ("uplink_bps", Json::uint(link.uplink_bps)),
                    ("downlink_bps", Json::uint(link.downlink_bps)),
                    ("drop_rate", Json::string(link.drop_rate.to_string())),
                    ("reachability", Json::string(mode.to_string())),
                ]),
            );
        }
        let circuit = self.profile.tor_circuit;
        let tor = self.profile.transport_mode == ProfileTransportMode::Tor;
        let values = object([
            ("transport", Json::string(&self.profile.name)),
            ("cohorts", Json::Object(cohorts)),
            ("request_timeout_ns", Json::uint(self.timeout.as_nanos())),
            (
                "reconcile_interval_ns",
                Json::uint(self.interval.as_nanos()),
            ),
            (
                "tor_circuit",
                if tor {
                    object([
                        ("base_rtt_ns", Json::uint(circuit.base_rtt.as_nanos())),
                        (
                            "setup_ns",
                            Json::uint(circuit.circuit_setup_delay.as_nanos()),
                        ),
                        (
                            "setup_jitter_ns",
                            Json::uint(circuit.circuit_setup_jitter.as_nanos()),
                        ),
                        ("max_jitter_ns", Json::uint(circuit.max_jitter.as_nanos())),
                        ("per_circuit_bps", Json::uint(circuit.per_circuit_bps)),
                        ("drop_rate", Json::string(circuit.drop_rate.to_string())),
                        ("idle_expiry_ns", Json::uint(circuit.idle_expiry.as_nanos())),
                        (
                            "max_lifetime_ns",
                            Json::opt_uint(circuit.max_lifetime.map(|d| d.as_nanos())),
                        ),
                    ])
                } else {
                    Json::Null
                },
            ),
        ]);
        Ok(object([("sha256", digest(&values)?), ("values", values)]))
    }
}
