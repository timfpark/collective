//! Freeze the complete HE-06 matrix before observing a host. Parse the
//! actual derived JSON so the hashed inputs also pass normal schedule checks.

use std::collections::BTreeMap;
use std::fs;

use super::{Error, Json, PROFILES, SCENARIO, SEEDS, count, digest, object};
use crate::config::{LoadedLinkProfile, LoadedScenario, ReadTarget, ScenarioManifest, sha256_hex};
use crate::experiment::locked_dag_inputs;
use crate::runner::seeded_requests;
use crate::scorecard::NANOS_PER_SEC;
use crate::suite::{DEFAULT_PR_SMOKE_SEEDS, SuiteTier};

pub(super) const REFERENCE: &str = "full-correlated-failure";
const HOUR: u64 = 3600 * NANOS_PER_SEC;
pub(super) const WINDOW: u64 = 18 * HOUR;
const CONTRIBUTORS: &[u64] = &[0, 2, 4, 6, 7];

/// Workload and its paired control. Keep an edited, unretired twin so
/// retirement does not get credit for the cost of publishing the edit.
pub(super) const CASES: [(&str, &str); 7] = [
    ("no-event", "no-event"),
    ("sleep", "no-event"),
    ("departure", "no-event"),
    ("churn", "departure"),
    ("small-objects", "no-event"),
    ("retention-keep", "no-event"),
    ("retention-unpin", "retention-keep"),
];

fn numbers(ids: &[u64]) -> Json {
    Json::Array(ids.iter().copied().map(Json::uint).collect())
}

fn schedule(case: &str, warm: u64) -> Json {
    let at = |hours| Json::uint(warm + hours * HOUR);
    let loss = object([
        ("at_ns", at(1)),
        ("hosts", numbers(&[2])),
        ("repair_horizon_ns", Json::uint(7 * HOUR)),
    ]);
    let edit = object([
        ("at_ns", at(8)),
        ("editor_host", Json::uint(0)),
        ("leaf_index", Json::uint(2)),
        ("mutation", Json::string("in_place")),
        ("convergence_deadline_ns", Json::uint(4 * HOUR)),
    ]);
    let retire = object([
        ("at_ns", at(13)),
        ("edition", Json::uint(0)),
        ("mode", Json::string("unpin_only")),
        ("hosts", numbers(CONTRIBUTORS)),
        ("grace_period_ns", Json::uint(HOUR)),
    ]);
    let sleep = |hosts, start, wake| {
        object([
            ("hosts", numbers(hosts)),
            ("sleep_at_ns", at(start)),
            ("wake_at_ns", at(wake)),
        ])
    };
    let outages = match case {
        "sleep" => vec![sleep(&[2], 1, 5)],
        "churn" => vec![sleep(&[4, 6, 7], 2, 4), sleep(&[4, 6, 7], 8, 10)],
        _ => vec![],
    };
    let event = |on: bool, value| Json::Array(on.then_some(value).into_iter().collect());
    object([
        ("sleep_outages", Json::Array(outages)),
        (
            "departures",
            event(matches!(case, "departure" | "churn"), loss),
        ),
        ("edits", event(case.starts_with("retention-"), edit)),
        (
            "edition_retirements",
            event(case == "retention-unpin", retire),
        ),
    ])
}

pub(super) struct Plan {
    pub profiles: Vec<LoadedLinkProfile>,
    pub trials: BTreeMap<&'static str, Vec<ScenarioManifest>>,
    pub inputs: Json,
}

impl Plan {
    pub fn freeze() -> Result<Self, Error> {
        let inputs = super::super::development_inputs(&DEFAULT_PR_SMOKE_SEEDS)?;
        let full = locked_dag_inputs(SuiteTier::Full, &[REFERENCE.to_owned()], None, 1)?;
        if full.seeds != SEEDS {
            return Err("unexpected HE-06 development seeds".into());
        }
        let text = fs::read_to_string(format!("scenarios/smoke/{SCENARIO}.json"))?;
        Self::derive(
            &inputs.scenarios[SCENARIO],
            &text,
            &full.scenarios[REFERENCE],
            inputs.profiles,
        )
    }

    pub fn derive(
        source: &LoadedScenario,
        text: &str,
        clock: &LoadedScenario,
        profiles: Vec<LoadedLinkProfile>,
    ) -> Result<Self, Error> {
        let warm = clock.manifest.windows.t_warm_ns();
        let interval = clock
            .manifest
            .replication
            .as_ref()
            .ok_or("missing replication")?
            .reconcile_interval;
        if clock.manifest.windows.measurement.as_nanos() != WINDOW
            || clock.manifest.effective_k_target() != 3
            || source.manifest.effective_k_target() != 3
            || source.manifest.hosts.honest_hosts.len() != 20
            || !profiles.iter().map(|p| p.config.name.as_str()).eq(PROFILES)
        {
            return Err("unexpected HE-06 source matrix".into());
        }
        if sha256_hex(text.as_bytes()) != source.sha256 {
            return Err("smoke source changed during freeze".into());
        }
        let raw = Json::parse(text)?;
        let base = raw.as_object().ok_or("missing smoke manifest")?;
        let common = object([
            ("schema_version", Json::uint(1)),
            ("max_steps", Json::uint(1_000_000)),
            ("hosts", base["hosts"].clone()),
            (
                "windows",
                object([
                    ("warmup_ns", Json::uint(warm)),
                    ("measurement_ns", Json::uint(WINDOW)),
                    (
                        "read_timeout_ns",
                        Json::uint(source.manifest.windows.read_timeout.as_nanos()),
                    ),
                ]),
            ),
            (
                "replication",
                object([
                    ("k_target", Json::uint(3)),
                    ("participating_hosts", numbers(CONTRIBUTORS)),
                    ("volunteer_hosts", numbers(&[2])),
                    ("announce_initial_roots", Json::Bool(false)),
                    ("initial_jitter_max_ns", Json::uint(warm / 2)),
                    ("wake_jitter_max_ms", Json::uint(500)),
                    ("reconcile_interval_ns", Json::uint(interval.as_nanos())),
                ]),
            ),
        ]);
        let mut demand = Vec::new();
        for seed in SEEDS {
            let mut requests = Vec::new();
            for read in seeded_requests(&source.manifest, seed) {
                let ReadTarget::DagLeaf { leaf_index } = read.target else {
                    return Err("expected smoke DAG demand".into());
                };
                let offset = read.at_ns - source.manifest.windows.t_warm_ns();
                requests.push(object([
                    ("at_ns", Json::uint(warm + 600 * offset)),
                    ("reader_host", count(read.reader_host)),
                    ("leaf_index", count(leaf_index)),
                ]));
            }
            demand.push(object([("requests", Json::Array(requests))]));
        }
        let mut trials = BTreeMap::new();
        let mut cases = BTreeMap::new();
        for (case, control) in CASES {
            let mut dag = base["dag"].as_object().ok_or("missing smoke DAG")?.clone();
            dag.insert("initial_replica_hosts".into(), numbers(&[2]));
            if case != "small-objects" {
                dag.insert("leaf_bytes".into(), Json::uint(8192));
            }
            let mut recipe = schedule(case, warm).as_object().expect("schedule").clone();
            recipe.insert("name".into(), Json::string(format!("he-06-{case}")));
            recipe.insert("dag".into(), Json::Object(dag));
            let mut manifest = common.as_object().expect("common fields").clone();
            manifest.extend(recipe.clone());
            let mut hashes = Vec::new();
            let mut batch = Vec::new();
            for workload in &demand {
                manifest.insert("workload".into(), workload.clone());
                let bytes = Json::Object(manifest.clone()).to_canonical_compact()?;
                let trial = ScenarioManifest::parse_str(&bytes)?;
                for link in &profiles {
                    trial.validate_against_profile(&link.config)?;
                }
                hashes.push(Json::string(sha256_hex(bytes.as_bytes())));
                batch.push(trial);
            }
            cases.insert(
                case.into(),
                object([
                    ("control", Json::string(control)),
                    ("differences", Json::Object(recipe)),
                    ("ordered_manifests_sha256", digest(&Json::Array(hashes))?),
                ]),
            );
            trials.insert(case, batch);
        }
        let hashes = profiles
            .iter()
            .map(|p| (p.config.name.clone(), Json::string(&p.sha256)));
        let frozen = object([
            ("seed_ids", numbers(&SEEDS)),
            ("source_manifest_sha256", Json::string(&source.sha256)),
            ("clock_manifest_sha256", Json::string(&clock.sha256)),
            ("profiles_sha256", Json::Object(hashes.collect())),
            ("common", common),
            ("ordered_demand_sha256", digest(&Json::Array(demand))?),
            ("cases", Json::Object(cases)),
        ]);
        Ok(Self {
            profiles,
            trials,
            inputs: frozen,
        })
    }
}
