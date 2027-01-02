//! One bounded household timeline per build, schedule, profile, arm and seed.
//! All read, repair and contributor rows project that same checked observation.

mod audit;

use std::collections::BTreeMap;

use super::plan::{Metric, Plan, Schedule, Source, Suite};
use super::report::Build;
use super::{Error, Json, digest, fairness, object, profile, sha256_hex};
use crate::compare::MetricDirection::{HigherIsBetter, LowerIsBetter};
use crate::compare::MetricUnit;
use crate::config::LinkProfileConfig;
use crate::filesystem::corpus::homes::{self, ARMS, Arm, CUT, GAP};
use crate::hosting::personal_web::workload::{DEVICES, HOMES, N, Workload, disk_names};
use crate::scorecard::{SIMULATOR_VERSION, is_percentile_censored, nearest_rank_u64};

pub(super) const ID: &str = "personal-web-v1";
pub(super) const LIMITATIONS: &str = "Bounded generated public files in memory only. Fewer bytes with failed reads or late repairs are not gains. No monthly projection, private backup or physical durability claim.";
const SUCCESS: &str = "file_read_success_rate";
const REQUESTS: &str = "read_requests";
const AMPLIFICATION: &str = "read_bandwidth_amplification";
const RECOVERY: &str = "blog_repaired_by_deadline";

pub(super) fn plan(suite: Suite) -> Result<Plan, Error> {
    let inputs = suite.inputs();
    let small = suite == Suite::PrSmoke;
    let fixture = homes::fixture(small)?;
    let mut metrics = Vec::new();
    for &name in inputs.required_profiles() {
        let profile_sha256 = sha256_hex(profile(name)?.as_bytes());
        for arm in ARMS {
            let read = Metric {
                dimension: "opening_speed",
                name: SUCCESS,
                source: Source::Simulated(name),
                cohort: None,
                arm: Some(arm.name),
                definition_id: "personal_web.reads.v1",
                definition: "Verified byte answers / all scheduled file opens, including unavailable paths",
                population: "original and corrected posts, photo and crossing video ranges",
                window: "offline, reconnected and after loss; 0..180 s",
                exclusions: None,
                unit: MetricUnit::Rate,
                direction: HigherIsBetter,
                percentile: None,
                min_abs: None,
                min_rel: None,
                schedule: Schedule::Due {
                    checks: fixture.file_attempts(),
                },
                trial_ids: &[],
                profile_sha256: profile_sha256.clone(),
                rebaseline_id: ID,
                amendment: Some("adr-0034"),
                baseline_ref: None,
                limits: None,
            };
            metrics.push(read.clone());
            for (name, p) in [("verified_open_p50_ms", 50), ("verified_open_p95_ms", 95)] {
                metrics.push(Metric {
                    name,
                    percentile: Some(p),
                    definition_id: "personal_web.open.v1",
                    definition: "Time through remote verification; censor against all scheduled opens",
                    unit: MetricUnit::Milliseconds,
                    direction: LowerIsBetter,
                    ..read.clone()
                });
            }
            metrics.extend([
                Metric {
                    name: REQUESTS,
                    definition_id: "personal_web.requests.v1",
                    definition: "Outbound requests on every attempt, including misses and failed routes",
                    population: "all opens and absence proofs",
                    schedule: Schedule::Due { checks: fixture.attempts() as u64 },
                    unit: MetricUnit::Count,
                    direction: LowerIsBetter,
                    ..read.clone()
                },
                Metric {
                    name: AMPLIFICATION,
                    definition_id: "personal_web.amplification.v1",
                    definition: "Sender wire bytes for all file attempts / remotely verified file bytes",
                    unit: MetricUnit::Ratio,
                    direction: LowerIsBetter,
                    ..read.clone()
                },
                Metric {
                    dimension: "durability",
                    name: RECOVERY,
                    definition_id: "personal_web.repair.v1",
                    definition: "Both blog citations flushed on two disks across the original sites by the deadline",
                    population: "one scheduled loss",
                    window: "120..121 s; later restoration is not a completion",
                    schedule: Schedule::Due { checks: 1 },
                    ..read.clone()
                },
            ]);
            for &home in &HOMES[..arm.sites() as usize] {
                let checks = DEVICES[..arm.disks]
                    .iter()
                    .filter(|d| HOMES[d.home] == home)
                    .count() as u64;
                for (name, p) in [
                    ("capacity_share_p10", Some(10)),
                    ("capacity_share_p50", Some(50)),
                    ("capacity_share_p90", Some(90)),
                    ("busiest_capacity_adjusted_share", None),
                ] {
                    metrics.push(Metric {
                        dimension: "fairness",
                        name,
                        cohort: Some(home),
                        definition_id: "fairness.share.v1",
                        definition: "Contributor egress share / online upload capacity share; community denominators",
                        population: "inbound contributors in this home, including idle disks",
                        exclusions: Some("zero budget, offline, unreachable or no finite uplink"),
                        window: "0..180 s including sync, failed calls and repair",
                        unit: MetricUnit::Ratio,
                        direction: if p == Some(10) { HigherIsBetter } else { LowerIsBetter },
                        percentile: p,
                        schedule: Schedule::Due { checks },
                        ..read.clone()
                    });
                }
            }
        }
    }
    let household = Workload::new()?.input_sha256;
    let schedule = digest(&fixture.description)?;
    let placement = digest(&Json::Array(
        ARMS.into_iter()
            .map(|arm| fixture.placement(arm))
            .collect::<Result<_, _>>()?,
    ))?;
    Ok(Plan {
        id: ID,
        family: "personal-web",
        owner: "simulation",
        task: "verified-household-paths-v1",
        suite,
        seed_set: inputs.default_seed_set_id(),
        seeds: inputs.default_seeds(),
        simulator: SIMULATOR_VERSION,
        workload_sha256: digest(&object([
            ("household", Json::string(&household)),
            ("operations", Json::string(&schedule)),
            ("placement", Json::string(&placement)),
        ]))?,
        inputs: [
            ("he11", household),
            ("w1", fixture.workload.clone()),
            ("schedule", schedule),
            ("placement", placement),
        ]
        .into(),
        metrics,
        observe: if small {
            observe::<true>
        } else {
            observe::<false>
        },
    })
}

fn links(metric: &Metric) -> Result<LinkProfileConfig, Error> {
    let Source::Simulated(name) = metric.source else {
        return Err(GAP.into());
    };
    let source = profile(name)?;
    let links = LinkProfileConfig::parse_str(source)?;
    if links.name != name || sha256_hex(source.as_bytes()) != metric.profile_sha256 {
        return Err(GAP.into());
    }
    Ok(links)
}

fn observe<const TINY: bool>(metric: &Metric, seed: u64, control: bool) -> Result<Json, Error> {
    if control || metric.name != SUCCESS {
        return Err(GAP.into());
    }
    homes::run(
        homes::fixture(TINY)?,
        Arm::named(metric.arm)?,
        &links(metric)?,
        seed,
    )
}

fn pair(n: u64, d: u64) -> Json {
    Json::Array(vec![Json::uint(n), Json::uint(d)])
}

struct Run {
    hash: String,
    trace: String,
    verified: u64,
    times: Vec<u64>,
    proven_absent: u64,
    requests: u64,
    file_wire: u64,
    remote_useful: u64,
    on_time: bool,
    scores: fairness::Scores,
}

#[derive(Default)]
pub(super) struct Runs(BTreeMap<String, Run>);

impl Runs {
    pub fn project(
        &mut self,
        plan: &Plan,
        build: &Build,
        metric: &Metric,
        seed: u64,
        input: impl FnOnce() -> Result<Json, Error>,
    ) -> Result<(Json, Json), Error> {
        let arm = Arm::named(metric.arm)?;
        let fixture = homes::fixture(plan.suite == Suite::PrSmoke)?;
        let join = object([
            ("revision", Json::string(&build.revision)),
            ("workload_sha256", Json::string(&plan.workload_sha256)),
            ("profile", Json::string(metric.source.labels().1)),
            ("profile_sha256", Json::string(&metric.profile_sha256)),
            ("seed", Json::uint(seed)),
            ("arm", Json::string(arm.name)),
            (
                "blog_placement_policy",
                Json::string(if arm.disks == N {
                    "copies_2"
                } else {
                    "copies_2_same_home"
                }),
            ),
            ("window_ns", pair(0, CUT)),
        ]);
        let key = digest(&join)?;
        let mut detail = BTreeMap::new();
        if metric.name == SUCCESS {
            let raw = input()?;
            let (run, diagnostics) =
                audit::check(fixture, arm, &links(metric)?, seed, &raw, &join)?;
            if self.0.insert(key.clone(), run).is_some() {
                return Err("duplicate household draw".into());
            }
            detail.insert("join".into(), join);
            detail.insert("schedule".into(), fixture.description.clone());
            detail.insert("run".into(), raw);
            detail.insert("diagnostics".into(), diagnostics);
        }
        let run = self.0.get(&key).ok_or(GAP)?;
        detail.insert("run_sha256".into(), Json::string(&run.hash));
        let files = fixture.file_attempts();
        let completed = run.verified;
        let (raw, checked, eligible, completed) = match metric.name {
            SUCCESS => (pair(completed, files), files, files, completed),
            REQUESTS => {
                let all = fixture.attempts() as u64;
                (
                    Json::uint(run.requests),
                    all,
                    all,
                    completed + run.proven_absent,
                )
            }
            AMPLIFICATION => (
                pair(run.file_wire, run.remote_useful),
                files,
                files,
                completed,
            ),
            RECOVERY => {
                let met = u64::from(run.on_time);
                (pair(met, 1), 1, 1, met)
            }
            _ if metric.dimension == "fairness" => {
                let value = run.scores.read(metric)?;
                detail.insert(
                    "unavailable_reason".into(),
                    value.reason.map_or(Json::Null, Json::string),
                );
                (value.raw, value.checked, value.eligible, value.eligible)
            }
            _ => {
                let p = metric.percentile.ok_or(GAP)?;
                let ns = nearest_rank_u64(&run.times, p)
                    .filter(|_| !is_percentile_censored(completed, files, p));
                (Json::opt_uint(ns), files, files, completed)
            }
        };
        let sample = object([
            ("raw", raw),
            ("checked", Json::uint(checked)),
            ("eligible", Json::uint(eligible)),
            ("completed", Json::uint(completed)),
            ("trace_fingerprint", Json::string(&run.trace)),
            (
                "safety",
                object([
                    ("corrupt_accepted_count", Json::uint(0)),
                    ("storage_budget_violations", Json::uint(0)),
                    ("pinned_eviction_count", Json::uint(0)),
                    ("rule_violations", Json::uint(0)),
                ]),
            ),
        ]);
        Ok((sample, Json::Object(detail)))
    }
}
