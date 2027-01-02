//! SCX R2. One R1 draw owns the clean arm, the negative control and every
//! interruption. Only the clean read row runs the fixture. All other rows
//! project the same checked draw, including on read-back across revisions.

mod audit;
mod score;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use super::fairness::{self, COHORTS};
use super::plan::{Metric, Plan, Schedule, Source, Suite};
use super::{Error, Json, digest, fraction, object, sha256_hex};
use crate::compare::MetricDirection::{HigherIsBetter, LowerIsBetter};
use crate::compare::MetricUnit;
use crate::scorecard::{RatioPair, SIMULATOR_VERSION};
use crate::traffic::resilience::{self as fixture, Condition, Draw};
use score::{Arm, VECTOR};

pub(super) use score::{points, shift};

pub(super) const ID: &str = "resilience-v1";
pub(super) const LIMITATIONS: &str = "Generated public reads and outbound request slots only. An interrupted read or missed recovery is not a saving. No standard 20% mix, stream, ban or live-network coverage; no resilience verdict.";
const CLEAN: &str = "clean";
const SUCCESS: &str = "read_success_rate";
const WORST: &str = "worst_cohort_read_success_delta";
pub(super) const ISOLATION: &str = "honest_peer_isolation_rate";
const LONGEST: &str = "longest_slot_occupation_ms";
const PEAK: &str = "peak_slot_use";
const RECOVERY: &str = "recovery_completed";
const GAP: &str = "[INVARIANT_FAIL] incomplete or inconsistent paired service evidence";

pub(super) fn is_shift(m: &Metric) -> bool {
    matches!(
        m.definition_id,
        "resilience.worst.v1" | "resilience.shift.v1"
    )
}

fn draw(profile: &str, seed: u64) -> Result<(Draw, Json), Error> {
    let workload = fixture::workload(seed);
    let draw = Draw::freeze(seed, &workload, &fairness::cohort_links(profile)?)?;
    Ok((draw, workload))
}

pub(super) fn plan(suite: Suite) -> Result<Plan, Error> {
    let inputs = suite.inputs();
    let seeds = inputs.default_seeds();
    let workloads = Json::Array(seeds.iter().copied().map(fixture::workload).collect());
    let (reference, _) = draw("direct", seeds[0])?;
    let manifest = reference.manifest;
    let hosts = manifest.hosts.honest_hosts.len() as u64;
    let reads = manifest.workload.as_ref().ok_or(GAP)?.requests.len() as u64;
    let mut metrics = Vec::new();
    for &profile in inputs.required_profiles() {
        let base = Metric {
            dimension: "attack_survival",
            name: SUCCESS,
            source: Source::Simulated(profile),
            cohort: None,
            arm: Some(CLEAN),
            definition_id: "resilience.reads.v1",
            definition: "Verified pages / scheduled honest cold reads, including all failures",
            population: "honest reader attempts",
            window: "15..160 s; 2 s service target, 9 s read deadline",
            exclusions: None,
            unit: MetricUnit::Rate,
            direction: HigherIsBetter,
            percentile: None,
            min_abs: None,
            min_rel: None,
            schedule: Schedule::Due { checks: reads },
            trial_ids: &[],
            profile_sha256: fairness::cohort_links(profile)?.sha256,
            rebaseline_id: ID,
            amendment: Some("adr-0034"),
            baseline_ref: None,
            limits: None,
        };
        for arm in std::iter::once(CLEAN).chain(Condition::PAIRED.map(|(name, _)| name)) {
            let read = Metric {
                arm: Some(arm),
                ..base.clone()
            };
            let online = Metric {
                name: ISOLATION,
                definition_id: "resilience.isolation.v1",
                definition: "Hosts continuously without an honest route for >5 s / online hosts",
                population: "honest hosts online for any part of the window",
                window: "15..160 s; contiguous online intervals only",
                exclusions: Some("never online; non-honest actors"),
                direction: LowerIsBetter,
                schedule: Schedule::Due { checks: hosts },
                ..read.clone()
            };
            let pair = Metric {
                name: RECOVERY,
                definition_id: "resilience.recovery.v1",
                definition: "Required verified copies restored by the repair deadline",
                population: "one scheduled departure",
                window: "115..130 s; later repairs do not count",
                schedule: Schedule::Due { checks: 1 },
                ..read.clone()
            };
            metrics.extend([
                read.clone(),
                online.clone(),
                Metric {
                    name: LONGEST,
                    definition_id: "resilience.hold.v1",
                    definition: "Longest observed individual outbound permit hold, including unfinished work",
                    unit: MetricUnit::Milliseconds,
                    exclusions: Some("no observed hold; non-honest actors"),
                    ..online.clone()
                },
                Metric {
                    name: PEAK,
                    definition_id: "resilience.peak.v1",
                    definition: "Most simultaneously occupied outbound slots at any one honest host",
                    unit: MetricUnit::Count,
                    ..online
                },
                pair.clone(),
            ]);
            if arm == CLEAN {
                continue;
            }
            metrics.push(Metric {
                name: WORST,
                definition_id: "resilience.worst.v1",
                definition: "Minimum degraded minus clean verified read rate across matched cohorts",
                population: "honest reader cohorts",
                exclusions: Some("empty attempt denominator in either arm"),
                schedule: Schedule::Due { checks: COHORTS.len() as u64 },
                ..read
            });
            for &(_, name, unit) in VECTOR {
                let rate = unit == "rate";
                metrics.push(Metric {
                    name,
                    definition_id: if rate { "resilience.shift.v1" } else { "resilience.multiplier.v1" },
                    definition: if rate {
                        "Degraded minus clean, percentage points"
                    } else {
                        "Degraded / clean; report the original-unit difference separately for a zero control"
                    },
                    population: "one matched honest workload, including failed reads and repairs",
                    window: "15..160 s; edit due at 90 s, repair due at 130 s",
                    exclusions: Some("no comparable control or unavailable observation"),
                    unit: if rate { MetricUnit::Rate } else { MetricUnit::Ratio },
                    direction: if matches!(name, "read_success_delta" | "capacity_share_p10") {
                        HigherIsBetter
                    } else {
                        LowerIsBetter
                    },
                    ..pair.clone()
                });
            }
        }
        metrics.push(Metric {
            name: "standard_adr_0012_mix",
            arm: None,
            definition_id: "resilience.coverage.v1",
            definition: "Verified reads under the complete ADR 0012 Full mix",
            schedule: Schedule::Unsupported("partial_public_request_model_only"),
            ..base
        });
    }
    Ok(Plan {
        id: ID,
        family: "resilience",
        owner: "simulation",
        task: "paired-service-v1",
        suite,
        seed_set: inputs.default_seed_set_id(),
        seeds,
        simulator: SIMULATOR_VERSION,
        workload_sha256: digest(&workloads)?,
        inputs: [
            (
                "fixture",
                sha256_hex(include_bytes!("../../../traffic/resilience/fixture.rs")),
            ),
            (
                "conditions",
                sha256_hex(include_bytes!("../../../traffic/resilience/service.rs")),
            ),
            (
                "observations",
                sha256_hex(include_bytes!("../../../traffic/resilience/measure.rs")),
            ),
            (
                "cohort_mapping",
                sha256_hex(include_bytes!("../fairness/fixture.rs")),
            ),
            (
                "dag_generator",
                sha256_hex(include_bytes!("../../../dag_workload.rs")),
            ),
            ("scoring", sha256_hex(include_bytes!("score.rs"))),
        ]
        .into(),
        metrics,
        observe,
    })
}

fn primary(metric: &Metric) -> bool {
    metric.name == SUCCESS && metric.arm == Some(CLEAN)
}

fn observe(metric: &Metric, seed: u64, control: bool) -> Result<Json, Error> {
    let Source::Simulated(profile) = metric.source else {
        return Err(GAP.into());
    };
    if control || !primary(metric) {
        return Err("resilience requires its registered clean and degraded arms".into());
    }
    let (draw, _) = draw(profile, seed)?;
    fixture::paired(&draw, fixture::Replay::WholeDraw)
}

struct Run {
    hash: String,
    roots: Json,
    clean: Arm,
    paired: BTreeMap<&'static str, Arm>,
}

#[derive(Default)]
pub(super) struct Runs(BTreeMap<(Source, u64), Run>);

impl Runs {
    pub fn project(
        &mut self,
        metric: &Metric,
        seed: u64,
        input: impl FnOnce() -> Result<Json, Error>,
    ) -> Result<(Json, Json), Error> {
        let key = (metric.source, seed);
        let mut detail = BTreeMap::new();
        if primary(metric) {
            let raw = input()?;
            let (draw, workload) = draw(metric.source.labels().1, seed)?;
            let run = audit::check(&draw, &raw)
                .map_err(|err| format!("{}/{}: {err}", draw.links.name, seed))?;
            if self
                .0
                .iter()
                .any(|((_, id), other)| *id == seed && other.roots != run.roots)
            {
                return Err("[INVARIANT_FAIL] different editions across service profiles".into());
            }
            if self.0.insert(key, run).is_some() {
                return Err("duplicate paired service draw".into());
            }
            detail.insert("run".into(), raw);
            detail.insert("workload".into(), workload);
            detail.insert("unsupported_adr_0012".into(), fixture::unsupported());
        }
        let run = self.0.get(&key).ok_or(GAP)?;
        let arm = metric.arm.ok_or(GAP)?;
        let observed = if matches!(arm, CLEAN | "no_fault") {
            &run.clean
        } else {
            run.paired.get(arm).ok_or(GAP)?
        };
        if !primary(metric) {
            detail.insert("run_sha256".into(), Json::string(&run.hash));
        }
        let sample = observed.sample(&run.clean, metric, &mut detail)?;
        Ok((sample, Json::Object(detail)))
    }
}
