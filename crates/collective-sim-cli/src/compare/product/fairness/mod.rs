//! Advisory Dimension 5. One sender bill owns the observations for a
//! profile and seed. All ranks, including those for individual cohorts,
//! are projections of that bill, never separate runs or extra samples.

mod audit;
mod fixture;
mod rolling;
mod score;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use super::plan::{Metric, Plan, Schedule, Source, Suite};
use super::{Error, Json, digest, object, profile, sha256_hex};
use crate::compare::{MetricDirection, MetricUnit};
use crate::scorecard::{NANOS_PER_SEC, SIMULATOR_VERSION};

pub(super) const ID: &str = "fairness-v1";
const BITS_NS_PER_BYTE: u128 = 8 * NANOS_PER_SEC as u128;

fn gcd(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Measure {
    Bill,
    Share,
    Sustained,
    Minute,
    Serve,
    Storage,
}

const MEASURES: &[(&str, Measure, Option<u8>)] = &[
    ("honest_egress_bytes", Measure::Bill, None),
    ("capacity_share_p10", Measure::Share, Some(10)),
    ("capacity_share_p50", Measure::Share, Some(50)),
    ("capacity_share_p90", Measure::Share, Some(90)),
    ("busiest_capacity_adjusted_share", Measure::Share, None),
    ("busiest_uplink_utilization", Measure::Sustained, None),
    ("peak_window_uplink_utilization", Measure::Minute, None),
    ("busiest_storage_utilization", Measure::Storage, None),
    ("serve_consume_p10", Measure::Serve, Some(10)),
    ("serve_consume_p90", Measure::Serve, Some(90)),
    ("storage_utilization_p10", Measure::Storage, Some(10)),
    ("storage_utilization_p90", Measure::Storage, Some(90)),
];

impl Measure {
    fn named(name: &str) -> Result<Self, Error> {
        MEASURES
            .iter()
            .find(|m| m.0 == name)
            .map(|m| m.1)
            .ok_or_else(|| "unregistered fairness measure".into())
    }

    fn definition(
        self,
    ) -> (
        &'static str,
        &'static str,
        &'static str,
        Option<&'static str>,
    ) {
        match self {
            Self::Bill => (
                "fairness.bill.v1",
                "All transmitted wire bytes, counted once at sender",
                "all honest hosts",
                None,
            ),
            Self::Share => (
                "fairness.share.v1",
                "Fraction of contributor egress divided by fraction of online upload capacity; community denominators",
                "honest inbound contributors including idle hosts",
                Some("nonparticipants, zero budget, unreachable, offline or no finite uplink"),
            ),
            Self::Sustained => (
                "fairness.sustained.v1",
                "Maximum transmitted bytes / online upload capacity",
                "all honest hosts including readers",
                Some("offline or no finite uplink"),
            ),
            Self::Minute => (
                "fairness.minute.v1",
                "Maximum transmitted bytes / online upload capacity in any rolling minute",
                "all honest hosts including readers",
                Some("no finite uplink or under 30 s online in the minute"),
            ),
            Self::Serve => (
                "fairness.serve.v1",
                "Transmitted / received bytes within one access class (diagnostic)",
                "honest hosts in the class",
                Some("no received bytes"),
            ),
            Self::Storage => (
                "fairness.storage.v1",
                "Peak durable bytes / storage budget",
                "all honest disks",
                Some("zero budget"),
            ),
        }
    }
}

pub(super) fn is_utilization(metric: &Metric) -> bool {
    metric.dimension == "fairness"
        && matches!(
            Measure::named(metric.name),
            Ok(Measure::Sustained | Measure::Minute | Measure::Storage)
        )
}

pub(super) fn plan(suite: Suite) -> Result<Plan, Error> {
    let inputs = suite.inputs();
    let arm = match suite {
        Suite::PrSmoke => fixture::SMALL,
        Suite::Nightly => fixture::MIXED,
    };
    let (manifest, hash) = fixture::manifest(arm)?;
    let mut metrics = Vec::new();
    for &link in inputs.required_profiles() {
        let profile_sha256 = sha256_hex(profile(link)?.as_bytes());
        for cohort in std::iter::once(None).chain(fixture::COHORTS.map(Some)) {
            let checks = manifest
                .hosts
                .honest_hosts
                .iter()
                .filter(|h| cohort.is_none() || cohort == h.cohort.as_deref())
                .count() as u64;
            for &(name, measure, percentile) in MEASURES {
                let scheduled = match measure {
                    Measure::Bill => cohort.is_none(),
                    Measure::Serve => cohort.is_some(),
                    Measure::Storage if percentile.is_some() => cohort.is_some(),
                    _ => true,
                };
                if !scheduled {
                    continue;
                }
                let (definition_id, definition, population, exclusions) = measure.definition();
                metrics.push(Metric {
                    dimension: "fairness",
                    name,
                    source: Source::Simulated(link),
                    cohort,
                    arm: Some(arm),
                    definition_id,
                    definition,
                    population,
                    window: if measure == Measure::Minute {
                        "all 60 s windows within 20..140 s; >=30 s online"
                    } else {
                        "20..140 s after startup"
                    },
                    exclusions,
                    unit: match measure {
                        Measure::Bill => MetricUnit::Bytes,
                        Measure::Share | Measure::Serve => MetricUnit::Ratio,
                        _ => MetricUnit::Rate,
                    },
                    direction: if measure == Measure::Share && percentile == Some(10) {
                        MetricDirection::HigherIsBetter
                    } else {
                        MetricDirection::LowerIsBetter
                    },
                    percentile,
                    min_abs: None,
                    min_rel: None,
                    schedule: Schedule::Due { checks },
                    trial_ids: &[],
                    profile_sha256: profile_sha256.clone(),
                    rebaseline_id: ID,
                    amendment: Some("adr-0034"),
                    baseline_ref: None,
                    limits: None,
                });
            }
        }
    }
    Ok(Plan {
        id: ID,
        family: "fairness",
        owner: "simulation",
        task: "capacity-adjusted-serving-v1",
        suite,
        seed_set: inputs.default_seed_set_id(),
        seeds: inputs.default_seeds(),
        simulator: SIMULATOR_VERSION,
        workload_sha256: hash.clone(),
        inputs: [
            ("manifest_and_schedule", hash),
            ("cohort_mapping", sha256_hex(include_bytes!("fixture.rs"))),
            (
                "dag_generator",
                sha256_hex(include_bytes!("../../../dag_workload.rs")),
            ),
        ]
        .into(),
        metrics,
        observe: audit::observe,
    })
}

#[derive(Default)]
pub(super) struct Runs(BTreeMap<(Source, u64), audit::Run>);

impl Runs {
    pub fn project(
        &mut self,
        metric: &Metric,
        seed: u64,
        input: impl FnOnce() -> Result<Json, Error>,
    ) -> Result<(Json, Json), Error> {
        let key = (metric.source, seed);
        let bill = if Measure::named(metric.name)? == Measure::Bill {
            let (run, evidence) = audit::Run::check(metric, seed, input()?)?;
            if self.0.insert(key, run).is_some() {
                return Err("duplicate sender bill".into());
            }
            Some(evidence)
        } else {
            None
        };
        let run = self.0.get(&key).ok_or("missing sender bill")?;
        let reading = run.scores.read(metric)?;
        let evidence = bill.unwrap_or_else(|| {
            object([
                ("run_sha256", Json::string(&run.hash)),
                (
                    "unavailable_reason",
                    reading.reason.map_or(Json::Null, Json::string),
                ),
            ])
        });
        let sample = object([
            ("raw", reading.raw),
            ("checked", Json::uint(reading.checked)),
            ("eligible", Json::uint(reading.eligible)),
            ("completed", Json::uint(reading.eligible)),
            ("trace_fingerprint", Json::string(&run.trace)),
            ("safety", run.safety.clone()),
        ]);
        Ok((sample, evidence))
    }
}
