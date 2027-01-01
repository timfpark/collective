//! D7 companion. Freeze one observer on a separate public seed block per
//! profile. All five rows project the same checked observations; neither
//! the calibration block nor the replay is part of the evaluation sample.

use std::collections::BTreeSet;

use super::plan::{Metric, Plan, Schedule, Source, Suite};
use super::report::raw;
use super::{Error, Json, digest, object, profile, sha256_hex};
use crate::compare::exact::build_exact_paired_deltas;
use crate::compare::json_helpers::{
    require_array, require_field, require_object, require_sha256_hex, require_u64,
};
use crate::compare::stats::compute_paired_delta_from_exact;
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, MetricDirection, MetricUnit,
};
use crate::config::LinkProfileConfig;
use crate::reconnect::passive::{
    self, Counts, GAP, OBSERVED_PER_PEER, OFFLINE, PEERS, REMOTE_PER_PEER, SAMPLED, VISITORS,
};
use crate::scorecard::{RatioPair, SIMULATOR_VERSION, nearest_rank_u64};
use crate::suite::{FULL_ADR_RESERVED_SEED_RANGE, PR_SMOKE_RESERVED_SEED_RANGE};

pub(super) const ID: &str = "reader-privacy-v1";
pub(super) const LIMITATIONS: &str = "Synthetic visitor links at one listener only: stable direct labels, simulated Tor windows and ten-second page repeats. No live traffic, anonymity claim or substitute for exhaustive audits and independent human review. Live calibration requires separate authorization.";
const MODEL: &str = "adr-0012-2b/visitor-singleton-v1";
const REMOTE: &str = "remote_read_traceability_rate";
const ALL: &str = "all_read_traceability_rate";
const PRECISION: &str = "observer_precision";
const MEDIAN: &str = "median_anonymity_set";
const LOCAL: &str = "offline_only";
const REQUESTS: u64 = (PEERS * REMOTE_PER_PEER) as u64;
const CHECKS: u64 = OFFLINE as u64 + REQUESTS;
const OBSERVED: u64 = (SAMPLED * OBSERVED_PER_PEER) as u64;

fn calibration_seeds(evaluation: &[u64]) -> Result<Vec<u64>, Error> {
    let calibration: Vec<_> = (10_100..).take(evaluation.len()).collect();
    let mut seen = BTreeSet::new();
    for &seed in evaluation.iter().chain(&calibration) {
        if !seen.insert(seed)
            || !(PR_SMOKE_RESERVED_SEED_RANGE.contains(&seed)
                || FULL_ADR_RESERVED_SEED_RANGE.contains(&seed))
        {
            return Err("overlapping or non-public reader privacy inputs".into());
        }
    }
    Ok(calibration)
}

pub(super) fn plan(suite: Suite) -> Result<Plan, Error> {
    let inputs = suite.inputs();
    let seeds = inputs.default_seeds();
    let calibration = calibration_seeds(seeds)?;
    let mut metrics = Vec::new();
    for &name in inputs.required_profiles() {
        let remote = Metric {
            dimension: "privacy",
            name: REMOTE,
            source: Source::Simulated(name),
            cohort: None,
            arm: None,
            definition_id: "reader.remote.v1",
            definition: "Correct links to earlier visitors / honest reads issuing a request",
            population: "All honest remote attempts, including failures, unseen reads and abstentions",
            window: "After four reference visits per destination, through the last deadline",
            exclusions: Some("retained reads without a request"),
            unit: MetricUnit::Rate,
            direction: MetricDirection::LowerIsBetter,
            percentile: None,
            min_abs: None,
            min_rel: None,
            schedule: Schedule::Due { checks: CHECKS },
            trial_ids: &[],
            profile_sha256: sha256_hex(profile(name)?.as_bytes()),
            rebaseline_id: ID,
            amendment: Some("adr-0034"),
            baseline_ref: None,
            limits: None,
        };
        metrics.extend([
            remote.clone(),
            Metric {
                name: ALL,
                definition_id: "reader.all.v1",
                definition: "Correct remote links / all honest read attempts",
                population: "Retained and remote reads including failures",
                window: "Offline control plus remote measurement window",
                exclusions: None,
                ..remote.clone()
            },
            Metric {
                name: PRECISION,
                definition_id: "reader.precision.v1",
                definition: "Correct visitor predictions / all predictions",
                population: "All emitted predictions",
                exclusions: Some("unseen reads and abstentions"),
                direction: MetricDirection::HigherIsBetter,
                ..remote.clone()
            },
            Metric {
                name: MEDIAN,
                definition_id: "reader.anonymity.v1",
                definition: "Nearest-rank median candidate visitors per observed remote read",
                population: "All sampled arrivals including abstentions",
                exclusions: Some("unobserved reads"),
                unit: MetricUnit::Count,
                percentile: Some(50),
                direction: MetricDirection::HigherIsBetter,
                ..remote.clone()
            },
            Metric {
                arm: Some(LOCAL),
                population: "Remote opportunities during retained reads only",
                window: "Offline control before any contact",
                schedule: Schedule::Due {
                    checks: OFFLINE as u64,
                },
                ..remote
            },
        ]);
    }
    let schedule = |ids: &[u64]| {
        sha256_hex(
            ids.iter()
                .map(|&id| passive::input_digest(id))
                .collect::<String>()
                .as_bytes(),
        )
    };
    let hashes = [
        ("calibration", schedule(&calibration)),
        ("evaluation", schedule(seeds)),
        (
            "schedule",
            sha256_hex(include_bytes!("../../reconnect/passive/mod.rs")),
        ),
        (
            "fixture",
            sha256_hex(include_bytes!("../../reconnect/passive/fixture.rs")),
        ),
        (
            "observer",
            sha256_hex(include_bytes!("../../reconnect/passive/observer.rs")),
        ),
        ("analysis", sha256_hex(include_bytes!("reader.rs"))),
    ];
    Ok(Plan {
        id: ID,
        family: "reader-privacy",
        owner: "simulation",
        task: MODEL,
        suite,
        seed_set: inputs.default_seed_set_id(),
        seeds,
        simulator: SIMULATOR_VERSION,
        workload_sha256: digest(&object(hashes.clone().map(|(k, v)| (k, Json::string(v)))))?,
        inputs: hashes.into(),
        metrics,
        observe,
    })
}

pub(super) fn primary(metric: &Metric) -> bool {
    metric.name == REMOTE && metric.arm.is_none()
}

fn observe(metric: &Metric, seed: u64, control: bool) -> Result<Json, Error> {
    let Source::Simulated(name) = metric.source else {
        return Err("reader privacy requires simulation".into());
    };
    if control || !primary(metric) {
        return Err("reader privacy requires the registered primary observation".into());
    }
    let config = LinkProfileConfig::parse_str(profile(name)?)?;
    let (counts, trace) = passive::measure(&config, seed)?;
    observation(name, seed, &counts, &trace)
}

fn ratio(num: u64, den: u64) -> Json {
    Json::Array(vec![Json::uint(num), Json::uint(den)])
}

/// The fixed workload admits one failed lookup and one pre-delivery
/// deadline per destination. Reconcile the observed controls separately
/// from probabilistic links, including on read-back.
fn observation(name: &str, seed: u64, c: &Counts, trace: &str) -> Result<Json, Error> {
    let direct = match name {
        "direct" => SAMPLED,
        "tor" => 0,
        "dual" => SAMPLED / 2,
        _ => return Err(GAP.into()),
    };
    let tor = SAMPLED - direct;
    let linked = (direct * VISITORS) as u64;
    let predictions = c.anonymity[0];
    let exact = (direct * OBSERVED_PER_PEER + tor * VISITORS) as u64;
    if c.offline != OFFLINE as u64
        || c.offline_requests != 0
        || c.remote != REQUESTS
        || c.unavailable != PEERS as u64
        || c.censored != PEERS as u64
        || c.circuits != (3 * tor * PEERS / SAMPLED * VISITORS) as u64
        || c.reused != (SAMPLED * VISITORS) as u64
        || c.linked_after_reset != linked
        || c.linked_after_switch != linked
        || c.anonymity.iter().any(|&n| n > OBSERVED)
        || c.anonymity.iter().sum::<u64>() != OBSERVED
        || predictions < exact
        || c.incorrect > predictions - exact
        || c.anonymity[VISITORS - 1] < (tor * (VISITORS + 1)) as u64
    {
        return Err(GAP.into());
    }
    Ok(object([
        ("seed", Json::uint(seed)),
        (
            "logical_input_sha256",
            Json::string(passive::input_digest(seed)),
        ),
        ("trace_fingerprint", Json::string(trace)),
        ("participating_peers", Json::uint(PEERS as u64)),
        ("sampled_peers", Json::uint(SAMPLED as u64)),
        ("reference_requests", Json::uint((PEERS * VISITORS) as u64)),
        ("honest_reads", Json::uint(c.remote + c.offline)),
        (
            "offline_only",
            object([
                ("verified", Json::uint(c.offline)),
                ("requests", Json::uint(c.offline_requests)),
            ]),
        ),
        (
            "remote_requests",
            object([
                ("attempts", Json::uint(c.remote)),
                (
                    "verified",
                    Json::uint(c.remote - c.unavailable - c.censored),
                ),
                ("unavailable", Json::uint(c.unavailable)),
                ("timed_out_censored", Json::uint(c.censored)),
                ("observed", Json::uint(OBSERVED)),
                ("unseen", Json::uint(c.remote - OBSERVED)),
                ("coverage", ratio(OBSERVED, c.remote)),
            ]),
        ),
        (
            "session_separation",
            object([
                (
                    "checks_per_transition",
                    Json::uint((SAMPLED * VISITORS) as u64),
                ),
                ("same_window_matches", Json::uint(c.reused)),
                (
                    "handle_matches_after_reset",
                    Json::uint(c.linked_after_reset),
                ),
                (
                    "handle_matches_after_switch",
                    Json::uint(c.linked_after_switch),
                ),
                ("tor_circuits_opened", Json::uint(c.circuits)),
            ]),
        ),
        (
            "anonymity_set_counts",
            Json::Array(c.anonymity.map(Json::uint).into()),
        ),
        ("predictions", Json::uint(predictions)),
        ("false_attributions", Json::uint(c.incorrect)),
        ("correct", Json::uint(predictions - c.incorrect)),
        ("observed_abstentions", Json::uint(OBSERVED - predictions)),
        ("remote_abstentions", Json::uint(c.remote - predictions)),
    ]))
}

fn recount(metric: &Metric, seed: u64, record: &Json) -> Result<(Counts, String), Error> {
    let data = require_object(record, ID)?;
    let group = |key| require_object(require_field(data, key, ID)?, ID);
    let remote = group("remote_requests")?;
    let sessions = group("session_separation")?;
    let bins = require_array(require_field(data, "anonymity_set_counts", ID)?, ID)?;
    if bins.len() != VISITORS {
        return Err(GAP.into());
    }
    let mut anonymity = [0; VISITORS];
    for (count, bin) in anonymity.iter_mut().zip(bins) {
        *count = bin.as_u64().ok_or(GAP)?;
    }
    let c = Counts {
        offline: require_u64(group("offline_only")?, "verified", ID)?,
        offline_requests: require_u64(group("offline_only")?, "requests", ID)?,
        remote: require_u64(remote, "attempts", ID)?,
        unavailable: require_u64(remote, "unavailable", ID)?,
        censored: require_u64(remote, "timed_out_censored", ID)?,
        circuits: require_u64(sessions, "tor_circuits_opened", ID)?,
        reused: require_u64(sessions, "same_window_matches", ID)?,
        linked_after_reset: require_u64(sessions, "handle_matches_after_reset", ID)?,
        linked_after_switch: require_u64(sessions, "handle_matches_after_switch", ID)?,
        anonymity,
        incorrect: require_u64(data, "false_attributions", ID)?,
    };
    let trace = require_sha256_hex(data, "trace_fingerprint", ID)?;
    if observation(metric.source.labels().1, seed, &c, &trace)? != *record {
        return Err("inconsistent or out-of-scope reader observation".into());
    }
    Ok((c, trace))
}

#[derive(Default)]
pub(super) struct Calibration {
    seeds: u64,
    pub predicted: u64,
    pub wrong: u64,
}

impl Calibration {
    fn add(&mut self, metric: &Metric, seed: u64, record: &Json) -> Result<(), Error> {
        let (c, _) = recount(metric, seed, record)?;
        self.predicted += c.anonymity[0];
        self.wrong += c.incorrect;
        self.seeds += 1;
        Ok(())
    }

    fn check(&self) -> Result<(), Error> {
        if self.predicted == 0 || self.wrong * 20 > self.predicted {
            return Err(
                "reader calibration needs predictions and at most 5% false attributions".into(),
            );
        }
        Ok(())
    }

    pub(super) fn json(&self) -> Json {
        object([
            ("estimator", Json::string(MODEL)),
            ("seed_count", Json::uint(self.seeds)),
            ("false_attribution_rate", ratio(self.wrong, self.predicted)),
            ("cap", ratio(1, 20)),
            ("limitations", Json::string(LIMITATIONS)),
        ])
    }
}

pub(super) fn collect(plan: &Plan, metric: &Metric, control: bool) -> Result<Vec<Json>, Error> {
    let seeds = calibration_seeds(plan.seeds)?;
    let mut records = Vec::new();
    let mut calibration = Calibration::default();
    for seed in seeds {
        let record = (plan.observe)(metric, seed, control)?;
        calibration.add(metric, seed, &record)?;
        records.push(record);
    }
    calibration.check()?;
    plan.seeds
        .iter()
        .zip(records)
        .map(|(&seed, record)| {
            Ok(object([
                ("calibration", record),
                ("evaluation", (plan.observe)(metric, seed, control)?),
            ]))
        })
        .collect()
}

pub(super) fn validate(
    plan: &Plan,
    metric: &Metric,
    samples: &[Json],
) -> Result<Calibration, Error> {
    let seeds = calibration_seeds(plan.seeds)?;
    let mut calibration = Calibration::default();
    if samples.len() != seeds.len() {
        return Err(GAP.into());
    }
    for (seed, sample) in seeds.into_iter().zip(samples) {
        let data = require_object(sample, ID)?;
        if data.len() != 2 || !data.contains_key("evaluation") {
            return Err(GAP.into());
        }
        calibration.add(metric, seed, require_field(data, "calibration", ID)?)?;
    }
    calibration.check()?;
    Ok(calibration)
}

pub(super) fn measure(metric: &Metric, seed: u64, input: &Json) -> Result<Json, Error> {
    let record = require_field(require_object(input, ID)?, "evaluation", ID)?;
    let (c, trace) = recount(metric, seed, record)?;
    let predictions = c.anonymity[0];
    let correct = predictions - c.incorrect;
    let (eligible, completed, raw) = match (metric.name, metric.arm) {
        (REMOTE, Some(LOCAL)) => (c.offline_requests, 0, ratio(0, c.offline_requests)),
        (REMOTE, None) => (c.remote, correct, ratio(correct, c.remote)),
        (ALL, None) => (CHECKS, correct, ratio(correct, CHECKS)),
        (PRECISION, None) => (predictions, correct, ratio(correct, predictions)),
        (MEDIAN, None) => {
            let sizes: Vec<_> = c
                .anonymity
                .iter()
                .enumerate()
                .flat_map(|(i, &n)| std::iter::repeat_n(i as u64 + 1, n as usize))
                .collect();
            (
                OBSERVED,
                OBSERVED,
                Json::opt_uint(nearest_rank_u64(&sizes, 50)),
            )
        }
        _ => return Err("unregistered reader metric".into()),
    };
    Ok(object([
        ("raw", raw),
        (
            "checked",
            Json::uint(if metric.arm == Some(LOCAL) {
                c.offline
            } else {
                CHECKS
            }),
        ),
        ("eligible", Json::uint(eligible)),
        ("completed", Json::uint(completed)),
        ("trace_fingerprint", Json::string(trace)),
        (
            "safety",
            object([
                ("corrupt_accepted_count", Json::uint(0)),
                ("storage_budget_violations", Json::uint(0)),
                ("pinned_eviction_count", Json::uint(0)),
                ("rule_violations", Json::uint(0)),
            ]),
        ),
    ]))
}

/// Subtracting exact zero lets the existing bootstrap resample the levels
/// themselves. Use raw fractions, not the percentage points of a change.
pub(super) fn median_interval(metric: &Metric, values: &[RatioPair]) -> Result<[f64; 2], Error> {
    let zeros = vec![RatioPair::new(0, 1); values.len()];
    let levels = build_exact_paired_deltas(&raw(metric.unit, &zeros), &raw(metric.unit, values))
        .ok_or("missing reader samples")?;
    let kind = metric.raw_kind()?;
    let (_, _, low, high) = compute_paired_delta_from_exact(
        &levels,
        kind,
        metric.unit,
        DEFAULT_BOOTSTRAP_RESAMPLES,
        DEFAULT_BOOTSTRAP_SEED,
        MODEL,
        metric.source.labels().1,
        metric.dimension,
        metric.name,
    )
    .ok_or("cannot estimate reader uncertainty")?;
    Ok([low.to_f64_raw(kind), high.to_f64_raw(kind)])
}

#[test]
fn reader_privacy_calibrates_against_predictions_on_disjoint_public_inputs() {
    for seeds in [&[1000, 10_100], &[1000, 1000], &[1000, 90_000]] {
        assert!(calibration_seeds(seeds).is_err());
    }
    let mut calibration = Calibration::default();
    assert!(calibration.check().is_err());
    calibration.wrong = 1;
    calibration.predicted = 20;
    calibration.check().unwrap();
    calibration.predicted = 19;
    assert!(calibration.check().is_err());
}
