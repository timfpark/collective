//! ADR 0012 companion measures. Each plan owns its calibration and its
//! population. Derived rows never supply additional evidence or samples.

use std::collections::BTreeSet;

use super::plan::{Metric, Plan, Schedule, Source, Suite};
use super::report::Sampling;
use super::{Error, Json, digest, object, profile, sha256_hex};
use crate::compare::json_helpers::{
    require_field, require_object, require_sha256_hex, require_u64,
};
use crate::compare::{MetricDirection, MetricUnit};
use crate::config::LinkProfileConfig;
pub(super) use crate::reconnect::attribution::Study;
use crate::reconnect::attribution::{self, Counts, GAP, PEERS, SAMPLED, Traffic};
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::{FULL_ADR_RESERVED_SEED_RANGE, PR_SMOKE_RESERVED_SEED_RANGE};

pub(super) const HOLDER: &str = "holder-privacy-v1";
pub(super) const PUBLISHER: &str = "publisher-privacy-v1";
pub(super) const LIMITATIONS: &str = "Generated roles only, not people. No live traffic or stem relay. These estimates cannot establish anonymity. Qualification requires independent human review.";
const LINKS: &str = "cross_collection_holder_link_rate";
const LINK_PRECISION: &str = "holder_link_precision";
const ORIGINS: &str = "publisher_origin_traceability_rate";
const ORIGIN_PRECISION: &str = "publisher_attribution_precision";
const OBSERVED: &str = "observed_pub_attribution_rate";

fn calibration_seeds(evaluation: &[u64]) -> Result<Vec<u64>, Error> {
    let calibration: Vec<_> = (10_200..).take(evaluation.len()).collect();
    let mut unique = BTreeSet::new();
    for &seed in evaluation.iter().chain(&calibration) {
        if !unique.insert(seed)
            || !(PR_SMOKE_RESERVED_SEED_RANGE.contains(&seed)
                || FULL_ADR_RESERVED_SEED_RANGE.contains(&seed))
        {
            return Err("overlapping or non-public role privacy inputs".into());
        }
    }
    Ok(calibration)
}

pub(super) fn plan(suite: Suite, study: Study) -> Result<Plan, Error> {
    let inputs = suite.inputs();
    let seeds = inputs.default_seeds();
    let (id, family, task) = match study {
        Study::Holder => (
            HOLDER,
            "holder-privacy",
            "adr-0012-2b/unique-load-history-v1",
        ),
        Study::Publisher => (
            PUBLISHER,
            "publisher-privacy",
            "adr-0012-2b/first-arrival-v1",
        ),
    };
    let mut metrics = Vec::new();
    for &name in inputs.required_profiles() {
        let mut primary = Metric {
            dimension: "privacy",
            name: ORIGINS,
            source: Source::Simulated(name),
            cohort: None,
            arm: None,
            definition_id: "publisher.origin.v1",
            definition: "Correct serving identities / distinct honest publications emitting a hint",
            population: "Edition commits and standalone membership updates, including failed and unseen events",
            window: "First publication through last deadline",
            exclusions: Some("observer and hostile authors, retries and co-published objects"),
            unit: MetricUnit::Rate,
            direction: MetricDirection::LowerIsBetter,
            percentile: None,
            min_abs: None,
            min_rel: None,
            schedule: Schedule::Due {
                checks: study.checks(),
            },
            trial_ids: &[],
            profile_sha256: sha256_hex(profile(name)?.as_bytes()),
            rebaseline_id: id,
            amendment: Some("adr-0034"),
            baseline_ref: None,
            limits: None,
        };
        if study == Study::Holder {
            primary = Metric {
                name: LINKS,
                definition_id: "holder.links.v1",
                definition: "Correct unordered cross-scope links / active same-machine pairs",
                population: "Distinct honest serving identities active in both monitored scopes, including unseen pairs",
                window: "Five service rounds from 2 s through last deadline",
                exclusions: Some(
                    "observers, hostile hosts, inactive identities and same-scope pairs",
                ),
                ..primary
            };
            if name == "direct" {
                primary.schedule = Schedule::Unsupported("single_public_scope_no_cross_scope_pair");
            }
        }
        let (precision, definition_id) = match study {
            Study::Holder => (LINK_PRECISION, "holder.precision.v1"),
            Study::Publisher => (ORIGIN_PRECISION, "publisher.precision.v1"),
        };
        metrics.extend([
            primary.clone(),
            Metric {
                name: precision,
                definition_id,
                definition: "Correct predictions / all predictions including false positives",
                population: "All distinct predictions in this profile",
                exclusions: Some("unseen cases and abstentions"),
                direction: MetricDirection::HigherIsBetter,
                ..primary.clone()
            },
        ]);
        if study == Study::Publisher {
            metrics.push(Metric {
                name: OBSERVED,
                definition_id: "publisher.observed.v1",
                definition: "Correct attributions / distinct publications seen by at least one observer",
                population: "Observed eligible publications including abstentions",
                exclusions: Some("unobserved events"),
                ..primary
            });
        }
    }
    let schedule = |ids: &[u64]| {
        let hashes: String = ids
            .iter()
            .map(|&s| attribution::input_digest(study, s))
            .collect();
        sha256_hex(hashes.as_bytes())
    };
    let hashes = [
        ("calibration", schedule(&calibration_seeds(seeds)?)),
        ("evaluation", schedule(seeds)),
        (
            "driver",
            sha256_hex(include_bytes!("../../reconnect/attribution/mod.rs")),
        ),
        (
            "fixture",
            sha256_hex(include_bytes!("../../reconnect/attribution/fixture.rs")),
        ),
        (
            "transport",
            sha256_hex(include_bytes!("../../reconnect/attribution/transport.rs")),
        ),
        (
            "observer",
            sha256_hex(include_bytes!("../../reconnect/attribution/observer.rs")),
        ),
        (
            "contacts",
            sha256_hex(include_bytes!("../../reconnect/evidence.rs")),
        ),
        (
            "sessions",
            sha256_hex(include_bytes!("../../reconnect/network.rs")),
        ),
        ("analysis", sha256_hex(include_bytes!("roles.rs"))),
    ];
    Ok(Plan {
        id,
        family,
        owner: "simulation",
        task,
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
    matches!(metric.name, LINKS | ORIGINS)
}

fn study(metric: &Metric) -> Result<Study, Error> {
    match metric.name {
        LINKS | LINK_PRECISION => Ok(Study::Holder),
        ORIGINS | ORIGIN_PRECISION | OBSERVED => Ok(Study::Publisher),
        _ => Err("unregistered role privacy measure".into()),
    }
}

fn ratio(num: u64, den: u64) -> Json {
    Json::Array(vec![Json::uint(num), Json::uint(den)])
}

pub(super) struct Population {
    study: Study,
    pub counts: Counts,
}

impl Population {
    fn new(study: Study) -> Self {
        Self {
            study,
            counts: Counts::default(),
        }
    }

    fn add(&mut self, c: Counts) {
        self.counts.eligible += c.eligible;
        self.counts.observed += c.observed;
        self.counts.candidates += c.candidates;
        self.counts.predictions += c.predictions;
        self.counts.correct += c.correct;
    }

    pub fn abstentions(&self) -> u64 {
        self.counts.eligible
            - match self.study {
                Study::Holder => self.counts.correct,
                Study::Publisher => self.counts.predictions,
            }
    }

    pub fn json(&self) -> Json {
        let c = self.counts;
        let unseen = c.eligible - c.observed;
        object([
            ("eligible", Json::uint(c.eligible)),
            ("observed", Json::uint(c.observed)),
            ("unseen", Json::uint(unseen)),
            ("coverage", ratio(c.observed, c.eligible)),
            ("observed_candidates", Json::uint(c.candidates)),
            (
                "candidate_abstentions",
                Json::uint(c.candidates - c.predictions),
            ),
            ("abstentions", Json::uint(self.abstentions())),
            (
                "observed_abstentions",
                Json::uint(self.abstentions() - unseen),
            ),
            ("predictions", Json::uint(c.predictions)),
            ("false_attributions", Json::uint(c.predictions - c.correct)),
            ("correct", Json::uint(c.correct)),
        ])
    }

    fn controls(&self) -> Json {
        let [unrelated, muted] = self.study.expected_controls(self.counts);
        let result = |c: Counts| {
            let (rate, precision) = match self.study {
                Study::Holder => (LINKS, LINK_PRECISION),
                Study::Publisher => (ORIGINS, ORIGIN_PRECISION),
            };
            let fraction = |den| {
                if den == 0 {
                    Json::Null
                } else {
                    ratio(c.correct, den)
                }
            };
            object([
                ("eligible", Json::uint(c.eligible)),
                ("observed", Json::uint(c.observed)),
                ("predictions", Json::uint(c.predictions)),
                ("false_attributions", Json::uint(c.predictions - c.correct)),
                (rate, fraction(c.eligible)),
                (precision, fraction(c.predictions)),
                (
                    "reason",
                    if c.eligible == 0 {
                        Json::string("no_eligible_cases")
                    } else if c.predictions == 0 {
                        Json::string("no_predictions")
                    } else {
                        Json::Null
                    },
                ),
            ])
        };
        object([
            ("unrelated", result(unrelated)),
            ("no_evidence", result(muted)),
        ])
    }
}

fn observe(metric: &Metric, seed: u64, control: bool) -> Result<Json, Error> {
    let Source::Simulated(name) = metric.source else {
        return Err(GAP.into());
    };
    if control || !primary(metric) || !matches!(metric.schedule, Schedule::Due { .. }) {
        return Err("role privacy requires a scheduled primary simulation".into());
    }
    let config = LinkProfileConfig::parse_str(profile(name)?)?;
    let (counts, traffic, trace) = attribution::measure(study(metric)?, &config, seed)?;
    record(metric, seed, counts, &traffic, &trace)
}

/// The driver requires these exact controls and reconciles the dispatches
/// with transport counters before releasing any sampled result.
fn record(
    metric: &Metric,
    seed: u64,
    counts: Counts,
    t: &Traffic,
    trace: &str,
) -> Result<Json, Error> {
    let study = study(metric)?;
    let profile = metric.source.labels().1;
    study.check(counts)?;
    let n = PEERS as u64;
    let activity = match study {
        Study::Holder => object([
            (
                "scopes",
                Json::Array(
                    if profile == "tor" {
                        ["public_commons_tor_only", "private_community"]
                    } else {
                        ["public_commons_direct", "public_commons_tor_only"]
                    }
                    .map(Json::string)
                    .into(),
                ),
            ),
            ("active_serving_identities", Json::uint(t.active_identities)),
            ("verified_replies", Json::uint(t.dispatched - t.unavailable)),
            ("sampled_replies", Json::uint(t.sampled_replies)),
        ]),
        Study::Publisher => object([
            ("edition_commits", Json::uint(counts.eligible / 2)),
            ("co_published_envelopes", Json::uint(counts.eligible / 2)),
            (
                "standalone_envelope_updates",
                Json::uint(counts.eligible / 2),
            ),
            ("authored_objects", Json::uint(5 * (counts.eligible / 2))),
            ("serving_identities", Json::uint(t.active_identities)),
            ("serving_replies", Json::uint(2 * n)),
            ("outbound_announcements", Json::uint(t.sent - 2 * n)),
            ("sampled_arrivals", Json::uint(t.sampled_hints)),
            (
                "retries_after_late_ack",
                Json::uint(t.sent - 2 * n - counts.eligible),
            ),
            ("declined", Json::uint(n)),
            (
                "timed_out_before_delivery",
                Json::uint(t.sent - t.dispatched),
            ),
        ]),
    };
    Ok(object([
        ("seed", Json::uint(seed)),
        (
            "logical_input_sha256",
            Json::string(attribution::input_digest(study, seed)),
        ),
        ("trace_fingerprint", Json::string(trace)),
        ("participating_peers", Json::uint(n)),
        ("sampled_peers", Json::uint(SAMPLED as u64)),
        ("activity", activity),
        (
            "requests",
            object([
                ("sent", Json::uint(t.sent)),
                ("dispatched", Json::uint(t.dispatched)),
                ("unavailable", Json::uint(t.unavailable)),
                ("timed_out_censored", Json::uint(t.timed_out)),
                ("tor_circuits_opened", Json::uint(t.circuits)),
            ]),
        ),
        ("population", Population { study, counts }.json()),
    ]))
}

fn recount(metric: &Metric, seed: u64, input: &Json) -> Result<(Counts, String), Error> {
    let data = require_object(input, "role observation")?;
    let pop = require_object(require_field(data, "population", GAP)?, GAP)?;
    let counts = Counts {
        eligible: require_u64(pop, "eligible", GAP)?,
        observed: require_u64(pop, "observed", GAP)?,
        candidates: require_u64(pop, "observed_candidates", GAP)?,
        predictions: require_u64(pop, "predictions", GAP)?,
        correct: require_u64(pop, "correct", GAP)?,
    };
    let trace = require_sha256_hex(data, "trace_fingerprint", GAP)?;
    let traffic = study(metric)?.expected_traffic(metric.source.labels().1)?;
    if record(metric, seed, counts, &traffic, &trace)? != *input {
        return Err("inconsistent or out-of-scope role observation".into());
    }
    Ok((counts, trace))
}

fn calibrated(counts: Counts) -> Result<(), Error> {
    if counts.predictions == 0 || (counts.predictions - counts.correct) * 20 > counts.predictions {
        return Err("role calibration needs predictions and at most 5% false attributions".into());
    }
    Ok(())
}

pub(super) fn collect(plan: &Plan, metric: &Metric, control: bool) -> Result<Vec<Json>, Error> {
    let mut reference = Population::new(study(metric)?);
    let mut records = Vec::new();
    for seed in calibration_seeds(plan.seeds)? {
        let input = (plan.observe)(metric, seed, control)?;
        reference.add(recount(metric, seed, &input)?.0);
        records.push(input);
    }
    calibrated(reference.counts)?;
    plan.seeds
        .iter()
        .zip(records)
        .map(|(&seed, calibration)| {
            Ok(object([
                ("calibration", calibration),
                ("evaluation", (plan.observe)(metric, seed, control)?),
            ]))
        })
        .collect()
}

pub(super) fn validate(plan: &Plan, metric: &Metric, samples: &[Json]) -> Result<Sampling, Error> {
    if samples.len() != plan.seeds.len() {
        return Err(GAP.into());
    }
    let mut calibration = Population::new(study(metric)?);
    let mut evaluation = Population::new(study(metric)?);
    for ((seed, &id), sample) in calibration_seeds(plan.seeds)?
        .into_iter()
        .zip(plan.seeds)
        .zip(samples)
    {
        let data = require_object(sample, GAP)?;
        if data.len() != 2 {
            return Err(GAP.into());
        }
        calibration.add(recount(metric, seed, require_field(data, "calibration", GAP)?)?.0);
        evaluation.add(recount(metric, id, require_field(data, "evaluation", GAP)?)?.0);
    }
    let c = calibration.counts;
    calibrated(c)?;
    let wrong = c.predictions - c.correct;
    Ok(Sampling {
        predicted: c.predictions,
        wrong,
        population: Some(evaluation),
        calibration: object([
            ("estimator", Json::string(plan.task)),
            ("seed_count", Json::uint(samples.len() as u64)),
            ("false_attribution_rate", ratio(wrong, c.predictions)),
            ("cap", ratio(1, 20)),
            ("controls", calibration.controls()),
            ("limitations", Json::string(LIMITATIONS)),
        ]),
    })
}

pub(super) fn measure(metric: &Metric, seed: u64, input: &Json) -> Result<Json, Error> {
    let eval = require_field(require_object(input, GAP)?, "evaluation", GAP)?;
    let (counts, trace) = recount(metric, seed, eval)?;
    let denominator = match metric.name {
        LINKS | ORIGINS => counts.eligible,
        LINK_PRECISION | ORIGIN_PRECISION => counts.predictions,
        OBSERVED => counts.observed,
        _ => return Err(GAP.into()),
    };
    Ok(object([
        ("raw", ratio(counts.correct, denominator)),
        ("checked", Json::uint(study(metric)?.checks())),
        ("eligible", Json::uint(denominator)),
        ("completed", Json::uint(counts.correct)),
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

#[test]
fn role_privacy_calibration_requires_disjoint_inputs_and_caps_errors_among_predictions() {
    for seeds in [&[1000, 10_200], &[1000, 1000], &[1000, 90_000]] {
        assert!(calibration_seeds(seeds).is_err());
    }
    let mut counts = Counts::default();
    assert!(calibrated(counts).is_err());
    counts.predictions = 20;
    counts.correct = 19;
    calibrated(counts).unwrap();
    counts.correct = 18;
    assert!(calibrated(counts).is_err());
}
