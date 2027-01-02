//! Both the writer and reader reduce the full ordered population. The reader
//! accepts only the canonical reconstruction, never a supplied summary, replay
//! result, qualification, safety verdict or total.

use super::plan::{Metric, Plan, Schedule};
use super::{
    Error, Json, access, digest, fairness, membership, object, personal_web, preview, reader,
    resilience, roles,
};
use crate::compare::json_helpers::{
    parse_u64_pairs, reject_unknown_keys, require_array, require_bool, require_field,
    require_object, require_sha256_hex, require_str, require_u64,
};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, MetricDirection, MetricStatus, MetricUnit,
    RawMetricKind, RawPerSeedValues,
};
use crate::evidence::MAX_RECORD_BYTES;
use crate::scorecard::{
    RatioPair, is_percentile_censored, nanos_to_ms, nanos_to_secs, nearest_rank_index,
};

#[derive(Clone)]
pub(super) struct Build {
    pub revision: String,
    pub sha256: String,
    pub control: bool,
}

pub(super) fn is_git_id(id: &str) -> bool {
    matches!(id.len(), 40 | 64) && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl Build {
    fn parse(value: &Json) -> Result<Self, Error> {
        let obj = require_object(value, "build")?;
        let revision = require_str(obj, "revision", "build")?;
        let git_id = revision.strip_suffix("-dirty").unwrap_or(revision);
        if !is_git_id(git_id) {
            return Err("invalid build revision".into());
        }
        Ok(Self {
            revision: revision.into(),
            sha256: require_sha256_hex(obj, "sha256", "build")?,
            control: require_bool(obj, "control", "build")?,
        })
    }

    pub fn json(&self) -> Json {
        object([
            ("revision", Json::string(&self.revision)),
            ("sha256", Json::string(&self.sha256)),
            ("control", Json::Bool(self.control)),
        ])
    }
}

// The most severe gap describes the row. Keep every individual reason too.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Outcome {
    Measured,
    Unmeasurable,
    Censored,
    Missing,
    Failed,
    NotScheduled(&'static str),
    Unsupported(&'static str),
}

impl Outcome {
    pub fn label(self) -> &'static str {
        match self {
            Self::Measured => "measured",
            Self::Unmeasurable => "unmeasurable",
            Self::Censored => "censored",
            Self::Missing => "missing",
            Self::Failed => "failed",
            Self::NotScheduled(_) => "not_scheduled",
            Self::Unsupported(_) => "unsupported",
        }
    }

    pub fn reason(self) -> Option<&'static str> {
        Some(match self {
            Self::Measured => return None,
            Self::Unmeasurable => "empty_denominator",
            Self::Censored => "insufficient_completions",
            Self::Missing => "missing_observation",
            Self::Failed => "producer_failed",
            Self::NotScheduled(reason) | Self::Unsupported(reason) => reason,
        })
    }
}

/// Internally an integer is a fraction with denominator one. Keep exact ranks
/// for absolute changes and floor decisions even above 2^53.
pub(super) struct Summary {
    pub values: Vec<RatioPair>,
    pub median_ci95: Option<[f64; 2]>,
    pub median: RatioPair,
    pub p25: RatioPair,
    pub p75: RatioPair,
    pub worst: RatioPair,
}

impl Summary {
    fn new(metric: &Metric, values: Vec<RatioPair>) -> Self {
        let mut sorted = values.clone();
        sorted.sort_by(|a, b| a.cmp_valid(*b));
        let at = |p| sorted[nearest_rank_index(sorted.len(), p)];
        Self {
            median: at(50),
            median_ci95: None,
            p25: at(25),
            p75: at(75),
            worst: sorted[if metric.direction == MetricDirection::HigherIsBetter {
                0
            } else {
                sorted.len() - 1
            }],
            values,
        }
    }

    pub fn json(&self, metric: &Metric) -> Json {
        let mut summary = object([
            ("median", value(metric, self.median)),
            ("p25", value(metric, self.p25)),
            ("p75", value(metric, self.p75)),
            ("worst", value(metric, self.worst)),
        ]);
        if let (Some([low, high]), Json::Object(fields)) = (self.median_ci95, &mut summary) {
            fields.insert(
                "median_ci95".into(),
                object([
                    ("n", Json::uint(self.values.len() as u64)),
                    ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
                    ("resamples", Json::uint(DEFAULT_BOOTSTRAP_RESAMPLES as u64)),
                    ("low", Json::float(low)),
                    ("high", Json::float(high)),
                ]),
            );
        }
        summary
    }
}

pub(super) fn in_units(unit: MetricUnit, p: RatioPair) -> f64 {
    match unit {
        MetricUnit::Milliseconds => nanos_to_ms(p.numerator),
        MetricUnit::Seconds => nanos_to_secs(p.numerator),
        _ => p.as_f64().expect("only measured values have display units"),
    }
}

fn value(metric: &Metric, p: RatioPair) -> Json {
    match metric.unit {
        MetricUnit::Bytes | MetricUnit::Count => Json::uint(p.numerator),
        MetricUnit::Rate if resilience::is_shift(metric) => Json::float(resilience::points(p)),
        unit => Json::float(in_units(unit, p)),
    }
}

pub(super) fn raw(unit: MetricUnit, pairs: &[RatioPair]) -> RawPerSeedValues {
    match unit {
        MetricUnit::Rate | MetricUnit::Ratio => RawPerSeedValues::RatioU64(pairs.to_vec()),
        _ => RawPerSeedValues::U64(pairs.iter().map(|p| Some(p.numerator)).collect()),
    }
}

#[derive(Default)]
struct Totals {
    checked: u128,
    eligible: u128,
    completed: u128,
    numerator: u128,
    denominator: u128,
    clean_numerator: u128,
    clean_denominator: u128,
}

impl Totals {
    fn json(&self, metric: &Metric) -> Json {
        let total = |clean, observed| {
            if resilience::is_shift(metric) {
                Json::Array(vec![Json::uint128(clean), Json::uint128(observed)])
            } else {
                Json::uint128(observed)
            }
        };
        object([
            ("checked", Json::uint128(self.checked)),
            ("eligible", Json::uint128(self.eligible)),
            ("completed", Json::uint128(self.completed)),
            (
                "failed_attempts",
                Json::uint128(self.eligible - self.completed),
            ),
            ("numerator", total(self.clean_numerator, self.numerator)),
            (
                "denominator",
                if matches!(metric.unit, MetricUnit::Rate | MetricUnit::Ratio) {
                    total(self.clean_denominator, self.denominator)
                } else {
                    Json::Null
                },
            ),
        ])
    }
}

/// Each due ID has either a fixed `failure` code or one observation. `checked`
/// covers all scheduled events, not just the successful subset. `eligible`
/// includes failed attempts. Completion rates must reconcile with those
/// counters; utilization divides used by available capacity, not host counts.
fn inspect(
    metric: &Metric,
    sample: &Json,
    totals: &mut Totals,
) -> Result<(Outcome, Option<RatioPair>), Error> {
    let ctx = metric.name;
    let data = require_object(sample, ctx)?;
    if let Some(failure) = data.get("failure") {
        reject_unknown_keys(data, ctx, &["failure"])?;
        let outcome = match failure.as_str() {
            Some("missing") => Outcome::Missing,
            Some("failed") => Outcome::Failed,
            _ => return Err("invalid producer failure".into()),
        };
        return Ok((outcome, None));
    }
    reject_unknown_keys(
        data,
        ctx,
        &[
            "raw",
            "checked",
            "eligible",
            "completed",
            "trace_fingerprint",
            "safety",
        ],
    )?;
    let checked = require_u64(data, "checked", ctx)?;
    let eligible = require_u64(data, "eligible", ctx)?;
    let completed = require_u64(data, "completed", ctx)?;
    if metric.schedule != (Schedule::Due { checks: checked }) {
        return Err(format!("[INVARIANT_FAIL] {ctx}: incomplete audit coverage").into());
    }
    let safety = require_object(require_field(data, "safety", ctx)?, "safety")?;
    let rules = [
        "corrupt_accepted_count",
        "storage_budget_violations",
        "pinned_eviction_count",
        "rule_violations",
    ];
    reject_unknown_keys(safety, "safety", &rules)?;
    for rule in rules {
        if require_u64(safety, rule, "safety")? != 0 {
            return Err(format!("[INVARIANT_FAIL] {ctx}: {rule}").into());
        }
    }
    if metric.source.simulated() {
        require_sha256_hex(data, "trace_fingerprint", ctx)?;
    } else if !require_field(data, "trace_fingerprint", ctx)?.is_null() {
        return Err("trial results cannot claim a simulation trace".into());
    }
    if completed > eligible
        || eligible > checked
        || metric.exclusions.is_none() && eligible != checked
    {
        return Err(format!("{ctx}: impossible attempt counts").into());
    }
    totals.checked += u128::from(checked);
    totals.eligible += u128::from(eligible);
    totals.completed += u128::from(completed);
    let raw = require_field(data, "raw", ctx)?;
    if raw.is_null() && matches!(metric.rebaseline_id, resilience::ID | personal_web::ID) {
        if eligible != 0 && completed == eligible {
            return Err(format!("{ctx}: missing paired measurement").into());
        }
        let state = if completed < eligible {
            Outcome::Censored
        } else {
            Outcome::Unmeasurable
        };
        return Ok((state, None));
    }
    if resilience::is_shift(metric) {
        let rates = parse_u64_pairs(raw, 2, ctx)?;
        let (clean, degraded) = (rates[0], rates[1]);
        totals.clean_numerator += u128::from(clean.numerator);
        totals.clean_denominator += u128::from(clean.denominator);
        totals.numerator += u128::from(degraded.numerator);
        totals.denominator += u128::from(degraded.denominator);
        return Ok((Outcome::Measured, Some(resilience::shift(clean, degraded)?)));
    }
    let kind = metric.raw_kind()?;
    // An empty class has no denominator, not a censored completion time.
    let censored = !(eligible == 0 && kind == RawMetricKind::RatioBytes)
        && metric
            .percentile
            .is_some_and(|p| is_percentile_censored(completed, eligible, p));
    if censored && completed == 0 {
        if !raw.is_null() {
            return Err("a percentile without completions must be null".into());
        }
        return Ok((Outcome::Censored, None));
    }
    let pair = if matches!(metric.unit, MetricUnit::Rate | MetricUnit::Ratio) {
        let [num, den] = require_array(raw, ctx)? else {
            return Err("expected [numerator, denominator]".into());
        };
        let p = RatioPair::new(
            num.as_u64().ok_or("invalid numerator")?,
            den.as_u64().ok_or("invalid denominator")?,
        );
        if kind == RawMetricKind::RatioCounts && p != RatioPair::new(completed, eligible) {
            return Err(format!("{ctx}: rate disagrees with completed/eligible").into());
        }
        p
    } else {
        RatioPair::new(require_u64(data, "raw", ctx)?, 1)
    };
    totals.numerator += u128::from(pair.numerator);
    totals.denominator += u128::from(pair.denominator);
    if pair.denominator == 0 {
        Ok((Outcome::Unmeasurable, None))
    } else if censored {
        Ok((Outcome::Censored, None))
    } else {
        Ok((Outcome::Measured, Some(pair)))
    }
}

pub(super) struct Sampling {
    pub predicted: u64,
    pub wrong: u64,
    pub calibration: Json,
    pub population: Option<roles::Population>,
}

pub(super) struct Row<'a> {
    pub metric: &'a Metric,
    pub outcome: Outcome,
    pub summary: Option<Summary>,
    pub sampling: Option<Sampling>,
    status: Option<MetricStatus>,
    observations: Vec<Json>,
    totals: Totals,
}

fn observation_input(plan: &Plan) -> &'static str {
    match plan.id {
        preview::ID | preview::TWO => "walkthrough",
        access::ID => "access",
        reader::ID => "reader",
        roles::HOLDER => "holder",
        roles::PUBLISHER => "publisher",
        membership::ID => "membership",
        fairness::ID => "fairness",
        personal_web::ID => "personal_web",
        resilience::ID => "resilience",
        _ => "sample",
    }
}

fn sampled(plan: &Plan) -> bool {
    matches!(plan.id, reader::ID | roles::HOLDER | roles::PUBLISHER)
}

fn primary(metric: &Metric) -> bool {
    reader::primary(metric) || roles::primary(metric)
}

// Only the primary row carries the aggregate fixture. Project its siblings
// from that exact population, never from separately supplied observations.
fn primary_samples(plan: &Plan, rows: &[Row<'_>], metric: &Metric) -> Result<Vec<Json>, Error> {
    let row = rows
        .iter()
        .find(|row| row.metric.source == metric.source && primary(row.metric))
        .ok_or("missing primary observer evidence")?;
    row.observations
        .iter()
        .map(|obs| {
            Ok(require_field(
                require_object(obs, plan.id)?,
                observation_input(plan),
                plan.id,
            )?
            .clone())
        })
        .collect()
}

#[derive(Default)]
struct Runs {
    fairness: fairness::Runs,
    personal_web: personal_web::Runs,
    resilience: resilience::Runs,
}

impl<'a> Row<'a> {
    fn reduce(
        plan: &Plan,
        metric: &'a Metric,
        build: &Build,
        runs: &mut Runs,
        input: impl Fn(usize, u64) -> Result<Json, Error>,
    ) -> Result<Self, Error> {
        let ids = metric.ids(plan);
        if build.control
            && (sampled(plan)
                || matches!(
                    plan.id,
                    preview::ID
                        | preview::TWO
                        | access::ID
                        | membership::ID
                        | fairness::ID
                        | personal_web::ID
                        | resilience::ID
                ))
        {
            return Err("this case has no synthetic control".into());
        }
        let inputs = (sampled(plan) && !ids.is_empty())
            .then(|| {
                ids.iter()
                    .enumerate()
                    .map(|(i, &id)| input(i, id))
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?;
        let sampling = if let Some(samples) = &inputs
            && primary(metric)
        {
            Some(if plan.id == reader::ID {
                let c = reader::validate(plan, metric, samples)?;
                Sampling {
                    predicted: c.predicted,
                    wrong: c.wrong,
                    calibration: c.json(),
                    population: None,
                }
            } else {
                roles::validate(plan, metric, samples)?
            })
        } else {
            None
        };
        let mut samples = inputs.map(Vec::into_iter);
        let mut outcome = match metric.schedule {
            Schedule::Unsupported(why) => Outcome::Unsupported(why),
            Schedule::NotScheduled(why) => Outcome::NotScheduled(why),
            Schedule::Due { .. } => Outcome::Measured,
        };
        let mut totals = Totals::default();
        let mut observations = Vec::new();
        let mut values = Vec::new();
        for (index, &id) in ids.iter().enumerate() {
            // Recount case-specific observations on both collection and validation.
            let (sample, evidence) = if plan.id == fairness::ID {
                let (sample, evidence) = runs.fairness.project(metric, id, || input(index, id))?;
                (sample, Some(evidence))
            } else if plan.id == resilience::ID {
                let (sample, evidence) =
                    runs.resilience.project(metric, id, || input(index, id))?;
                (sample, Some(evidence))
            } else if plan.id == personal_web::ID {
                let (sample, evidence) =
                    runs.personal_web
                        .project(plan, build, metric, id, || input(index, id))?;
                (sample, Some(evidence))
            } else {
                let sample = match samples.as_mut() {
                    Some(iter) => iter.next().ok_or("missing observer sample")?,
                    None => input(index, id)?,
                };
                match plan.id {
                    preview::ID | preview::TWO => {
                        (preview::measure(metric, &sample)?, Some(sample))
                    }
                    access::ID => (access::measure(metric, &sample)?, Some(sample)),
                    reader::ID => (reader::measure(metric, id, &sample)?, Some(sample)),
                    roles::HOLDER | roles::PUBLISHER => {
                        (roles::measure(metric, id, &sample)?, Some(sample))
                    }
                    membership::ID => (membership::measure(metric, &sample)?, Some(sample)),
                    _ => (sample, None),
                }
            };
            let (state, pair) = inspect(metric, &sample, &mut totals)
                .map_err(|err| format!("{:?} observation {id}: {err}", metric.key()))?;
            if matches!(plan.id, preview::ID | preview::TWO) && state == Outcome::Failed {
                // Unlike a missing capture, a failed visit is an observed attempt.
                totals.checked += 1;
                totals.eligible += 1;
            }
            let replay = if metric.source.simulated()
                && !matches!(state, Outcome::Missing | Outcome::Failed)
            {
                Json::string(digest(&object([
                    ("build", build.json()),
                    ("plan_id", Json::string(plan.id)),
                    ("measure", metric.json()),
                    ("seed", Json::uint(id)),
                    ("sample", evidence.as_ref().unwrap_or(&sample).clone()),
                ]))?)
            } else {
                Json::Null
            };
            // Lost access is a failed control, not an advisory rate regression.
            // Preserve the attempts and replay, but withhold a score.
            let (state, pair) =
                if plan.id == access::ID && pair.is_some_and(|p| p.numerator != p.denominator) {
                    (Outcome::Failed, None)
                } else {
                    (state, pair)
                };
            outcome = outcome.max(state);
            values.extend(pair);
            let mut observation = object([
                (
                    if metric.source.simulated() {
                        "seed"
                    } else {
                        "trial_id"
                    },
                    Json::uint(id),
                ),
                ("outcome", Json::string(state.label())),
                ("reason", state.reason().map_or(Json::Null, Json::string)),
                ("value", pair.map_or(Json::Null, |p| value(metric, p))),
                ("replay_sha256", replay),
                ("sample", sample),
            ]);
            if let (Some(input), Json::Object(fields)) = (evidence, &mut observation)
                && (!sampled(plan) || primary(metric))
            {
                fields.insert(observation_input(plan).into(), input);
            }
            observations.push(observation);
        }
        let mut summary = (outcome == Outcome::Measured).then(|| Summary::new(metric, values));
        if sampled(plan)
            && let Some(s) = &mut summary
        {
            // Keep the reader's fixed bootstrap convention. Profile and
            // metric name separate the draws for each companion.
            s.median_ci95 = Some(reader::median_interval(metric, &s.values)?);
        }
        let status = metric
            .limits
            .filter(|_| !ids.is_empty())
            .map(|rule| match &summary {
                Some(s)
                    if metric.meets(s.median, rule.floor)
                        && rule.worst.is_none_or(|w| metric.meets(s.worst, w)) =>
                {
                    if metric.meets(s.median, rule.target) {
                        MetricStatus::TargetMet
                    } else {
                        MetricStatus::Pass
                    }
                }
                _ => MetricStatus::FloorFail,
            });
        Ok(Self {
            metric,
            outcome,
            summary,
            sampling,
            status,
            observations,
            totals,
        })
    }

    pub fn verdict(&self) -> Option<String> {
        let status = self.status?.as_str();
        Some(if self.metric.limits?.enforced {
            status.into()
        } else {
            format!("TRIAL_{status}")
        })
    }

    pub fn breach_warning(&self) -> bool {
        let (Some(rule), Some(s)) = (self.metric.limits, &self.summary) else {
            return false;
        };
        self.metric.source.simulated()
            && rule.worst.is_none()
            && s.values
                .iter()
                .filter(|&&v| !self.metric.meets(v, rule.floor))
                .count()
                * 10
                > s.values.len()
    }

    pub fn result(&self) -> Json {
        let mut result = object([
            ("outcome", Json::string(self.outcome.label())),
            (
                "reason",
                self.outcome.reason().map_or(Json::Null, Json::string),
            ),
            ("qualification", Json::string(self.metric.qualification())),
            (
                "summary",
                self.summary
                    .as_ref()
                    .map_or(Json::Null, |s| s.json(self.metric)),
            ),
            ("verdict", self.verdict().map_or(Json::Null, Json::string)),
            ("seed_breach_warning", Json::Bool(self.breach_warning())),
        ]);
        if let (Some(sampling), Json::Object(fields)) = (&self.sampling, &mut result) {
            fields.insert("calibration".into(), sampling.calibration.clone());
            if let Some(population) = &sampling.population {
                fields.insert("population".into(), population.json());
            }
        }
        result
    }

    fn json(&self) -> Json {
        object([
            ("measure", self.metric.json()),
            ("result", self.result()),
            ("observations", Json::Array(self.observations.clone())),
            (
                "totals",
                if self.observations.is_empty() {
                    Json::Null
                } else {
                    self.totals.json(self.metric)
                },
            ),
        ])
    }
}

pub(super) struct Report<'a> {
    pub plan: &'a Plan,
    pub build: Build,
    pub rows: Vec<Row<'a>>,
}

impl<'a> Report<'a> {
    pub fn collect(plan: &'a Plan, build: Build) -> Result<Self, Error> {
        Self::collect_with(plan, build, plan.observe)
    }

    pub(super) fn collect_with(
        plan: &'a Plan,
        build: Build,
        producer: impl Fn(&Metric, u64, bool) -> Result<Json, Error>,
    ) -> Result<Self, Error> {
        let mut rows = Vec::new();
        let mut runs = Runs::default();
        for metric in &plan.metrics {
            if sampled(plan) && !metric.ids(plan).is_empty() {
                let samples = if !primary(metric) {
                    primary_samples(plan, &rows, metric)?
                } else if plan.id == reader::ID {
                    reader::collect(plan, metric, build.control)?
                } else {
                    roles::collect(plan, metric, build.control)?
                };
                rows.push(Row::reduce(plan, metric, &build, &mut runs, |i, _| {
                    samples
                        .get(i)
                        .cloned()
                        .ok_or_else(|| "missing observer sample".into())
                })?);
                continue;
            }
            let row = Row::reduce(plan, metric, &build, &mut runs, |_, id| {
                let observe = || producer(metric, id, build.control);
                let first = observe()?;
                if metric.source.simulated() && first != observe()? {
                    return Err(format!(
                        "[INVARIANT_FAIL] {} seed {id}: replay mismatch",
                        metric.name
                    )
                    .into());
                }
                Ok(first)
            })?;
            rows.push(row);
        }
        Ok(Self { plan, build, rows })
    }

    pub fn canonical(&self) -> Result<String, Error> {
        let report = object([
            ("schema_version", Json::uint(1)),
            ("report_kind", Json::string("product_evidence")),
            ("provenance", self.plan.provenance()?),
            ("build", self.build.json()),
            (
                "rows",
                Json::Array(self.rows.iter().map(Row::json).collect()),
            ),
        ]);
        // Keep multi-arm sender timelines within the existing evidence bound.
        let report = if matches!(self.plan.id, resilience::ID | personal_web::ID) {
            report.to_canonical_compact()?
        } else {
            report.to_canonical_pretty()?
        };
        if report.len() as u64 > MAX_RECORD_BYTES {
            return Err("product evidence exceeds size limit".into());
        }
        Ok(report)
    }

    pub fn parse(plan: &'a Plan, text: &str) -> Result<Self, Error> {
        let doc = Json::parse(text)?;
        let ctx = "product_evidence";
        let root = require_object(&doc, ctx)?;
        if require_str(root, "report_kind", ctx)? != ctx
            || require_u64(root, "schema_version", ctx)? != 1
        {
            return Err("unsupported product evidence kind or version".into());
        }
        if require_field(root, "provenance", ctx)? != &plan.provenance()? {
            return Err("incompatible plan or provenance; a changed workload requires a registered new series".into());
        }
        let build = Build::parse(require_field(root, "build", ctx)?)?;
        let records = require_array(require_field(root, "rows", ctx)?, "rows")?;
        if records.len() != plan.metrics.len() {
            return Err("missing or unexpected product evidence rows".into());
        }
        let mut rows = Vec::new();
        let mut runs = Runs::default();
        for (record, metric) in records.iter().zip(&plan.metrics) {
            let row = require_object(record, metric.name)?;
            if require_field(row, "measure", ctx)? != &metric.json() {
                return Err(format!(
                    "expected registered row {:?}; duplicate, reordered or incompatible measure",
                    metric.key()
                )
                .into());
            }
            let observations =
                require_array(require_field(row, "observations", ctx)?, "observations")?;
            if observations.len() != metric.ids(plan).len() {
                return Err(format!("{}: unexpected observation count", metric.name).into());
            }
            let input = observation_input(plan);
            let cached = (sampled(plan) && !primary(metric) && !observations.is_empty())
                .then(|| primary_samples(plan, &rows, metric))
                .transpose()?;
            let checked = Row::reduce(plan, metric, &build, &mut runs, |i, _| {
                if let Some(samples) = &cached {
                    return samples
                        .get(i)
                        .cloned()
                        .ok_or_else(|| "missing observer sample".into());
                }
                let saved = require_field(require_object(&observations[i], ctx)?, input, ctx)?;
                if matches!(plan.id, fairness::ID | resilience::ID | personal_web::ID) {
                    return Ok(require_field(require_object(saved, input)?, "run", input)?.clone());
                }
                Ok(saved.clone())
            })?;
            if checked.json() != *record {
                return Err(format!(
                    "{:?}: inconsistent sample order, replay, totals or summary",
                    metric.key()
                )
                .into());
            }
            rows.push(checked);
        }
        let report = Self { plan, build, rows };
        if report.canonical()? != text {
            return Err("unexpected fields or noncanonical product evidence".into());
        }
        Ok(report)
    }

    pub fn check(&self) -> Result<(), Error> {
        for row in &self.rows {
            if self.plan.id == access::ID && row.totals.completed < row.totals.eligible {
                return Err(format!(
                    "[INVARIANT_FAIL] {:?}: {} of {} entitled reads failed",
                    row.metric.key(),
                    row.totals.eligible - row.totals.completed,
                    row.totals.eligible
                )
                .into());
            }
            if matches!(row.outcome, Outcome::Missing | Outcome::Failed)
                || row.status == Some(MetricStatus::FloorFail)
                    && row.metric.limits.is_some_and(|rule| rule.enforced)
            {
                return Err(format!(
                    "{:?}: {} {}",
                    row.metric.key(),
                    row.outcome.label(),
                    row.verdict().as_deref().unwrap_or("collection failed")
                )
                .into());
            }
        }
        Ok(())
    }
}
