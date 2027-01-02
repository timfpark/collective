//! The reviewed registration, not either report, defines the population and
//! policy. The plan digest covers the input identities and every expected row.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    Error, Json, access, digest, fairness, membership, object, personal_web, preview, reader,
    resilience, roles, synthetic,
};
use crate::cli::CliError;
use crate::compare::json_helpers::is_sha256_hex;
use crate::compare::{ALL_DIMENSIONS, MetricDirection, MetricUnit, RawMetricKind};
use crate::milestone::{MilestoneUnit, SeriesIdentity};
use crate::scorecard::RatioPair;
use crate::suite::SuiteTier;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Suite {
    PrSmoke,
    Nightly,
}

impl Suite {
    pub fn parse(name: &str) -> Result<Self, CliError> {
        match name {
            "pr_smoke" => Ok(Self::PrSmoke),
            "nightly" => Ok(Self::Nightly),
            _ => Err(CliError::new("expected pr_smoke or nightly")),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::PrSmoke => "pr_smoke",
            Self::Nightly => "nightly",
        }
    }

    // Reuse the public tuning inputs, not the suite runner or protected draws.
    pub fn inputs(self) -> SuiteTier {
        match self {
            Self::PrSmoke => SuiteTier::Smoke,
            Self::Nightly => SuiteTier::Full,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Case {
    SyntheticV1,
    SyntheticV2,
    PublicPreviewV1,
    TwoCollectionsV1,
    AccessRevocationV1,
    ReaderPrivacyV1,
    HolderPrivacyV1,
    PublisherPrivacyV1,
    MembershipV1,
    FairnessV1,
    PersonalWebV1,
    ResilienceV1,
}

impl Case {
    pub fn parse(name: &str) -> Result<Self, CliError> {
        match name {
            "synthetic-v1" => Ok(Self::SyntheticV1),
            "synthetic-v2" => Ok(Self::SyntheticV2),
            preview::ID => Ok(Self::PublicPreviewV1),
            preview::TWO => Ok(Self::TwoCollectionsV1),
            access::ID => Ok(Self::AccessRevocationV1),
            reader::ID => Ok(Self::ReaderPrivacyV1),
            roles::HOLDER => Ok(Self::HolderPrivacyV1),
            roles::PUBLISHER => Ok(Self::PublisherPrivacyV1),
            membership::ID => Ok(Self::MembershipV1),
            fairness::ID => Ok(Self::FairnessV1),
            personal_web::ID => Ok(Self::PersonalWebV1),
            resilience::ID => Ok(Self::ResilienceV1),
            _ => Err(CliError::new("unregistered product evidence case")),
        }
    }

    pub fn plan(self, suite: Suite) -> Result<Plan, Error> {
        let plan = match self {
            Self::SyntheticV1 => synthetic::plan(suite, "synthetic-v1", 20),
            Self::SyntheticV2 => synthetic::plan(suite, "synthetic-v2", 40),
            Self::PublicPreviewV1 => preview::plan(suite, preview::ID)?,
            Self::TwoCollectionsV1 => preview::plan(suite, preview::TWO)?,
            Self::AccessRevocationV1 => access::plan(suite)?,
            Self::ReaderPrivacyV1 => reader::plan(suite)?,
            Self::HolderPrivacyV1 => roles::plan(suite, roles::Study::Holder)?,
            Self::PublisherPrivacyV1 => roles::plan(suite, roles::Study::Publisher)?,
            Self::MembershipV1 => membership::plan(suite)?,
            Self::FairnessV1 => fairness::plan(suite)?,
            Self::PersonalWebV1 => personal_web::plan(suite)?,
            Self::ResilienceV1 => resilience::plan(suite)?,
        };
        plan.validate()?;
        Ok(plan)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Source {
    Simulated(&'static str),
    Physical(&'static str),
    Human(&'static str),
}

impl Source {
    pub fn labels(self) -> (&'static str, &'static str) {
        match self {
            Self::Simulated(profile) => ("simulated", profile),
            Self::Physical(environment) => ("physical", environment),
            Self::Human(environment) => ("human", environment),
        }
    }

    pub fn simulated(self) -> bool {
        matches!(self, Self::Simulated(_))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Schedule {
    Unsupported(&'static str),
    NotScheduled(&'static str),
    Due { checks: u64 },
}

/// Only a reviewed reference can have trial limits. Bounds are exact fractions
/// in raw units (including ns), independent of the effect used for inference.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Limits {
    pub reference: &'static str,
    pub floor: RatioPair,
    pub target: RatioPair,
    pub worst: Option<RatioPair>,
    pub enforced: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Metric {
    pub dimension: &'static str,
    pub name: &'static str,
    pub source: Source,
    pub cohort: Option<&'static str>,
    pub arm: Option<&'static str>,
    pub definition_id: &'static str,
    pub definition: &'static str,
    pub population: &'static str,
    pub window: &'static str,
    pub exclusions: Option<&'static str>,
    pub unit: MetricUnit,
    pub direction: MetricDirection,
    pub percentile: Option<u8>,
    pub min_abs: Option<f64>,
    pub min_rel: Option<f64>,
    pub schedule: Schedule,
    pub trial_ids: &'static [u64],
    pub profile_sha256: String,
    pub rebaseline_id: &'static str,
    pub amendment: Option<&'static str>,
    pub baseline_ref: Option<&'static str>,
    pub limits: Option<Limits>,
}

impl Metric {
    pub fn key(&self) -> (&str, &str, Source, Option<&str>, Option<&str>) {
        (
            self.dimension,
            self.name,
            self.source,
            self.cohort,
            self.arm,
        )
    }

    pub fn qualification(&self) -> &'static str {
        if matches!(self.schedule, Schedule::Unsupported(_)) {
            "unsupported"
        } else if self.limits.is_some_and(|rule| rule.enforced) {
            "enforced"
        } else if self.baseline_ref.is_some() {
            "baselined"
        } else {
            "advisory"
        }
    }

    pub fn meets(&self, value: RatioPair, bound: RatioPair) -> bool {
        match self.direction {
            MetricDirection::LowerIsBetter => value.cmp_valid(bound).is_le(),
            MetricDirection::HigherIsBetter => value.cmp_valid(bound).is_ge(),
        }
    }

    fn validate(&self, plan: &Plan) -> Result<(), Error> {
        self.raw_kind()?;
        if !ALL_DIMENSIONS
            .iter()
            .any(|(name, _)| *name == self.dimension)
            || [
                self.name,
                self.definition_id,
                self.definition,
                self.population,
                self.window,
                self.rebaseline_id,
            ]
            .contains(&"")
            || !is_sha256_hex(&self.profile_sha256)
        {
            return Err(format!("invalid metric definition: {}", self.name).into());
        }
        let ids = self.ids(plan);
        if matches!(self.schedule, Schedule::Due { .. }) && ids.is_empty()
            || matches!(
                self.schedule,
                Schedule::Due { checks: 0 }
                    | Schedule::Unsupported("")
                    | Schedule::NotScheduled("")
            )
            || self.source.simulated() && !self.trial_ids.is_empty()
            || ids.iter().collect::<BTreeSet<_>>().len() != ids.len()
        {
            return Err(format!("invalid measurement schedule: {}", self.name).into());
        }
        if self.percentile.is_some_and(|p| !(1..=100).contains(&p))
            || resilience::is_shift(self) && (self.limits.is_some() || self.min_rel.is_some())
            || [self.min_abs, self.min_rel]
                .into_iter()
                .flatten()
                .any(|v| !v.is_finite() || v <= 0.0)
            || self.baseline_ref == Some("")
            || matches!(self.schedule, Schedule::Unsupported(_)) && self.baseline_ref.is_some()
        {
            return Err(format!("invalid analysis plan: {}", self.name).into());
        }
        if let Some(rule) = self.limits
            && (self.baseline_ref.is_none()
                || rule.reference.is_empty()
                || [Some(rule.floor), Some(rule.target), rule.worst]
                    .into_iter()
                    .flatten()
                    .any(|p| p.denominator == 0)
                || !self.meets(rule.target, rule.floor))
        {
            return Err("limits require a reviewed reference and valid bounds".into());
        }
        Ok(())
    }

    pub fn raw_kind(&self) -> Result<RawMetricKind, Error> {
        Ok(match self.unit {
            MetricUnit::Rate
                if fairness::is_utilization(self)
                    || resilience::is_shift(self)
                    || self.name == resilience::ISOLATION =>
            {
                RawMetricKind::RatioBytes
            }
            MetricUnit::Rate => RawMetricKind::RatioCounts,
            MetricUnit::Ratio => RawMetricKind::RatioBytes,
            MetricUnit::Count => RawMetricKind::ScalarCounts,
            MetricUnit::Bytes => RawMetricKind::ScalarBytes,
            MetricUnit::Milliseconds => RawMetricKind::DurationNsMs,
            MetricUnit::Seconds => RawMetricKind::DurationNsSecs,
            _ => return Err("unregistered raw measurement unit".into()),
        })
    }

    pub fn ids(&self, plan: &Plan) -> &'static [u64] {
        match self.schedule {
            Schedule::Due { .. } if self.source.simulated() => plan.seeds,
            Schedule::Due { .. } => self.trial_ids,
            _ => &[],
        }
    }

    pub fn json(&self) -> Json {
        let (source, context) = self.source.labels();
        let (checks, reason) = match self.schedule {
            Schedule::Due { checks } => (Json::uint(checks), Json::Null),
            Schedule::NotScheduled(why) | Schedule::Unsupported(why) => {
                (Json::Null, Json::string(why))
            }
        };
        let optional = |s: Option<&str>| s.map_or(Json::Null, Json::string);
        let fraction =
            |p: RatioPair| Json::Array(vec![Json::uint(p.numerator), Json::uint(p.denominator)]);
        object([
            ("dimension", Json::string(self.dimension)),
            ("metric", Json::string(self.name)),
            ("source", Json::string(source)),
            (
                if self.source.simulated() {
                    "profile"
                } else {
                    "environment"
                },
                Json::string(context),
            ),
            ("profile_sha256", Json::string(&self.profile_sha256)),
            ("trial_ids", numbers(self.trial_ids)),
            ("cohort", optional(self.cohort)),
            ("arm", optional(self.arm)),
            ("definition_id", Json::string(self.definition_id)),
            ("definition", Json::string(self.definition)),
            ("population", Json::string(self.population)),
            ("window", Json::string(self.window)),
            ("exclusions", optional(self.exclusions)),
            (
                "unit",
                Json::string(if resilience::is_shift(self) {
                    "pp"
                } else {
                    self.unit.as_str()
                }),
            ),
            (
                "raw_unit",
                Json::string(match self.unit {
                    MetricUnit::Milliseconds | MetricUnit::Seconds => "ns",
                    MetricUnit::Rate if resilience::is_shift(self) => {
                        "[clean fraction, degraded fraction]"
                    }
                    MetricUnit::Rate if self.name == resilience::ISOLATION => "isolated/online",
                    MetricUnit::Rate if fairness::is_utilization(self) => "used/available",
                    MetricUnit::Rate => "completed/eligible",
                    MetricUnit::Ratio => "numerator/denominator",
                    unit => unit.as_str(),
                }),
            ),
            ("direction", Json::string(self.direction.as_str())),
            ("percentile", Json::opt_uint(self.percentile.map(u64::from))),
            ("min_practical_effect_abs", Json::opt_float(self.min_abs)),
            ("min_practical_effect_rel", Json::opt_float(self.min_rel)),
            ("expected_checks", checks),
            ("schedule_reason", reason),
            ("qualification", Json::string(self.qualification())),
            ("rebaseline_id", Json::string(self.rebaseline_id)),
            ("amendment", optional(self.amendment)),
            ("baseline_ref", optional(self.baseline_ref)),
            (
                "thresholds",
                self.limits.map_or(Json::Null, |rule| {
                    object([
                        ("reference", Json::string(rule.reference)),
                        ("floor", fraction(rule.floor)),
                        ("target", fraction(rule.target)),
                        ("worst_seed_floor", rule.worst.map_or(Json::Null, fraction)),
                    ])
                }),
            ),
        ])
    }
}

pub(super) struct Plan {
    pub id: &'static str,
    pub family: &'static str,
    pub owner: &'static str,
    pub task: &'static str,
    pub suite: Suite,
    pub seed_set: &'static str,
    pub seeds: &'static [u64],
    pub simulator: &'static str,
    pub workload_sha256: String,
    pub inputs: BTreeMap<&'static str, String>,
    pub metrics: Vec<Metric>,
    /// One independent attempt (metric, seed or trial ID, control). Return
    /// bounded inputs, never precomputed aggregates. Derived rows reuse the
    /// same profile's primary observations. Use `Err` for invalid evidence.
    pub observe: fn(&Metric, u64, bool) -> Result<Json, Error>,
}

fn numbers(values: &[u64]) -> Json {
    Json::Array(values.iter().copied().map(Json::uint).collect())
}

impl Plan {
    pub fn validate(&self) -> Result<(), Error> {
        if self.metrics.is_empty()
            || self.inputs.is_empty()
            || [self.id, self.family, self.task, self.owner].contains(&"")
            || !is_sha256_hex(&self.workload_sha256)
            || self.inputs.values().any(|s| !is_sha256_hex(s))
            || self.seeds.iter().collect::<BTreeSet<_>>().len() != self.seeds.len()
        {
            return Err("invalid evidence plan inputs".into());
        }
        let mut keys = BTreeSet::new();
        for m in &self.metrics {
            m.validate(self)?;
            if !keys.insert(m.key()) {
                return Err(format!("duplicate registered metric {}", m.name).into());
            }
        }
        for m in &self.metrics {
            if let Source::Simulated(profile) = m.source {
                let required = self.suite.inputs().required_profiles();
                if !required.contains(&profile)
                    || required.iter().any(|name| {
                        !keys.contains(&(
                            m.dimension,
                            m.name,
                            Source::Simulated(name),
                            m.cohort,
                            m.arm,
                        ))
                    })
                {
                    return Err("incomplete profile registration".into());
                }
            }
        }
        Ok(())
    }

    pub fn provenance(&self) -> Result<Json, Error> {
        let context = object([
            ("plan_id", Json::string(self.id)),
            ("family", Json::string(self.family)),
            ("owner", Json::string(self.owner)),
            ("task", Json::string(self.task)),
            ("suite", Json::string(self.suite.name())),
            ("runner_version", Json::string(env!("CARGO_PKG_VERSION"))),
            ("simulator_version", Json::string(self.simulator)),
            ("workload_sha256", Json::string(&self.workload_sha256)),
            (
                "input_sha256",
                Json::Object(
                    self.inputs
                        .iter()
                        .map(|(k, v)| (k.to_string(), Json::string(v)))
                        .collect(),
                ),
            ),
            ("seed_set_id", Json::string(self.seed_set)),
            ("seeds", numbers(self.seeds)),
        ]);
        let plan = object([
            ("context", context.clone()),
            (
                "rows",
                Json::Array(self.metrics.iter().map(Metric::json).collect()),
            ),
        ]);
        Ok(object([
            ("context", context),
            ("plan_sha256", Json::string(digest(&plan)?)),
        ]))
    }

    pub fn series(&self, m: &Metric) -> SeriesIdentity {
        SeriesIdentity {
            unit: MilestoneUnit::Known(m.unit),
            definition_id: m.definition_id.into(),
            amendment: m.amendment.map(str::to_owned),
            rebaseline_id: m.rebaseline_id.into(),
            scenario_manifest_sha256: self.workload_sha256.clone(),
            link_profile_sha256: m.profile_sha256.clone(),
            simulator_version: if m.source.simulated() {
                self.simulator
            } else {
                "none"
            }
            .into(),
            seed_set_id: if m.source.simulated() {
                self.seed_set
            } else {
                "trials"
            }
            .into(),
            seeds: m.ids(self).to_vec(),
        }
    }
}
