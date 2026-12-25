//! ADR 0008 scorecard comparison, provenance enforcement, zero-tolerance
//! safety-invariant checks, deterministic 95% paired bootstrap CIs, floor
//! evaluation, and Markdown diff reporting.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::fs;
use std::path::Path;

use collective_runtime::{ChaCha20Rng, DeterministicRng};
use sha2::{Digest, Sha256};

use crate::json::{JsonError, JsonValue};
use crate::scorecard::{
    RatioMetricSummary, RatioPair, RatioPairU128, SCORECARD_SCHEMA_VERSION, WideRatioMetricSummary,
    nanos_to_ms, nanos_to_secs, nearest_rank_index,
};

/// Default ADR 0008 bootstrap resample count for 95% paired confidence intervals.
pub const DEFAULT_BOOTSTRAP_RESAMPLES: usize = 10_000;

/// Default pinned analysis seed for deterministic bootstrap CIs (ADR 0008).
pub const DEFAULT_BOOTSTRAP_SEED: u64 = 20_261_223;

/// Canonical ADR 0008 dimension keys in stage order.
pub const ALL_DIMENSIONS: [(&str, u64); 8] = [
    ("opening_speed", 1),
    ("durability", 2),
    ("hosting_cost", 2),
    ("edit_cost", 2),
    ("fairness", 3),
    ("attack_survival", 3),
    ("privacy", 3),
    ("ease_of_use", 4),
];

/// Mandatory link profiles that every network scenario must evaluate
/// separately under ADR 0008.
pub const REQUIRED_PROFILES: [&str; 2] = ["direct", "tor"];

/// Mandatory Stage 1 Opening Speed metrics required under every active
/// `(scenario, profile)` threshold block (ADR 0008).
pub const REQUIRED_STAGE1_OPENING_SPEED_METRICS: [&str; 4] = [
    "read_bandwidth_amplification",
    "read_success_rate",
    "ttfp_p50_ms",
    "ttfp_p95_ms",
];

/// Error returned while loading or comparing scorecard reports and thresholds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompareError {
    Io(String),
    InvalidInput(String),
    ProvenanceMismatch(Vec<String>),
}

impl CompareError {
    #[must_use]
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidInput(msg.into())
    }
}

impl fmt::Display for CompareError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(msg) | Self::InvalidInput(msg) => f.write_str(msg),
            Self::ProvenanceMismatch(mismatches) => {
                writeln!(
                    f,
                    "scorecard provenance mismatch (scenario/profile/seed changes require a standalone re-baseline PR per ADR 0008; pass --allow-rebaseline-audit only for explicit re-baseline audits):"
                )?;
                for item in mismatches {
                    writeln!(f, "  - {item}")?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for CompareError {}

/// Optimization direction for a scorecard metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricDirection {
    LowerIsBetter,
    HigherIsBetter,
}

impl MetricDirection {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LowerIsBetter => "lower_is_better",
            Self::HigherIsBetter => "higher_is_better",
        }
    }

    #[must_use]
    pub fn meets_threshold(self, value: f64, threshold: f64) -> bool {
        match self {
            Self::LowerIsBetter => value <= threshold,
            Self::HigherIsBetter => value >= threshold,
        }
    }

    #[must_use]
    pub const fn operator_symbol(self) -> &'static str {
        match self {
            Self::LowerIsBetter => "<=",
            Self::HigherIsBetter => ">=",
        }
    }
}

/// Display unit for a scorecard metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricUnit {
    Milliseconds,
    Rate,
    Ratio,
    Seconds,
    Bytes,
    Count,
}

impl MetricUnit {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Milliseconds => "ms",
            Self::Rate => "rate",
            Self::Ratio => "ratio",
            Self::Seconds => "s",
            Self::Bytes => "bytes",
            Self::Count => "count",
        }
    }

    fn parse(raw: &str, ctx: &str) -> Result<Self, CompareError> {
        match raw {
            "ms" => Ok(Self::Milliseconds),
            "rate" => Ok(Self::Rate),
            "ratio" => Ok(Self::Ratio),
            "s" => Ok(Self::Seconds),
            "bytes" => Ok(Self::Bytes),
            "count" => Ok(Self::Count),
            other => Err(CompareError::invalid(format!(
                "{ctx}: unsupported unit '{other}' (expected 'ms', 'rate', 'ratio', 's', 'bytes', or 'count')"
            ))),
        }
    }

    #[must_use]
    pub fn format_value(self, value: f64) -> String {
        match self {
            Self::Milliseconds => format!("{value:.2} ms"),
            Self::Rate => format!("{:.2}%", value * 100.0),
            Self::Ratio => format!("{value:.3}x"),
            Self::Seconds => format!("{value:.2} s"),
            Self::Bytes => format!("{value:.0} B"),
            Self::Count => format!("{value:.0}"),
        }
    }

    #[must_use]
    pub fn format_delta(self, delta: f64) -> String {
        match self {
            Self::Milliseconds => format!("{delta:+.2} ms"),
            Self::Rate => format!("{delta:+.2} pp"),
            Self::Ratio => format!("{delta:+.3}x"),
            Self::Seconds => format!("{delta:+.2} s"),
            Self::Bytes => format!("{delta:+.0} B"),
            Self::Count => format!("{delta:+.0}"),
        }
    }

    #[must_use]
    pub fn format_delta_scalar(self, delta: f64) -> String {
        match self {
            Self::Milliseconds => format!("{delta:+.2}"),
            Self::Rate => format!("{delta:+.2}"),
            Self::Ratio => format!("{delta:+.3}"),
            Self::Seconds => format!("{delta:+.2}"),
            Self::Bytes | Self::Count => format!("{delta:+.0}"),
        }
    }
}

/// Dimension activation status in `scorecard/thresholds.json` (ADR 0008).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DimensionStatus {
    Active,
    NotYetActive,
}

impl DimensionStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::NotYetActive => "not_yet_active",
        }
    }

    fn parse(raw: &str, ctx: &str) -> Result<Self, CompareError> {
        match raw {
            "active" => Ok(Self::Active),
            "not_yet_active" => Ok(Self::NotYetActive),
            other => Err(CompareError::invalid(format!(
                "{ctx}: invalid status '{other}' (expected 'active' or 'not_yet_active')"
            ))),
        }
    }
}

/// Per-dimension rollout entry in `scorecard/thresholds.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DimensionRolloutSpec {
    pub stage: u64,
    pub status: DimensionStatus,
}

/// Zero-tolerance safety invariant rules in `scorecard/thresholds.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SafetyInvariantThresholds {
    pub corrupt_accepted_count_max: u64,
    pub storage_budget_violations_max: u64,
    pub pinned_eviction_count_max: u64,
    pub require_trace_determinism: bool,
}

/// Per-`(scenario, profile, dimension, metric)` threshold configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct MetricThreshold {
    pub direction: MetricDirection,
    pub unit: MetricUnit,
    pub floor: f64,
    pub worst_seed_floor: Option<f64>,
    pub target: f64,
    pub min_practical_effect_abs: Option<f64>,
    pub min_practical_effect_rel: Option<f64>,
    pub notes: Option<String>,
}

/// Map of metric name -> [`MetricThreshold`] inside one dimension.
pub type DimensionMetricThresholds = BTreeMap<String, MetricThreshold>;

/// Map of dimension name -> [`DimensionMetricThresholds`] inside one profile.
pub type ProfileThresholds = BTreeMap<String, DimensionMetricThresholds>;

/// Map of profile name -> [`ProfileThresholds`] inside one scenario.
pub type ScenarioThresholds = BTreeMap<String, ProfileThresholds>;

/// Parsed and validated `scorecard/thresholds.json` governance document.
#[derive(Clone, Debug, PartialEq)]
pub struct ThresholdsConfig {
    pub active_stage: u64,
    pub description: Option<String>,
    pub bootstrap_resamples: usize,
    pub bootstrap_seed: u64,
    pub dimensions: BTreeMap<String, DimensionRolloutSpec>,
    pub safety_invariants: SafetyInvariantThresholds,
    pub scenarios: BTreeMap<String, ScenarioThresholds>,
}

impl ThresholdsConfig {
    /// Load, parse, and validate `scorecard/thresholds.json` from `path`.
    pub fn from_path(path: &Path) -> Result<Self, CompareError> {
        let text = fs::read_to_string(path).map_err(|err| {
            CompareError::Io(format!(
                "failed to read thresholds file '{}': {err}",
                path.display()
            ))
        })?;
        Self::parse_str(&text).map_err(|err| {
            CompareError::invalid(format!("invalid thresholds '{}': {err}", path.display()))
        })
    }

    /// Parse and validate a thresholds JSON document.
    pub fn parse_str(input: &str) -> Result<Self, CompareError> {
        let root = JsonValue::parse(input)
            .map_err(|err| CompareError::invalid(format!("JSON error: {err}")))?;
        let obj = require_object(&root, "thresholds root")?;
        reject_unknown_keys(
            obj,
            "thresholds root",
            &[
                "schema_version",
                "active_stage",
                "description",
                "bootstrap_resamples",
                "bootstrap_seed",
                "dimensions",
                "safety_invariants",
                "scenarios",
            ],
        )?;

        let version = require_u64(obj, "schema_version", "thresholds root")?;
        if version != SCORECARD_SCHEMA_VERSION {
            return Err(CompareError::invalid(format!(
                "unsupported thresholds schema_version {version} (expected {SCORECARD_SCHEMA_VERSION})"
            )));
        }

        let active_stage = require_u64(obj, "active_stage", "thresholds root")?;
        if !(1..=4).contains(&active_stage) {
            return Err(CompareError::invalid(format!(
                "active_stage must be in 1..=4, found {active_stage}"
            )));
        }

        let description = optional_str(obj, "description", "thresholds root")?.map(str::to_owned);

        let bootstrap_resamples = match optional_u64(obj, "bootstrap_resamples", "thresholds root")?
        {
            None => DEFAULT_BOOTSTRAP_RESAMPLES,
            Some(v) => {
                if !(100..=200_000).contains(&v) {
                    return Err(CompareError::invalid(format!(
                        "bootstrap_resamples ({v}) must be in 100..=200000"
                    )));
                }
                usize::try_from(v)
                    .map_err(|_| CompareError::invalid("bootstrap_resamples exceeds usize range"))?
            }
        };

        let bootstrap_seed = optional_u64(obj, "bootstrap_seed", "thresholds root")?
            .unwrap_or(DEFAULT_BOOTSTRAP_SEED);

        // Parse and validate all 8 ADR 0008 dimensions.
        let dims_obj = require_object(
            require_field(obj, "dimensions", "thresholds root")?,
            "dimensions",
        )?;
        let mut dimensions = BTreeMap::new();
        for (dim_name, expected_stage) in ALL_DIMENSIONS {
            let dctx = format!("dimensions.{dim_name}");
            let dval = dims_obj.get(dim_name).ok_or_else(|| {
                CompareError::invalid(format!(
                    "dimensions: missing canonical dimension '{dim_name}'"
                ))
            })?;
            let dobj = require_object(dval, &dctx)?;
            reject_unknown_keys(dobj, &dctx, &["stage", "status"])?;
            let stage = require_u64(dobj, "stage", &dctx)?;
            if stage != expected_stage {
                return Err(CompareError::invalid(format!(
                    "{dctx}.stage: expected ADR 0008 rollout stage {expected_stage}, found {stage}"
                )));
            }
            let status = DimensionStatus::parse(require_str(dobj, "status", &dctx)?, &dctx)?;
            let expected_status = if stage <= active_stage {
                DimensionStatus::Active
            } else {
                DimensionStatus::NotYetActive
            };
            if status != expected_status {
                return Err(CompareError::invalid(format!(
                    "{dctx}.status: expected '{}' for active_stage={active_stage}, found '{}'",
                    expected_status.as_str(),
                    status.as_str()
                )));
            }
            dimensions.insert(dim_name.to_owned(), DimensionRolloutSpec { stage, status });
        }
        if dims_obj.len() != ALL_DIMENSIONS.len() {
            for key in dims_obj.keys() {
                if !dimensions.contains_key(key) {
                    return Err(CompareError::invalid(format!(
                        "dimensions: unknown dimension '{key}'"
                    )));
                }
            }
        }

        // Parse zero-tolerance safety invariants.
        let safety_obj = require_object(
            require_field(obj, "safety_invariants", "thresholds root")?,
            "safety_invariants",
        )?;
        reject_unknown_keys(
            safety_obj,
            "safety_invariants",
            &[
                "corrupt_accepted_count_max",
                "storage_budget_violations_max",
                "pinned_eviction_count_max",
                "require_trace_determinism",
            ],
        )?;
        let corrupt_accepted_count_max = require_u64(
            safety_obj,
            "corrupt_accepted_count_max",
            "safety_invariants",
        )?;
        let storage_budget_violations_max = require_u64(
            safety_obj,
            "storage_budget_violations_max",
            "safety_invariants",
        )?;
        let pinned_eviction_count_max =
            require_u64(safety_obj, "pinned_eviction_count_max", "safety_invariants")?;
        if corrupt_accepted_count_max != 0
            || storage_budget_violations_max != 0
            || pinned_eviction_count_max != 0
        {
            return Err(CompareError::invalid(
                "ADR 0008 zero-tolerance safety invariants must keep max == 0",
            ));
        }
        let require_trace_determinism =
            optional_bool(safety_obj, "require_trace_determinism", "safety_invariants")?
                .unwrap_or(true);
        if !require_trace_determinism {
            return Err(CompareError::invalid(
                "ADR 0008 zero-tolerance safety invariants require require_trace_determinism == true",
            ));
        }
        let safety_invariants = SafetyInvariantThresholds {
            corrupt_accepted_count_max,
            storage_budget_violations_max,
            pinned_eviction_count_max,
            require_trace_determinism,
        };

        // Parse per-(scenario, profile, dimension, metric) thresholds.
        let scenarios_obj = require_object(
            require_field(obj, "scenarios", "thresholds root")?,
            "scenarios",
        )?;
        if scenarios_obj.is_empty() {
            return Err(CompareError::invalid(
                "scenarios: must declare at least one scenario threshold block",
            ));
        }

        let mut scenarios = BTreeMap::new();
        for (scenario_name, scenario_val) in scenarios_obj {
            if scenario_name.trim().is_empty() {
                return Err(CompareError::invalid(
                    "scenarios contains empty scenario name",
                ));
            }
            let sctx = format!("scenarios.{scenario_name}");
            let profiles_obj = require_object(scenario_val, &sctx)?;
            if profiles_obj.is_empty() {
                return Err(CompareError::invalid(format!(
                    "{sctx}: must declare at least one link profile"
                )));
            }
            let mut profiles_map = BTreeMap::new();
            for (profile_name, profile_val) in profiles_obj {
                let pctx = format!("{sctx}.{profile_name}");
                let dims_for_profile = require_object(profile_val, &pctx)?;
                let mut dim_map = BTreeMap::new();
                for (dim_name, dim_val) in dims_for_profile {
                    let Some(rollout) = dimensions.get(dim_name) else {
                        return Err(CompareError::invalid(format!(
                            "{pctx}: unknown dimension '{dim_name}'"
                        )));
                    };
                    if rollout.status != DimensionStatus::Active {
                        return Err(CompareError::invalid(format!(
                            "{pctx}.{dim_name}: thresholds declared for inactive dimension (active_stage={active_stage})"
                        )));
                    }
                    let dctx = format!("{pctx}.{dim_name}");
                    let metrics_obj = require_object(dim_val, &dctx)?;
                    if metrics_obj.is_empty() {
                        return Err(CompareError::invalid(format!(
                            "{dctx}: must declare at least one metric threshold"
                        )));
                    }
                    let mut metric_map = BTreeMap::new();
                    for (metric_name, metric_val) in metrics_obj {
                        let mctx = format!("{dctx}.{metric_name}");
                        let threshold = parse_metric_threshold(metric_name, metric_val, &mctx)?;
                        metric_map.insert(metric_name.clone(), threshold);
                    }
                    dim_map.insert(dim_name.clone(), metric_map);
                }
                profiles_map.insert(profile_name.clone(), dim_map);
            }
            scenarios.insert(scenario_name.clone(), profiles_map);
        }

        let config = Self {
            active_stage,
            description,
            bootstrap_resamples,
            bootstrap_seed,
            dimensions,
            safety_invariants,
            scenarios,
        };
        config.validate_coverage()?;
        Ok(config)
    }

    /// Verify that zero-tolerance safety invariants cannot be weakened and that
    /// every declared scenario covers both required link profiles (`direct` and
    /// `tor`), every active rollout dimension, and all required Stage 1 Opening
    /// Speed metrics (including `read_success_rate` with a worst-seed floor)
    /// per ADR 0008.
    pub fn validate_coverage(&self) -> Result<(), CompareError> {
        if self.safety_invariants.corrupt_accepted_count_max != 0
            || self.safety_invariants.storage_budget_violations_max != 0
            || self.safety_invariants.pinned_eviction_count_max != 0
        {
            return Err(CompareError::invalid(
                "ADR 0008 zero-tolerance safety invariants must keep max == 0",
            ));
        }
        if !self.safety_invariants.require_trace_determinism {
            return Err(CompareError::invalid(
                "ADR 0008 zero-tolerance safety invariants require require_trace_determinism == true",
            ));
        }

        if self.scenarios.is_empty() {
            return Err(CompareError::invalid(
                "scenarios: must declare at least one scenario threshold block",
            ));
        }

        let active_dimensions: Vec<&str> = ALL_DIMENSIONS
            .iter()
            .filter_map(|(name, _)| {
                self.dimensions
                    .get(*name)
                    .filter(|d| d.status == DimensionStatus::Active)
                    .map(|_| *name)
            })
            .collect();

        for (scenario_name, profiles) in &self.scenarios {
            let sctx = format!("scenarios.{scenario_name}");
            for required_profile in REQUIRED_PROFILES {
                if !profiles.contains_key(required_profile) {
                    return Err(CompareError::invalid(format!(
                        "{sctx}: missing required ADR 0008 link profile '{required_profile}'"
                    )));
                }
            }

            for (profile_name, dims) in profiles {
                let pctx = format!("{sctx}.{profile_name}");
                if dims.is_empty() {
                    return Err(CompareError::invalid(format!(
                        "{pctx}: profile threshold block must not be empty"
                    )));
                }

                for (dim_name, metrics) in dims {
                    let Some(rollout) = self.dimensions.get(dim_name) else {
                        return Err(CompareError::invalid(format!(
                            "{pctx}: unknown dimension '{dim_name}'"
                        )));
                    };
                    if rollout.status != DimensionStatus::Active {
                        return Err(CompareError::invalid(format!(
                            "{pctx}.{dim_name}: thresholds declared for inactive dimension (active_stage={})",
                            self.active_stage
                        )));
                    }
                    if metrics.is_empty() {
                        return Err(CompareError::invalid(format!(
                            "{pctx}.{dim_name}: must declare at least one metric threshold"
                        )));
                    }
                }

                for &active_dim in &active_dimensions {
                    let Some(metrics) = dims.get(active_dim) else {
                        return Err(CompareError::invalid(format!(
                            "{pctx}: missing active dimension '{active_dim}' (active_stage={})",
                            self.active_stage
                        )));
                    };
                    if active_dim == "opening_speed" {
                        for required_metric in REQUIRED_STAGE1_OPENING_SPEED_METRICS {
                            let Some(threshold) = metrics.get(required_metric) else {
                                return Err(CompareError::invalid(format!(
                                    "{pctx}.opening_speed: missing required Stage 1 metric '{required_metric}'"
                                )));
                            };
                            if required_metric == "read_success_rate"
                                && threshold.worst_seed_floor.is_none()
                            {
                                return Err(CompareError::invalid(format!(
                                    "{pctx}.opening_speed.read_success_rate: must declare 'worst_seed_floor' per ADR 0008"
                                )));
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

fn parse_metric_threshold(
    metric_name: &str,
    val: &JsonValue,
    ctx: &str,
) -> Result<MetricThreshold, CompareError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "direction",
            "unit",
            "floor",
            "worst_seed_floor",
            "target",
            "min_practical_effect_abs",
            "min_practical_effect_rel",
            "notes",
        ],
    )?;

    let direction = match require_str(obj, "direction", ctx)? {
        "lower_is_better" => MetricDirection::LowerIsBetter,
        "higher_is_better" => MetricDirection::HigherIsBetter,
        other => {
            return Err(CompareError::invalid(format!(
                "{ctx}.direction: invalid value '{other}' (expected 'lower_is_better' or 'higher_is_better')"
            )));
        }
    };
    let unit = MetricUnit::parse(require_str(obj, "unit", ctx)?, &format!("{ctx}.unit"))?;
    let floor = require_finite_f64(obj, "floor", ctx)?;
    let worst_seed_floor = optional_finite_f64(obj, "worst_seed_floor", ctx)?;
    let target = require_finite_f64(obj, "target", ctx)?;
    let min_practical_effect_abs = optional_finite_f64(obj, "min_practical_effect_abs", ctx)?;
    let min_practical_effect_rel = optional_finite_f64(obj, "min_practical_effect_rel", ctx)?;
    let notes = optional_str(obj, "notes", ctx)?.map(str::to_owned);

    if matches!(metric_name, "read_success_rate" | "data_loss_fraction")
        && worst_seed_floor.is_none()
    {
        return Err(CompareError::invalid(format!(
            "{ctx}: reliability metric '{metric_name}' must declare 'worst_seed_floor' per ADR 0008"
        )));
    }

    match direction {
        MetricDirection::LowerIsBetter => {
            if target > floor {
                return Err(CompareError::invalid(format!(
                    "{ctx}: lower_is_better target ({target}) must be <= floor ({floor})"
                )));
            }
            if let Some(ws) = worst_seed_floor
                && ws < floor
            {
                return Err(CompareError::invalid(format!(
                    "{ctx}: lower_is_better worst_seed_floor ({ws}) must be >= floor ({floor})"
                )));
            }
        }
        MetricDirection::HigherIsBetter => {
            if target < floor {
                return Err(CompareError::invalid(format!(
                    "{ctx}: higher_is_better target ({target}) must be >= floor ({floor})"
                )));
            }
            if let Some(ws) = worst_seed_floor
                && ws > floor
            {
                return Err(CompareError::invalid(format!(
                    "{ctx}: higher_is_better worst_seed_floor ({ws}) must be <= floor ({floor})"
                )));
            }
        }
    }

    if unit == MetricUnit::Rate {
        for (label, v) in [("floor", floor), ("target", target)] {
            if !(0.0..=1.0).contains(&v) {
                return Err(CompareError::invalid(format!(
                    "{ctx}.{label}: rate value {v} must be in [0.0, 1.0]"
                )));
            }
        }
        if let Some(ws) = worst_seed_floor
            && !(0.0..=1.0).contains(&ws)
        {
            return Err(CompareError::invalid(format!(
                "{ctx}.worst_seed_floor: rate value {ws} must be in [0.0, 1.0]"
            )));
        }
    }

    if let Some(abs) = min_practical_effect_abs
        && abs < 0.0
    {
        return Err(CompareError::invalid(format!(
            "{ctx}.min_practical_effect_abs must be >= 0"
        )));
    }
    if let Some(rel) = min_practical_effect_rel
        && rel < 0.0
    {
        return Err(CompareError::invalid(format!(
            "{ctx}.min_practical_effect_rel must be >= 0"
        )));
    }

    Ok(MetricThreshold {
        direction,
        unit,
        floor,
        worst_seed_floor,
        target,
        min_practical_effect_abs,
        min_practical_effect_rel,
        notes,
    })
}

// ---------------------------------------------------------------------------
// Parsed canonical JSON scorecard report (baseline or candidate)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedProvenance {
    pub simulator_version: String,
    pub suite: String,
    pub scenario_manifest_sha256: String,
    pub link_profile_sha256: String,
    pub scenario_manifests_sha256: Option<BTreeMap<String, String>>,
    pub link_profiles_sha256: Option<BTreeMap<String, String>>,
    pub seed_set_id: String,
    pub seeds: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedInvariantCounter {
    pub total: u64,
    pub max: u64,
    pub per_seed: Vec<u64>,
}

impl ParsedInvariantCounter {
    #[must_use]
    pub fn effective_total(&self) -> u64 {
        let sum = self
            .per_seed
            .iter()
            .copied()
            .fold(0u64, u64::saturating_add);
        self.total.max(sum)
    }

    #[must_use]
    pub fn effective_max(&self) -> u64 {
        let peak = self.per_seed.iter().copied().max().unwrap_or(0);
        self.max.max(peak)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedDuplicateSeedCheck {
    pub all_passed: bool,
    pub per_seed: BTreeMap<u64, bool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedSafetyInvariants {
    pub all_passed: bool,
    pub corrupt_accepted_count: ParsedInvariantCounter,
    pub storage_budget_violations: ParsedInvariantCounter,
    pub pinned_eviction_count: ParsedInvariantCounter,
    pub duplicate_seed_trace_check: Option<ParsedDuplicateSeedCheck>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ParsedMetricData {
    pub median: Option<f64>,
    pub p25: Option<f64>,
    pub p75: Option<f64>,
    pub worst: Option<f64>,
    pub censored: bool,
    pub unmeasurable: bool,
    pub per_seed: Vec<Option<f64>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ParsedDimension {
    pub status: DimensionStatus,
    pub metrics: BTreeMap<String, ParsedMetricData>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ParsedProfileEntry {
    pub trace_fingerprints: BTreeMap<u64, String>,
    pub safety_invariants: ParsedSafetyInvariants,
    pub dimensions: BTreeMap<String, ParsedDimension>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ParsedScorecardReport {
    pub provenance: ParsedProvenance,
    pub scenarios: BTreeMap<String, BTreeMap<String, ParsedProfileEntry>>,
}

impl ParsedScorecardReport {
    /// Load, parse, and validate a canonical JSON scorecard report from `path`.
    pub fn from_path(path: &Path, label: &str) -> Result<Self, CompareError> {
        let text = fs::read_to_string(path).map_err(|err| {
            CompareError::Io(format!(
                "failed to read {label} scorecard '{}': {err}",
                path.display()
            ))
        })?;
        Self::parse_str(&text).map_err(|err| {
            CompareError::invalid(format!(
                "invalid {label} scorecard '{}': {err}",
                path.display()
            ))
        })
    }

    /// Parse and validate a canonical JSON scorecard report document.
    pub fn parse_str(input: &str) -> Result<Self, CompareError> {
        let root = JsonValue::parse(input)
            .map_err(|err| CompareError::invalid(format!("JSON error: {err}")))?;
        let obj = require_object(&root, "scorecard root")?;

        let version = require_u64(obj, "schema_version", "scorecard root")?;
        if version != SCORECARD_SCHEMA_VERSION {
            return Err(CompareError::invalid(format!(
                "unsupported scorecard schema_version {version} (expected {SCORECARD_SCHEMA_VERSION})"
            )));
        }

        let prov_obj = require_object(
            require_field(obj, "provenance", "scorecard root")?,
            "provenance",
        )?;
        let provenance = parse_provenance(prov_obj)?;
        let seed_count = provenance.seeds.len();

        let scenarios_obj = require_object(
            require_field(obj, "scenarios", "scorecard root")?,
            "scenarios",
        )?;
        let mut scenarios = BTreeMap::new();
        for (scenario_name, scenario_val) in scenarios_obj {
            let sctx = format!("scenarios.{scenario_name}");
            let profiles_obj = require_object(scenario_val, &sctx)?;
            let mut profiles = BTreeMap::new();
            for (profile_name, profile_val) in profiles_obj {
                let pctx = format!("{sctx}.{profile_name}");
                let entry = parse_profile_entry(profile_val, &provenance.seeds, seed_count, &pctx)?;
                profiles.insert(profile_name.clone(), entry);
            }
            scenarios.insert(scenario_name.clone(), profiles);
        }

        Ok(Self {
            provenance,
            scenarios,
        })
    }
}

fn parse_provenance(obj: &BTreeMap<String, JsonValue>) -> Result<ParsedProvenance, CompareError> {
    let ctx = "provenance";
    let simulator_version = require_non_empty_str(obj, "simulator_version", ctx)?.to_owned();
    let suite = require_non_empty_str(obj, "suite", ctx)?.to_owned();
    let scenario_manifest_sha256 = require_sha256_hex(obj, "scenario_manifest_sha256", ctx)?;
    let link_profile_sha256 = require_sha256_hex(obj, "link_profile_sha256", ctx)?;
    let scenario_manifests_sha256 = optional_sha256_map(obj, "scenario_manifests_sha256", ctx)?;
    let link_profiles_sha256 = optional_sha256_map(obj, "link_profiles_sha256", ctx)?;
    let seed_set_id = require_non_empty_str(obj, "seed_set_id", ctx)?.to_owned();

    let seeds_arr = require_array(require_field(obj, "seeds", ctx)?, "provenance.seeds")?;
    if seeds_arr.is_empty() {
        return Err(CompareError::invalid("provenance.seeds must not be empty"));
    }
    let mut seeds = Vec::with_capacity(seeds_arr.len());
    let mut seen = BTreeSet::new();
    for (idx, item) in seeds_arr.iter().enumerate() {
        let seed = item.as_u64().ok_or_else(|| {
            CompareError::invalid(format!(
                "provenance.seeds[{idx}]: expected u64, found {}",
                item.type_name()
            ))
        })?;
        if !seen.insert(seed) {
            return Err(CompareError::invalid(format!(
                "provenance.seeds[{idx}]: duplicate seed {seed}"
            )));
        }
        seeds.push(seed);
    }

    Ok(ParsedProvenance {
        simulator_version,
        suite,
        scenario_manifest_sha256,
        link_profile_sha256,
        scenario_manifests_sha256,
        link_profiles_sha256,
        seed_set_id,
        seeds,
    })
}

fn parse_profile_entry(
    val: &JsonValue,
    seeds: &[u64],
    seed_count: usize,
    ctx: &str,
) -> Result<ParsedProfileEntry, CompareError> {
    let obj = require_object(val, ctx)?;

    // Parse and validate trace_fingerprints against provenance.seeds.
    let fp_obj = require_object(
        require_field(obj, "trace_fingerprints", ctx)?,
        &format!("{ctx}.trace_fingerprints"),
    )?;
    let mut trace_fingerprints = BTreeMap::new();
    for (seed_str, fp_val) in fp_obj {
        let seed = seed_str.parse::<u64>().map_err(|_| {
            CompareError::invalid(format!(
                "{ctx}.trace_fingerprints: invalid u64 seed key '{seed_str}'"
            ))
        })?;
        let fp = fp_val.as_str().ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}.trace_fingerprints.{seed_str}: expected hex string"
            ))
        })?;
        if !is_sha256_hex(fp) {
            return Err(CompareError::invalid(format!(
                "{ctx}.trace_fingerprints.{seed_str}: expected 64-character lowercase hex digest"
            )));
        }
        trace_fingerprints.insert(seed, fp.to_owned());
    }
    for &seed in seeds {
        if !trace_fingerprints.contains_key(&seed) {
            return Err(CompareError::invalid(format!(
                "{ctx}.trace_fingerprints: missing trace fingerprint for seed {seed}"
            )));
        }
    }

    // Parse safety_invariants.
    let safety_obj = require_object(
        require_field(obj, "safety_invariants", ctx)?,
        &format!("{ctx}.safety_invariants"),
    )?;
    let sctx = format!("{ctx}.safety_invariants");
    let all_passed = require_bool(safety_obj, "all_passed", &sctx)?;
    let corrupt_accepted_count = parse_invariant_counter(
        require_field(safety_obj, "corrupt_accepted_count", &sctx)?,
        seed_count,
        &format!("{sctx}.corrupt_accepted_count"),
    )?;
    let storage_budget_violations = parse_invariant_counter(
        require_field(safety_obj, "storage_budget_violations", &sctx)?,
        seed_count,
        &format!("{sctx}.storage_budget_violations"),
    )?;
    let pinned_eviction_count = parse_invariant_counter(
        require_field(safety_obj, "pinned_eviction_count", &sctx)?,
        seed_count,
        &format!("{sctx}.pinned_eviction_count"),
    )?;
    let duplicate_seed_trace_check = match safety_obj.get("duplicate_seed_trace_check") {
        None | Some(JsonValue::Null) => None,
        Some(chk_val) => {
            let cctx = format!("{sctx}.duplicate_seed_trace_check");
            let cobj = require_object(chk_val, &cctx)?;
            reject_unknown_keys(cobj, &cctx, &["all_passed", "per_seed"])?;
            let all_passed = require_bool(cobj, "all_passed", &cctx)?;
            let per_seed_obj = require_object(
                require_field(cobj, "per_seed", &cctx)?,
                &format!("{cctx}.per_seed"),
            )?;
            let mut per_seed = BTreeMap::new();
            for (seed_str, passed_val) in per_seed_obj {
                let seed = seed_str.parse::<u64>().map_err(|_| {
                    CompareError::invalid(format!(
                        "{cctx}.per_seed: invalid u64 seed key '{seed_str}'"
                    ))
                })?;
                let passed = passed_val.as_bool().ok_or_else(|| {
                    CompareError::invalid(format!(
                        "{cctx}.per_seed.{seed_str}: expected boolean, found {}",
                        passed_val.type_name()
                    ))
                })?;
                per_seed.insert(seed, passed);
            }
            Some(ParsedDuplicateSeedCheck {
                all_passed,
                per_seed,
            })
        }
    };
    let safety_invariants = ParsedSafetyInvariants {
        all_passed,
        corrupt_accepted_count,
        storage_budget_violations,
        pinned_eviction_count,
        duplicate_seed_trace_check,
    };

    // Parse dimensions.
    let dims_obj = require_object(
        require_field(obj, "dimensions", ctx)?,
        &format!("{ctx}.dimensions"),
    )?;
    let mut dimensions = BTreeMap::new();
    for (dim_name, dim_val) in dims_obj {
        let dctx = format!("{ctx}.dimensions.{dim_name}");
        let dobj = require_object(dim_val, &dctx)?;
        let status = DimensionStatus::parse(require_str(dobj, "status", &dctx)?, &dctx)?;
        let mut metrics = BTreeMap::new();
        if status == DimensionStatus::Active
            && let Some(mval) = dobj.get("metrics")
            && !mval.is_null()
        {
            let mobj = require_object(mval, &format!("{dctx}.metrics"))?;
            for (metric_name, metric_val) in mobj {
                let mctx = format!("{dctx}.metrics.{metric_name}");
                let parsed = parse_metric_data(metric_name, metric_val, seed_count, &mctx)?;
                metrics.insert(metric_name.clone(), parsed);
            }
        }
        dimensions.insert(dim_name.clone(), ParsedDimension { status, metrics });
    }

    Ok(ParsedProfileEntry {
        trace_fingerprints,
        safety_invariants,
        dimensions,
    })
}

fn parse_invariant_counter(
    val: &JsonValue,
    seed_count: usize,
    ctx: &str,
) -> Result<ParsedInvariantCounter, CompareError> {
    let obj = require_object(val, ctx)?;
    let total = require_u64(obj, "total", ctx)?;
    let max = require_u64(obj, "max", ctx)?;
    let arr = require_array(
        require_field(obj, "per_seed", ctx)?,
        &format!("{ctx}.per_seed"),
    )?;
    if arr.len() != seed_count {
        return Err(CompareError::invalid(format!(
            "{ctx}.per_seed: length {} does not match provenance seed count {seed_count}",
            arr.len()
        )));
    }
    let mut per_seed = Vec::with_capacity(seed_count);
    for (idx, item) in arr.iter().enumerate() {
        let v = item.as_u64().ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}.per_seed[{idx}]: expected u64, found {}",
                item.type_name()
            ))
        })?;
        per_seed.push(v);
    }
    Ok(ParsedInvariantCounter {
        total,
        max,
        per_seed,
    })
}

fn parse_metric_data(
    metric_name: &str,
    val: &JsonValue,
    seed_count: usize,
    ctx: &str,
) -> Result<ParsedMetricData, CompareError> {
    let obj = require_object(val, ctx)?;
    let recorded_median = optional_finite_f64(obj, "median", ctx)?;
    let recorded_p25 = optional_finite_f64(obj, "p25", ctx)?;
    let recorded_p75 = optional_finite_f64(obj, "p75", ctx)?;
    let recorded_worst = optional_finite_f64(obj, "worst", ctx)?;
    let censored = optional_bool(obj, "censored", ctx)?.unwrap_or(false);
    let recorded_unmeasurable = optional_bool(obj, "unmeasurable", ctx)?;

    let (per_seed, expected_median, expected_p25, expected_p75, expected_worst) = if let Some(
        ns_val,
    ) =
        obj.get("per_seed_ns")
    {
        let arr = require_array(ns_val, &format!("{ctx}.per_seed_ns"))?;
        if arr.len() != seed_count {
            return Err(CompareError::invalid(format!(
                "{ctx}.per_seed_ns: length {} does not match provenance seed count {seed_count}",
                arr.len()
            )));
        }
        let mut raw_ns = Vec::with_capacity(seed_count);
        for (idx, item) in arr.iter().enumerate() {
            if item.is_null() {
                raw_ns.push(None);
            } else {
                let ns = item.as_u64().ok_or_else(|| {
                    CompareError::invalid(format!(
                        "{ctx}.per_seed_ns[{idx}]: expected u64 or null, found {}",
                        item.type_name()
                    ))
                })?;
                raw_ns.push(Some(ns));
            }
        }
        let mut sorted = raw_ns.clone();
        sorted.sort_by(|a, b| match (a, b) {
            (Some(x), Some(y)) => x.cmp(y),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        });
        let exp_p25_ns = sorted[nearest_rank_index(seed_count, 25)];
        let exp_med_ns = sorted[nearest_rank_index(seed_count, 50)];
        let exp_p75_ns = sorted[nearest_rank_index(seed_count, 75)];
        let exp_worst_ns = sorted[seed_count - 1];
        if obj.contains_key("p25_ns") {
            let rec_p25_ns = optional_u64(obj, "p25_ns", ctx)?;
            if exp_p25_ns != rec_p25_ns {
                return Err(CompareError::invalid(format!(
                    "{ctx}.p25_ns ({rec_p25_ns:?}) disagrees with per_seed_ns p25 ({exp_p25_ns:?})"
                )));
            }
        }
        if obj.contains_key("median_ns") {
            let rec_med_ns = optional_u64(obj, "median_ns", ctx)?;
            if exp_med_ns != rec_med_ns {
                return Err(CompareError::invalid(format!(
                    "{ctx}.median_ns ({rec_med_ns:?}) disagrees with per_seed_ns median ({exp_med_ns:?})"
                )));
            }
        }
        if obj.contains_key("p75_ns") {
            let rec_p75_ns = optional_u64(obj, "p75_ns", ctx)?;
            if exp_p75_ns != rec_p75_ns {
                return Err(CompareError::invalid(format!(
                    "{ctx}.p75_ns ({rec_p75_ns:?}) disagrees with per_seed_ns p75 ({exp_p75_ns:?})"
                )));
            }
        }
        if obj.contains_key("worst_ns") {
            let rec_worst_ns = optional_u64(obj, "worst_ns", ctx)?;
            if exp_worst_ns != rec_worst_ns {
                return Err(CompareError::invalid(format!(
                    "{ctx}.worst_ns ({rec_worst_ns:?}) disagrees with per_seed_ns worst ({exp_worst_ns:?})"
                )));
            }
        }
        let convert_ns: fn(u64) -> f64 = if metric_name.ends_with("_s") {
            nanos_to_secs
        } else {
            nanos_to_ms
        };
        let per_seed_display: Vec<Option<f64>> =
            raw_ns.into_iter().map(|v| v.map(convert_ns)).collect();
        (
            per_seed_display,
            exp_med_ns.map(convert_ns),
            exp_p25_ns.map(convert_ns),
            exp_p75_ns.map(convert_ns),
            exp_worst_ns.map(convert_ns),
        )
    } else if let Some(pair_val) = obj.get("per_seed_byte_ns") {
        let arr = require_array(pair_val, &format!("{ctx}.per_seed_byte_ns"))?;
        if arr.len() != seed_count {
            return Err(CompareError::invalid(format!(
                "{ctx}.per_seed_byte_ns: length {} does not match provenance seed count {seed_count}",
                arr.len()
            )));
        }
        let mut pairs = Vec::with_capacity(seed_count);
        for (idx, item) in arr.iter().enumerate() {
            let pair = require_array(item, &format!("{ctx}.per_seed_byte_ns[{idx}]"))?;
            if pair.len() != 2 {
                return Err(CompareError::invalid(format!(
                    "{ctx}.per_seed_byte_ns[{idx}]: expected [numerator, denominator] pair"
                )));
            }
            let num = pair[0].as_u128().ok_or_else(|| {
                CompareError::invalid(format!("{ctx}.per_seed_byte_ns[{idx}][0]: expected u128"))
            })?;
            let den = pair[1].as_u128().ok_or_else(|| {
                CompareError::invalid(format!("{ctx}.per_seed_byte_ns[{idx}][1]: expected u128"))
            })?;
            pairs.push(RatioPairU128::new(num, den));
        }
        let summary = WideRatioMetricSummary::lower_is_better(pairs.clone());
        let per_seed_f: Vec<Option<f64>> = pairs.into_iter().map(RatioPairU128::as_f64).collect();
        (
            per_seed_f,
            summary.median,
            summary.p25,
            summary.p75,
            summary.worst,
        )
    } else if let Some(pair_val) = obj
        .get("per_seed_counts")
        .or_else(|| obj.get("per_seed_bytes"))
    {
        let field = if obj.contains_key("per_seed_counts") {
            "per_seed_counts"
        } else {
            "per_seed_bytes"
        };
        let arr = require_array(pair_val, &format!("{ctx}.{field}"))?;
        if arr.len() != seed_count {
            return Err(CompareError::invalid(format!(
                "{ctx}.{field}: length {} does not match provenance seed count {seed_count}",
                arr.len()
            )));
        }
        let mut pairs = Vec::with_capacity(seed_count);
        for (idx, item) in arr.iter().enumerate() {
            let pair = require_array(item, &format!("{ctx}.{field}[{idx}]"))?;
            if pair.len() != 2 {
                return Err(CompareError::invalid(format!(
                    "{ctx}.{field}[{idx}]: expected [numerator, denominator] pair"
                )));
            }
            let num = pair[0].as_u64().ok_or_else(|| {
                CompareError::invalid(format!("{ctx}.{field}[{idx}][0]: expected u64"))
            })?;
            let den = pair[1].as_u64().ok_or_else(|| {
                CompareError::invalid(format!("{ctx}.{field}[{idx}][1]: expected u64"))
            })?;
            pairs.push(RatioPair::new(num, den));
        }
        let summary = if metric_name == "read_success_rate" || metric_name == "local_hit_rate" {
            RatioMetricSummary::higher_is_better(pairs.clone())
        } else {
            RatioMetricSummary::lower_is_better(pairs.clone())
        };
        let per_seed_f: Vec<Option<f64>> = pairs.into_iter().map(RatioPair::as_f64).collect();
        (
            per_seed_f,
            summary.median,
            summary.p25,
            summary.p75,
            summary.worst,
        )
    } else {
        return Err(CompareError::invalid(format!(
            "{ctx}: metric is missing per-seed raw values ('per_seed_ns', 'per_seed_counts', or 'per_seed_bytes')"
        )));
    };

    // Validate recorded display fields against the recomputed raw summaries,
    // then retain the recomputed raw summaries as the authoritative values for
    // floor and target evaluation.
    assert_optional_float_close(recorded_median, expected_median, &format!("{ctx}.median"))?;
    if obj.contains_key("p25") {
        assert_optional_float_close(recorded_p25, expected_p25, &format!("{ctx}.p25"))?;
    }
    if obj.contains_key("p75") {
        assert_optional_float_close(recorded_p75, expected_p75, &format!("{ctx}.p75"))?;
    }
    assert_optional_float_close(recorded_worst, expected_worst, &format!("{ctx}.worst"))?;

    let unmeasurable = recorded_unmeasurable.unwrap_or(false) || expected_median.is_none();

    Ok(ParsedMetricData {
        median: expected_median,
        p25: expected_p25,
        p75: expected_p75,
        worst: expected_worst,
        censored,
        unmeasurable,
        per_seed,
    })
}

fn assert_optional_float_close(
    recorded: Option<f64>,
    expected: Option<f64>,
    ctx: &str,
) -> Result<(), CompareError> {
    match (recorded, expected) {
        (None, None) => Ok(()),
        (Some(a), Some(b)) if (a - b).abs() <= 1e-6 * (1.0 + b.abs()) => Ok(()),
        (rec, exp) => Err(CompareError::invalid(format!(
            "{ctx}: recorded value ({rec:?}) disagrees with per-seed raw values ({exp:?})"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Comparison evaluation, paired bootstrap CI, and Markdown/JSON rendering
// ---------------------------------------------------------------------------

/// ADR 0008 scorecard comparison status enum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricStatus {
    TargetMet,
    Pass,
    FloorFail,
    InvariantFail,
    NotYetActive,
}

impl MetricStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TargetMet => "TARGET_MET",
            Self::Pass => "PASS",
            Self::FloorFail => "FLOOR_FAIL",
            Self::InvariantFail => "INVARIANT_FAIL",
            Self::NotYetActive => "NOT_YET_ACTIVE",
        }
    }
}

/// Paired per-seed delta summary with deterministic 95% bootstrap CI.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PairedDeltaSummary {
    pub median_delta: f64,
    pub ci95_low: f64,
    pub ci95_high: f64,
}

/// Evaluated comparison row for one active `(scenario, profile, dimension, metric)`.
#[derive(Clone, Debug, PartialEq)]
pub struct MetricComparisonRow {
    pub scenario: String,
    pub profile: String,
    pub dimension: String,
    pub metric: String,
    pub direction: MetricDirection,
    pub unit: MetricUnit,
    pub baseline_median: Option<f64>,
    pub candidate_median: Option<f64>,
    pub candidate_worst: Option<f64>,
    pub candidate_censored: bool,
    pub paired_delta: Option<PairedDeltaSummary>,
    pub floor: f64,
    pub worst_seed_floor: Option<f64>,
    pub target: f64,
    pub seeds_breaching_floor: usize,
    pub total_seeds: usize,
    pub seed_breach_warning: bool,
    pub failure_reason: Option<String>,
    pub status: MetricStatus,
}

/// Evaluated safety-invariant summary for one `(scenario, profile)` in candidate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileInvariantCheck {
    pub scenario: String,
    pub profile: String,
    pub corrupt_accepted_total: u64,
    pub storage_budget_violations_total: u64,
    pub pinned_eviction_total: u64,
    pub duplicate_seed_check_passed: Option<bool>,
    pub trace_fingerprints_changed_from_baseline: usize,
    pub total_seeds: usize,
    pub failure_reasons: Vec<String>,
    pub status: MetricStatus,
}

/// Inactive rollout dimension recorded in [`ComparisonReport`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InactiveDimensionEntry {
    pub dimension: String,
    pub stage: u64,
    pub status: MetricStatus,
}

/// Complete ADR 0008 comparison outcome.
#[derive(Clone, Debug, PartialEq)]
pub struct ComparisonReport {
    pub active_stage: u64,
    pub suite: String,
    pub seed_set_id: String,
    pub seeds: Vec<u64>,
    pub simulator_version: String,
    pub baseline_scenario_sha256: String,
    pub baseline_profile_sha256: String,
    pub candidate_scenario_sha256: String,
    pub candidate_profile_sha256: String,
    pub provenance_mismatches: Vec<String>,
    pub rebaseline_audit_mode: bool,
    pub metric_rows: Vec<MetricComparisonRow>,
    pub invariant_checks: Vec<ProfileInvariantCheck>,
    pub inactive_dimensions: Vec<InactiveDimensionEntry>,
    pub passed: bool,
}

/// Options governing [`compare_scorecards`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompareOptions {
    pub allow_rebaseline_audit: bool,
}

/// Compare `baseline` and `candidate` scorecard reports against `thresholds`
/// according to ADR 0008's provenance, zero-tolerance invariant, paired-seed,
/// and per-profile floor rules.
pub fn compare_scorecards(
    baseline: &ParsedScorecardReport,
    candidate: &ParsedScorecardReport,
    thresholds: &ThresholdsConfig,
    options: CompareOptions,
) -> Result<ComparisonReport, CompareError> {
    thresholds.validate_coverage()?;

    let provenance_mismatches =
        collect_provenance_mismatches(&baseline.provenance, &candidate.provenance);
    if !provenance_mismatches.is_empty() && !options.allow_rebaseline_audit {
        return Err(CompareError::ProvenanceMismatch(provenance_mismatches));
    }

    validate_scenario_and_profile_coverage(baseline, candidate, thresholds)?;

    let seeds_paired = baseline.provenance.seeds == candidate.provenance.seeds;
    let total_seeds = candidate.provenance.seeds.len();
    let inactive_dimensions: Vec<InactiveDimensionEntry> = ALL_DIMENSIONS
        .iter()
        .filter(|(name, _)| {
            thresholds
                .dimensions
                .get(*name)
                .is_some_and(|d| d.status == DimensionStatus::NotYetActive)
        })
        .map(|(name, stage)| InactiveDimensionEntry {
            dimension: (*name).to_owned(),
            stage: *stage,
            status: MetricStatus::NotYetActive,
        })
        .collect();

    let mut metric_rows = Vec::new();
    let mut invariant_checks = Vec::new();

    for (scenario_name, threshold_profiles) in &thresholds.scenarios {
        let base_profiles = baseline.scenarios.get(scenario_name).ok_or_else(|| {
            CompareError::invalid(format!(
                "baseline scorecard is missing scenario '{scenario_name}' declared in thresholds"
            ))
        })?;
        let cand_profiles = candidate.scenarios.get(scenario_name).ok_or_else(|| {
            CompareError::invalid(format!(
                "candidate scorecard is missing scenario '{scenario_name}' declared in thresholds"
            ))
        })?;

        for (profile_name, threshold_dims) in threshold_profiles {
            let base_entry = base_profiles.get(profile_name).ok_or_else(|| {
                CompareError::invalid(format!(
                    "baseline scorecard scenario '{scenario_name}' is missing profile '{profile_name}' declared in thresholds"
                ))
            })?;
            let cand_entry = cand_profiles.get(profile_name).ok_or_else(|| {
                CompareError::invalid(format!(
                    "candidate scorecard scenario '{scenario_name}' is missing profile '{profile_name}' declared in thresholds"
                ))
            })?;

            // Verify inactive dimensions are explicitly marked `not_yet_active`
            // on candidate (ADR 0008 stable schema rule).
            for inactive in &inactive_dimensions {
                let dim = cand_entry
                    .dimensions
                    .get(&inactive.dimension)
                    .ok_or_else(|| {
                        CompareError::invalid(format!(
                            "candidate scenario '{scenario_name}' profile '{profile_name}' is missing inactive dimension '{}'",
                            inactive.dimension
                        ))
                    })?;
                if dim.status != DimensionStatus::NotYetActive {
                    return Err(CompareError::invalid(format!(
                        "candidate scenario '{scenario_name}' profile '{profile_name}' dimension '{}' must be 'not_yet_active' at active_stage={}",
                        inactive.dimension, thresholds.active_stage
                    )));
                }
            }

            // Evaluate zero-tolerance safety invariants on 100% of candidate seeds.
            let inv_check = evaluate_safety_invariants(
                scenario_name,
                profile_name,
                base_entry,
                cand_entry,
                &candidate.provenance.seeds,
                thresholds.safety_invariants,
            );
            invariant_checks.push(inv_check);

            // Evaluate every active metric threshold under this (scenario, profile).
            for (dim_name, threshold_metrics) in threshold_dims {
                let base_dim = base_entry.dimensions.get(dim_name).ok_or_else(|| {
                    CompareError::invalid(format!(
                        "baseline scenario '{scenario_name}' profile '{profile_name}' is missing dimension '{dim_name}'"
                    ))
                })?;
                let cand_dim = cand_entry.dimensions.get(dim_name).ok_or_else(|| {
                    CompareError::invalid(format!(
                        "candidate scenario '{scenario_name}' profile '{profile_name}' is missing dimension '{dim_name}'"
                    ))
                })?;
                if base_dim.status != DimensionStatus::Active
                    || cand_dim.status != DimensionStatus::Active
                {
                    return Err(CompareError::invalid(format!(
                        "dimension '{dim_name}' under '{scenario_name}/{profile_name}' must be 'active' in both baseline and candidate"
                    )));
                }

                for (metric_name, threshold) in threshold_metrics {
                    let base_metric = base_dim.metrics.get(metric_name).ok_or_else(|| {
                        CompareError::invalid(format!(
                            "baseline '{scenario_name}/{profile_name}/{dim_name}' is missing metric '{metric_name}'"
                        ))
                    })?;
                    let cand_metric = cand_dim.metrics.get(metric_name).ok_or_else(|| {
                        CompareError::invalid(format!(
                            "candidate '{scenario_name}/{profile_name}/{dim_name}' is missing metric '{metric_name}'"
                        ))
                    })?;

                    let paired_delta = if seeds_paired {
                        compute_paired_delta(
                            &base_metric.per_seed,
                            &cand_metric.per_seed,
                            threshold.unit,
                            thresholds.bootstrap_resamples,
                            thresholds.bootstrap_seed,
                            scenario_name,
                            profile_name,
                            dim_name,
                            metric_name,
                        )
                    } else {
                        None
                    };

                    let seeds_breaching_floor = cand_metric
                        .per_seed
                        .iter()
                        .filter(|v| match **v {
                            None => true,
                            Some(x) => !threshold.direction.meets_threshold(x, threshold.floor),
                        })
                        .count();
                    let seed_breach_warning = threshold.worst_seed_floor.is_none()
                        && total_seeds > 0
                        && (seeds_breaching_floor * 10 > total_seeds);

                    let mut failure_reasons = Vec::new();
                    if cand_metric.unmeasurable || cand_metric.median.is_none() {
                        failure_reasons.push(
                            "metric is UNMEASURABLE (null median fails floor automatically per ADR 0008)"
                                .to_owned(),
                        );
                    } else if let Some(cand_med) = cand_metric.median
                        && !threshold
                            .direction
                            .meets_threshold(cand_med, threshold.floor)
                    {
                        failure_reasons.push(format!(
                            "median {} breached floor {} {}",
                            format_breach_value(cand_med, threshold.floor, threshold.unit),
                            threshold.direction.operator_symbol(),
                            threshold.unit.format_value(threshold.floor),
                        ));
                    }

                    if let Some(ws_floor) = threshold.worst_seed_floor {
                        match cand_metric.worst {
                            None => failure_reasons.push(
                                "worst seed is UNMEASURABLE (breached worst_seed_floor)".to_owned(),
                            ),
                            Some(cand_worst)
                                if !threshold.direction.meets_threshold(cand_worst, ws_floor) =>
                            {
                                failure_reasons.push(format!(
                                    "worst seed {} breached worst_seed_floor {} {}",
                                    format_breach_value(cand_worst, ws_floor, threshold.unit),
                                    threshold.direction.operator_symbol(),
                                    threshold.unit.format_value(ws_floor),
                                ));
                            }
                            Some(_) => {}
                        }
                    }

                    let (status, failure_reason) = if !failure_reasons.is_empty() {
                        (MetricStatus::FloorFail, Some(failure_reasons.join("; ")))
                    } else if !cand_metric.censored
                        && cand_metric.median.is_some_and(|m| {
                            threshold.direction.meets_threshold(m, threshold.target)
                        })
                    {
                        (MetricStatus::TargetMet, None)
                    } else {
                        (MetricStatus::Pass, None)
                    };

                    metric_rows.push(MetricComparisonRow {
                        scenario: scenario_name.clone(),
                        profile: profile_name.clone(),
                        dimension: dim_name.clone(),
                        metric: metric_name.clone(),
                        direction: threshold.direction,
                        unit: threshold.unit,
                        baseline_median: base_metric.median,
                        candidate_median: cand_metric.median,
                        candidate_worst: cand_metric.worst,
                        candidate_censored: cand_metric.censored,
                        paired_delta,
                        floor: threshold.floor,
                        worst_seed_floor: threshold.worst_seed_floor,
                        target: threshold.target,
                        seeds_breaching_floor,
                        total_seeds,
                        seed_breach_warning,
                        failure_reason,
                        status,
                    });
                }
            }
        }
    }

    let all_invariants_ok = invariant_checks
        .iter()
        .all(|c| c.status != MetricStatus::InvariantFail);
    let all_floors_ok = metric_rows
        .iter()
        .all(|r| r.status != MetricStatus::FloorFail);
    let passed = all_invariants_ok && all_floors_ok;

    Ok(ComparisonReport {
        active_stage: thresholds.active_stage,
        suite: candidate.provenance.suite.clone(),
        seed_set_id: candidate.provenance.seed_set_id.clone(),
        seeds: candidate.provenance.seeds.clone(),
        simulator_version: candidate.provenance.simulator_version.clone(),
        baseline_scenario_sha256: baseline.provenance.scenario_manifest_sha256.clone(),
        baseline_profile_sha256: baseline.provenance.link_profile_sha256.clone(),
        candidate_scenario_sha256: candidate.provenance.scenario_manifest_sha256.clone(),
        candidate_profile_sha256: candidate.provenance.link_profile_sha256.clone(),
        provenance_mismatches,
        rebaseline_audit_mode: options.allow_rebaseline_audit,
        metric_rows,
        invariant_checks,
        inactive_dimensions,
        passed,
    })
}

fn validate_scenario_and_profile_coverage(
    baseline: &ParsedScorecardReport,
    candidate: &ParsedScorecardReport,
    thresholds: &ThresholdsConfig,
) -> Result<(), CompareError> {
    if baseline.scenarios.is_empty() {
        return Err(CompareError::invalid(
            "baseline scorecard contains no scenarios",
        ));
    }
    if candidate.scenarios.is_empty() {
        return Err(CompareError::invalid(
            "candidate scorecard contains no scenarios",
        ));
    }

    for scenario_name in candidate.scenarios.keys() {
        if !thresholds.scenarios.contains_key(scenario_name) {
            return Err(CompareError::invalid(format!(
                "thresholds is missing scenario '{scenario_name}' present in candidate scorecard (cannot skip safety invariants or floors)"
            )));
        }
    }
    for scenario_name in baseline.scenarios.keys() {
        if !thresholds.scenarios.contains_key(scenario_name) {
            return Err(CompareError::invalid(format!(
                "thresholds is missing scenario '{scenario_name}' present in baseline scorecard"
            )));
        }
    }

    for (scenario_name, threshold_profiles) in &thresholds.scenarios {
        let base_profiles = baseline.scenarios.get(scenario_name).ok_or_else(|| {
            CompareError::invalid(format!(
                "baseline scorecard is missing scenario '{scenario_name}' declared in thresholds"
            ))
        })?;
        let cand_profiles = candidate.scenarios.get(scenario_name).ok_or_else(|| {
            CompareError::invalid(format!(
                "candidate scorecard is missing scenario '{scenario_name}' declared in thresholds"
            ))
        })?;

        for required_profile in REQUIRED_PROFILES {
            if !base_profiles.contains_key(required_profile) {
                return Err(CompareError::invalid(format!(
                    "baseline scorecard scenario '{scenario_name}' is missing required ADR 0008 link profile '{required_profile}'"
                )));
            }
            if !cand_profiles.contains_key(required_profile) {
                return Err(CompareError::invalid(format!(
                    "candidate scorecard scenario '{scenario_name}' is missing required ADR 0008 link profile '{required_profile}'"
                )));
            }
        }

        for profile_name in cand_profiles.keys() {
            if !threshold_profiles.contains_key(profile_name) {
                return Err(CompareError::invalid(format!(
                    "thresholds scenario '{scenario_name}' is missing profile '{profile_name}' present in candidate scorecard (cannot skip safety invariants or floors)"
                )));
            }
        }
        for profile_name in base_profiles.keys() {
            if !threshold_profiles.contains_key(profile_name) {
                return Err(CompareError::invalid(format!(
                    "thresholds scenario '{scenario_name}' is missing profile '{profile_name}' present in baseline scorecard"
                )));
            }
        }
    }

    Ok(())
}

fn format_breach_value(value: f64, threshold: f64, unit: MetricUnit) -> String {
    let v_str = unit.format_value(value);
    let t_str = unit.format_value(threshold);
    if v_str == t_str {
        match unit {
            MetricUnit::Milliseconds => format!("{value:.6} ms"),
            MetricUnit::Rate => format!("{:.6}%", value * 100.0),
            MetricUnit::Ratio => format!("{value:.6}x"),
            MetricUnit::Seconds => format!("{value:.6} s"),
            MetricUnit::Bytes => format!("{value} B"),
            MetricUnit::Count => format!("{value}"),
        }
    } else {
        v_str
    }
}

fn collect_provenance_mismatches(base: &ParsedProvenance, cand: &ParsedProvenance) -> Vec<String> {
    let mut mismatches = Vec::new();
    if base.simulator_version != cand.simulator_version {
        mismatches.push(format!(
            "simulator_version drifted: baseline='{}', candidate='{}'",
            base.simulator_version, cand.simulator_version
        ));
    }
    if base.suite != cand.suite {
        mismatches.push(format!(
            "suite drifted: baseline='{}', candidate='{}'",
            base.suite, cand.suite
        ));
    }
    if base.scenario_manifest_sha256 != cand.scenario_manifest_sha256 {
        mismatches.push(format!(
            "scenario_manifest_sha256 drifted: baseline='{}', candidate='{}'",
            base.scenario_manifest_sha256, cand.scenario_manifest_sha256
        ));
    }
    if base.link_profile_sha256 != cand.link_profile_sha256 {
        mismatches.push(format!(
            "link_profile_sha256 drifted: baseline='{}', candidate='{}'",
            base.link_profile_sha256, cand.link_profile_sha256
        ));
    }
    if base.scenario_manifests_sha256 != cand.scenario_manifests_sha256 {
        mismatches.push(format!(
            "scenario_manifests_sha256 drifted: baseline={:?}, candidate={:?}",
            base.scenario_manifests_sha256, cand.scenario_manifests_sha256
        ));
    }
    if base.link_profiles_sha256 != cand.link_profiles_sha256 {
        mismatches.push(format!(
            "link_profiles_sha256 drifted: baseline={:?}, candidate={:?}",
            base.link_profiles_sha256, cand.link_profiles_sha256
        ));
    }
    if base.seed_set_id != cand.seed_set_id {
        mismatches.push(format!(
            "seed_set_id drifted: baseline='{}', candidate='{}'",
            base.seed_set_id, cand.seed_set_id
        ));
    }
    if base.seeds != cand.seeds {
        mismatches.push(format!(
            "seeds drifted: baseline={:?}, candidate={:?}",
            base.seeds, cand.seeds
        ));
    }
    mismatches
}

fn evaluate_safety_invariants(
    scenario: &str,
    profile: &str,
    base_entry: &ParsedProfileEntry,
    cand_entry: &ParsedProfileEntry,
    seeds: &[u64],
    rules: SafetyInvariantThresholds,
) -> ProfileInvariantCheck {
    let safety = &cand_entry.safety_invariants;
    let corrupt_total = safety.corrupt_accepted_count.effective_total();
    let corrupt_max = safety.corrupt_accepted_count.effective_max();
    let budget_total = safety.storage_budget_violations.effective_total();
    let budget_max = safety.storage_budget_violations.effective_max();
    let pin_total = safety.pinned_eviction_count.effective_total();
    let pin_max = safety.pinned_eviction_count.effective_max();

    let mut reasons = Vec::new();
    if corrupt_max > rules.corrupt_accepted_count_max || corrupt_total > 0 {
        reasons.push(format!(
            "corrupt_accepted_count violated zero-tolerance invariant (total={corrupt_total}, max_per_seed={corrupt_max})"
        ));
    }
    if budget_max > rules.storage_budget_violations_max || budget_total > 0 {
        reasons.push(format!(
            "storage_budget_violations violated zero-tolerance invariant (total={budget_total}, max_per_seed={budget_max})"
        ));
    }
    if pin_max > rules.pinned_eviction_count_max || pin_total > 0 {
        reasons.push(format!(
            "pinned_eviction_count violated zero-tolerance invariant (total={pin_total}, max_per_seed={pin_max})"
        ));
    }
    if !safety.all_passed {
        reasons.push("safety_invariants.all_passed is false".to_owned());
    }

    let dup_passed = safety.duplicate_seed_trace_check.as_ref().map(|chk| {
        chk.all_passed
            && chk.per_seed.len() == seeds.len()
            && seeds.iter().all(|s| chk.per_seed.get(s) == Some(&true))
    });
    match &safety.duplicate_seed_trace_check {
        Some(chk) => {
            for &seed in seeds {
                match chk.per_seed.get(&seed) {
                    Some(true) => {}
                    Some(false) => {
                        reasons.push(format!(
                            "duplicate-seed trace determinism check failed on seed {seed}"
                        ));
                    }
                    None => {
                        reasons.push(format!(
                            "missing duplicate-seed trace determinism check for seed {seed}"
                        ));
                    }
                }
            }
            for &extra_seed in chk.per_seed.keys() {
                if !seeds.contains(&extra_seed) {
                    reasons.push(format!(
                        "duplicate-seed trace check seed {extra_seed} is not in provenance.seeds"
                    ));
                }
            }
            if !chk.all_passed {
                reasons.push("duplicate_seed_trace_check.all_passed is false".to_owned());
            }
        }
        None => {
            reasons.push(
                "missing required duplicate_seed_trace_check (ADR 0008 trace determinism invariant)"
                    .to_owned(),
            );
        }
    }

    let trace_changed = seeds
        .iter()
        .filter(|seed| {
            base_entry.trace_fingerprints.get(seed) != cand_entry.trace_fingerprints.get(seed)
        })
        .count();

    let status = if reasons.is_empty() {
        MetricStatus::Pass
    } else {
        MetricStatus::InvariantFail
    };

    ProfileInvariantCheck {
        scenario: scenario.to_owned(),
        profile: profile.to_owned(),
        corrupt_accepted_total: corrupt_total,
        storage_budget_violations_total: budget_total,
        pinned_eviction_total: pin_total,
        duplicate_seed_check_passed: dup_passed,
        trace_fingerprints_changed_from_baseline: trace_changed,
        total_seeds: seeds.len(),
        failure_reasons: reasons,
        status,
    }
}

/// Compute the paired per-seed nearest-rank median delta and deterministic
/// 95% ChaCha20 bootstrap CI (`resamples` resamples with replacement).
#[allow(clippy::too_many_arguments)]
fn compute_paired_delta(
    baseline: &[Option<f64>],
    candidate: &[Option<f64>],
    unit: MetricUnit,
    resamples: usize,
    bootstrap_seed: u64,
    scenario: &str,
    profile: &str,
    dimension: &str,
    metric: &str,
) -> Option<PairedDeltaSummary> {
    if baseline.is_empty() || baseline.len() != candidate.len() {
        return None;
    }

    let scale = match unit {
        MetricUnit::Rate => 100.0,
        _ => 1.0,
    };

    let mut deltas = Vec::with_capacity(baseline.len());
    for (b, c) in baseline.iter().zip(candidate.iter()) {
        let bv = (*b)?;
        let cv = (*c)?;
        deltas.push((cv - bv) * scale);
    }

    let n = deltas.len();
    let median_idx = nearest_rank_index(n, 50);
    let mut sorted_deltas = deltas.clone();
    sorted_deltas.sort_by(f64::total_cmp);
    let median_delta = sorted_deltas[median_idx];

    // Fast path when all paired deltas are identical (exact mathematical
    // equivalence with constant bootstrap resamples).
    if sorted_deltas[0].total_cmp(&sorted_deltas[n - 1]).is_eq() {
        return Some(PairedDeltaSummary {
            median_delta,
            ci95_low: median_delta,
            ci95_high: median_delta,
        });
    }

    let mut hasher = Sha256::new();
    hasher.update(b"collective-sim-cli:bootstrap-ci:v1\0");
    hasher.update(bootstrap_seed.to_le_bytes());
    hasher.update(scenario.as_bytes());
    hasher.update(b"\0");
    hasher.update(profile.as_bytes());
    hasher.update(b"\0");
    hasher.update(dimension.as_bytes());
    hasher.update(b"\0");
    hasher.update(metric.as_bytes());
    let seed_bytes: [u8; 32] = hasher.finalize().into();
    let mut rng = ChaCha20Rng::from_seed(seed_bytes);

    let mut boot_medians = Vec::with_capacity(resamples);
    let mut sample = vec![0.0f64; n];
    for _ in 0..resamples {
        for slot in &mut sample {
            let pick = rng.gen_range_usize(0, n);
            *slot = deltas[pick];
        }
        sample.sort_by(f64::total_cmp);
        boot_medians.push(sample[median_idx]);
    }
    boot_medians.sort_by(f64::total_cmp);

    let low_idx = nearest_rank_permille_index(resamples, 25);
    let high_idx = nearest_rank_permille_index(resamples, 975);

    Some(PairedDeltaSummary {
        median_delta,
        ci95_low: boot_medians[low_idx],
        ci95_high: boot_medians[high_idx],
    })
}

fn nearest_rank_permille_index(len: usize, permille: u128) -> usize {
    let rank_1based = ((permille * (len as u128)).div_ceil(1000)) as usize;
    rank_1based.clamp(1, len) - 1
}

impl ComparisonReport {
    /// Render a standardized ADR 0008 Markdown comparison report suitable for
    /// PR descriptions and CI job summaries (never collapsing separate
    /// dimensions or `direct`/`tor` profiles into a composite score).
    #[must_use]
    pub fn render_markdown(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "## Collective Scorecard Comparison (Stage {})",
            self.active_stage
        );
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "- **Suite:** `{}` (`seed_set_id`: `{}`, seeds: `{:?}`)",
            self.suite, self.seed_set_id, self.seeds
        );
        let _ = writeln!(out, "- **Simulator:** `{}`", self.simulator_version);
        if self.provenance_mismatches.is_empty() {
            let _ = writeln!(
                out,
                "- **Provenance:** `PASS` (`scenario_manifest_sha256`: `{}`, `link_profile_sha256`: `{}`)",
                &self.candidate_scenario_sha256[..16],
                &self.candidate_profile_sha256[..16],
            );
        } else {
            let _ = writeln!(
                out,
                "- **Provenance:** `REBASELINE_AUDIT` ({} field(s) drifted)",
                self.provenance_mismatches.len()
            );
        }
        let _ = writeln!(
            out,
            "- **Overall Verdict:** `{}`",
            if self.passed { "PASS" } else { "FAIL" }
        );

        // Group rows by scenario preserving BTree order.
        let mut scenario_names: BTreeSet<&str> = BTreeSet::new();
        for r in &self.metric_rows {
            scenario_names.insert(r.scenario.as_str());
        }
        for c in &self.invariant_checks {
            scenario_names.insert(c.scenario.as_str());
        }

        for scenario in scenario_names {
            let _ = writeln!(out);
            let _ = writeln!(out, "### Scenario: `{scenario}`");
            let _ = writeln!(out);
            let _ = writeln!(
                out,
                "| Dimension & Metric | Profile | Baseline (median) | Candidate (median) | Paired Delta `[95% CI]` | Worst Seed | Floor | Target | Status |"
            );
            let _ = writeln!(
                out,
                "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"
            );

            for row in self.metric_rows.iter().filter(|r| r.scenario == scenario) {
                let dim_label = dimension_display_label(&row.dimension);
                let base_str = fmt_opt_metric(row.baseline_median, row.unit);
                let cand_str = if row.candidate_censored {
                    format!(
                        "{} (censored)",
                        fmt_opt_metric(row.candidate_median, row.unit)
                    )
                } else {
                    fmt_opt_metric(row.candidate_median, row.unit)
                };
                let delta_str = match row.paired_delta {
                    Some(d) => format!(
                        "{} [{}, {}]",
                        row.unit.format_delta(d.median_delta),
                        row.unit.format_delta_scalar(d.ci95_low),
                        row.unit.format_delta_scalar(d.ci95_high),
                    ),
                    None => "UNMEASURABLE".to_owned(),
                };
                let worst_str = fmt_opt_metric(row.candidate_worst, row.unit);
                let floor_str = match row.worst_seed_floor {
                    Some(ws) => format!(
                        "{} {} (worst {} {})",
                        row.direction.operator_symbol(),
                        row.unit.format_value(row.floor),
                        row.direction.operator_symbol(),
                        row.unit.format_value(ws),
                    ),
                    None => format!(
                        "{} {}",
                        row.direction.operator_symbol(),
                        row.unit.format_value(row.floor),
                    ),
                };
                let target_str = format!(
                    "{} {}",
                    row.direction.operator_symbol(),
                    row.unit.format_value(row.target),
                );
                let status_str = if row.seed_breach_warning && row.status != MetricStatus::FloorFail
                {
                    format!(
                        "`{}` (warn: {}/{} seeds > floor)",
                        row.status.as_str(),
                        row.seeds_breaching_floor,
                        row.total_seeds
                    )
                } else {
                    format!("`{}`", row.status.as_str())
                };

                let _ = writeln!(
                    out,
                    "| **{dim_label}:** `{}` | `{}` | `{base_str}` | `{cand_str}` | `{delta_str}` | `{worst_str}` | `{floor_str}` | `{target_str}` | {status_str} |",
                    row.metric, row.profile
                );
            }

            let _ = writeln!(out);
            let _ = writeln!(out, "#### Safety Invariants (100% of seeds)");
            let _ = writeln!(out);
            let _ = writeln!(
                out,
                "| Profile | `corrupt_accepted_count` | `storage_budget_violations` | `pinned_eviction_count` | Duplicate-Seed Trace | Trace vs Baseline | Status |"
            );
            let _ = writeln!(out, "| --- | --- | --- | --- | --- | --- | --- |");

            for inv in self
                .invariant_checks
                .iter()
                .filter(|c| c.scenario == scenario)
            {
                let dup_str = match inv.duplicate_seed_check_passed {
                    Some(true) => "PASS",
                    Some(false) => "FAIL",
                    None => "MISSING",
                };
                let trace_diff = if inv.trace_fingerprints_changed_from_baseline == 0 {
                    "unchanged".to_owned()
                } else {
                    format!(
                        "changed ({}/{})",
                        inv.trace_fingerprints_changed_from_baseline, inv.total_seeds
                    )
                };
                let _ = writeln!(
                    out,
                    "| `{}` | `{}` | `{}` | `{}` | `{dup_str}` | `{trace_diff}` | `{}` |",
                    inv.profile,
                    inv.corrupt_accepted_total,
                    inv.storage_budget_violations_total,
                    inv.pinned_eviction_total,
                    inv.status.as_str(),
                );
            }
        }

        if !self.inactive_dimensions.is_empty() {
            let _ = writeln!(out);
            let _ = writeln!(
                out,
                "#### Inactive Dimensions (`active_stage = {}`)",
                self.active_stage
            );
            let _ = writeln!(out);
            let joined = self
                .inactive_dimensions
                .iter()
                .map(|d| format!("`{}` (Stage {})", d.dimension, d.stage))
                .collect::<Vec<_>>()
                .join(", ");
            let _ = writeln!(
                out,
                "{joined}: `{}`",
                self.inactive_dimensions[0].status.as_str()
            );
        }

        let failures = self.collect_failure_messages();
        if !failures.is_empty() {
            let _ = writeln!(out);
            let _ = writeln!(out, "#### Failures");
            let _ = writeln!(out);
            for msg in failures {
                let _ = writeln!(out, "- {msg}");
            }
        }

        out
    }

    /// Collect human-readable failure lines for all invariant and floor breaches.
    #[must_use]
    pub fn collect_failure_messages(&self) -> Vec<String> {
        let mut failures = Vec::new();
        for inv in &self.invariant_checks {
            for reason in &inv.failure_reasons {
                failures.push(format!(
                    "[INVARIANT_FAIL] `{}/{}`: {reason}",
                    inv.scenario, inv.profile
                ));
            }
        }
        for row in &self.metric_rows {
            if let Some(reason) = &row.failure_reason {
                failures.push(format!(
                    "[FLOOR_FAIL] `{}/{}/{}.{}`: {reason}",
                    row.scenario, row.profile, row.dimension, row.metric
                ));
            }
        }
        failures
    }

    /// Build a canonical sorted-key [`JsonValue`] representation of this
    /// comparison report.
    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut metrics_arr = Vec::with_capacity(self.metric_rows.len());
        for row in &self.metric_rows {
            let mut m = BTreeMap::new();
            m.insert(
                "baseline_median".to_owned(),
                JsonValue::opt_float(row.baseline_median),
            );
            m.insert(
                "candidate_censored".to_owned(),
                JsonValue::Bool(row.candidate_censored),
            );
            m.insert(
                "candidate_median".to_owned(),
                JsonValue::opt_float(row.candidate_median),
            );
            m.insert(
                "candidate_worst".to_owned(),
                JsonValue::opt_float(row.candidate_worst),
            );
            m.insert("dimension".to_owned(), JsonValue::string(&row.dimension));
            m.insert(
                "direction".to_owned(),
                JsonValue::string(row.direction.as_str()),
            );
            m.insert("floor".to_owned(), JsonValue::float(row.floor));
            m.insert("metric".to_owned(), JsonValue::string(&row.metric));
            m.insert(
                "paired_delta".to_owned(),
                match row.paired_delta {
                    Some(d) => {
                        let mut dm = BTreeMap::new();
                        dm.insert("ci95_high".to_owned(), JsonValue::float(d.ci95_high));
                        dm.insert("ci95_low".to_owned(), JsonValue::float(d.ci95_low));
                        dm.insert("median".to_owned(), JsonValue::float(d.median_delta));
                        JsonValue::Object(dm)
                    }
                    None => JsonValue::Null,
                },
            );
            m.insert("profile".to_owned(), JsonValue::string(&row.profile));
            m.insert("scenario".to_owned(), JsonValue::string(&row.scenario));
            m.insert(
                "seed_breach_warning".to_owned(),
                JsonValue::Bool(row.seed_breach_warning),
            );
            m.insert(
                "seeds_breaching_floor".to_owned(),
                JsonValue::uint(row.seeds_breaching_floor as u64),
            );
            m.insert("status".to_owned(), JsonValue::string(row.status.as_str()));
            m.insert("target".to_owned(), JsonValue::float(row.target));
            m.insert("unit".to_owned(), JsonValue::string(row.unit.as_str()));
            m.insert(
                "worst_seed_floor".to_owned(),
                JsonValue::opt_float(row.worst_seed_floor),
            );
            metrics_arr.push(JsonValue::Object(m));
        }

        let mut inv_arr = Vec::with_capacity(self.invariant_checks.len());
        for inv in &self.invariant_checks {
            let mut m = BTreeMap::new();
            m.insert(
                "corrupt_accepted_total".to_owned(),
                JsonValue::uint(inv.corrupt_accepted_total),
            );
            m.insert(
                "duplicate_seed_check_passed".to_owned(),
                match inv.duplicate_seed_check_passed {
                    Some(b) => JsonValue::Bool(b),
                    None => JsonValue::Null,
                },
            );
            m.insert(
                "failure_reasons".to_owned(),
                JsonValue::Array(inv.failure_reasons.iter().map(JsonValue::string).collect()),
            );
            m.insert(
                "pinned_eviction_total".to_owned(),
                JsonValue::uint(inv.pinned_eviction_total),
            );
            m.insert("profile".to_owned(), JsonValue::string(&inv.profile));
            m.insert("scenario".to_owned(), JsonValue::string(&inv.scenario));
            m.insert("status".to_owned(), JsonValue::string(inv.status.as_str()));
            m.insert(
                "storage_budget_violations_total".to_owned(),
                JsonValue::uint(inv.storage_budget_violations_total),
            );
            m.insert(
                "trace_fingerprints_changed_from_baseline".to_owned(),
                JsonValue::uint(inv.trace_fingerprints_changed_from_baseline as u64),
            );
            inv_arr.push(JsonValue::Object(m));
        }

        let mut root = BTreeMap::new();
        root.insert(
            "active_stage".to_owned(),
            JsonValue::uint(self.active_stage),
        );
        root.insert(
            "inactive_dimensions".to_owned(),
            JsonValue::Array(
                self.inactive_dimensions
                    .iter()
                    .map(|entry| {
                        let mut m = BTreeMap::new();
                        m.insert("dimension".to_owned(), JsonValue::string(&entry.dimension));
                        m.insert("stage".to_owned(), JsonValue::uint(entry.stage));
                        m.insert(
                            "status".to_owned(),
                            JsonValue::string(entry.status.as_str()),
                        );
                        JsonValue::Object(m)
                    })
                    .collect(),
            ),
        );
        root.insert("invariant_checks".to_owned(), JsonValue::Array(inv_arr));
        root.insert("metric_rows".to_owned(), JsonValue::Array(metrics_arr));
        root.insert("passed".to_owned(), JsonValue::Bool(self.passed));
        root.insert(
            "rebaseline_audit_mode".to_owned(),
            JsonValue::Bool(self.rebaseline_audit_mode),
        );
        root.insert(
            "schema_version".to_owned(),
            JsonValue::uint(SCORECARD_SCHEMA_VERSION),
        );
        root.insert(
            "seed_set_id".to_owned(),
            JsonValue::string(&self.seed_set_id),
        );
        root.insert(
            "seeds".to_owned(),
            JsonValue::Array(self.seeds.iter().copied().map(JsonValue::uint).collect()),
        );
        root.insert(
            "simulator_version".to_owned(),
            JsonValue::string(&self.simulator_version),
        );
        root.insert("suite".to_owned(), JsonValue::string(&self.suite));
        JsonValue::Object(root)
    }

    /// Serialize this comparison report as canonical sorted-key UTF-8 JSON.
    pub fn to_canonical_json(&self) -> Result<String, JsonError> {
        self.to_json().to_canonical_pretty()
    }
}

fn dimension_display_label(dim: &str) -> &'static str {
    match dim {
        "opening_speed" => "Opening",
        "durability" => "Durability",
        "hosting_cost" => "Hosting",
        "edit_cost" => "Edit",
        "fairness" => "Fairness",
        "attack_survival" => "Attack",
        "privacy" => "Privacy",
        "ease_of_use" => "Ease of use",
        _ => "Metric",
    }
}

fn fmt_opt_metric(val: Option<f64>, unit: MetricUnit) -> String {
    match val {
        Some(v) => unit.format_value(v),
        None => "UNMEASURABLE".to_owned(),
    }
}

// ---------------------------------------------------------------------------
// Internal JSON validation helpers
// ---------------------------------------------------------------------------

fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn require_object<'a>(
    val: &'a JsonValue,
    ctx: &str,
) -> Result<&'a BTreeMap<String, JsonValue>, CompareError> {
    val.as_object().ok_or_else(|| {
        CompareError::invalid(format!("{ctx}: expected object, found {}", val.type_name()))
    })
}

fn require_array<'a>(val: &'a JsonValue, ctx: &str) -> Result<&'a [JsonValue], CompareError> {
    val.as_array().ok_or_else(|| {
        CompareError::invalid(format!("{ctx}: expected array, found {}", val.type_name()))
    })
}

fn require_field<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a JsonValue, CompareError> {
    obj.get(key)
        .ok_or_else(|| CompareError::invalid(format!("{ctx}: missing required field '{key}'")))
}

fn reject_unknown_keys(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
    allowed: &[&str],
) -> Result<(), CompareError> {
    for key in obj.keys() {
        if !allowed.iter().any(|a| a == key) {
            return Err(CompareError::invalid(format!(
                "{ctx}: unknown field '{key}'"
            )));
        }
    }
    Ok(())
}

fn require_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a str, CompareError> {
    let val = require_field(obj, key, ctx)?;
    val.as_str().ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}.{key}: expected string, found {}",
            val.type_name()
        ))
    })
}

fn require_non_empty_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a str, CompareError> {
    let s = require_str(obj, key, ctx)?;
    if s.trim().is_empty() {
        return Err(CompareError::invalid(format!(
            "{ctx}.{key}: must not be empty"
        )));
    }
    Ok(s)
}

fn optional_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<&'a str>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_str().map(Some).ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}.{key}: expected string, found {}",
                val.type_name()
            ))
        }),
    }
}

fn require_sha256_hex(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<String, CompareError> {
    let s = require_str(obj, key, ctx)?;
    if !is_sha256_hex(s) {
        return Err(CompareError::invalid(format!(
            "{ctx}.{key}: expected 64-character lowercase hex SHA-256 digest"
        )));
    }
    Ok(s.to_owned())
}

fn optional_sha256_map(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<BTreeMap<String, String>>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let mctx = format!("{ctx}.{key}");
            let mobj = require_object(val, &mctx)?;
            let mut out = BTreeMap::new();
            for (k, v) in mobj {
                let s = v.as_str().ok_or_else(|| {
                    CompareError::invalid(format!("{mctx}.{k}: expected hex string"))
                })?;
                if !is_sha256_hex(s) {
                    return Err(CompareError::invalid(format!(
                        "{mctx}.{k}: expected 64-character lowercase hex SHA-256 digest"
                    )));
                }
                out.insert(k.clone(), s.to_owned());
            }
            Ok(Some(out))
        }
    }
}

fn require_u64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<u64, CompareError> {
    let val = require_field(obj, key, ctx)?;
    val.as_u64().ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}.{key}: expected non-negative integer, found {}",
            val.type_name()
        ))
    })
}

fn optional_u64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<u64>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_u64().map(Some).ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}.{key}: expected non-negative integer, found {}",
                val.type_name()
            ))
        }),
    }
}

fn require_bool(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<bool, CompareError> {
    let val = require_field(obj, key, ctx)?;
    val.as_bool().ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}.{key}: expected boolean, found {}",
            val.type_name()
        ))
    })
}

fn optional_bool(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<bool>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_bool().map(Some).ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}.{key}: expected boolean, found {}",
                val.type_name()
            ))
        }),
    }
}

fn require_finite_f64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<f64, CompareError> {
    let val = require_field(obj, key, ctx)?;
    let num = val.as_f64().ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}.{key}: expected finite number, found {}",
            val.type_name()
        ))
    })?;
    if !num.is_finite() {
        return Err(CompareError::invalid(format!(
            "{ctx}.{key}: number must be finite"
        )));
    }
    Ok(num)
}

fn optional_finite_f64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<f64>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let num = val.as_f64().ok_or_else(|| {
                CompareError::invalid(format!(
                    "{ctx}.{key}: expected finite number, found {}",
                    val.type_name()
                ))
            })?;
            if !num.is_finite() {
                return Err(CompareError::invalid(format!(
                    "{ctx}.{key}: number must be finite"
                )));
            }
            Ok(Some(num))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_thresholds_json() -> &'static str {
        r#"{
  "active_stage": 1,
  "bootstrap_resamples": 1000,
  "bootstrap_seed": 20261223,
  "dimensions": {
    "attack_survival": { "stage": 3, "status": "not_yet_active" },
    "durability": { "stage": 2, "status": "not_yet_active" },
    "ease_of_use": { "stage": 4, "status": "not_yet_active" },
    "edit_cost": { "stage": 2, "status": "not_yet_active" },
    "fairness": { "stage": 3, "status": "not_yet_active" },
    "hosting_cost": { "stage": 2, "status": "not_yet_active" },
    "opening_speed": { "stage": 1, "status": "active" },
    "privacy": { "stage": 3, "status": "not_yet_active" }
  },
  "safety_invariants": {
    "corrupt_accepted_count_max": 0,
    "pinned_eviction_count_max": 0,
    "require_trace_determinism": true,
    "storage_budget_violations_max": 0
  },
  "scenarios": {
    "stage1-opening-speed": {
      "direct": {
        "opening_speed": {
          "read_bandwidth_amplification": {
            "direction": "lower_is_better",
            "floor": 2.0,
            "target": 1.25,
            "unit": "ratio"
          },
          "read_success_rate": {
            "direction": "higher_is_better",
            "floor": 0.98,
            "target": 0.995,
            "unit": "rate",
            "worst_seed_floor": 0.95
          },
          "ttfp_p50_ms": {
            "direction": "lower_is_better",
            "floor": 250.0,
            "target": 120.0,
            "unit": "ms"
          },
          "ttfp_p95_ms": {
            "direction": "lower_is_better",
            "floor": 500.0,
            "target": 300.0,
            "unit": "ms"
          }
        }
      },
      "tor": {
        "opening_speed": {
          "read_bandwidth_amplification": {
            "direction": "lower_is_better",
            "floor": 2.0,
            "target": 1.25,
            "unit": "ratio"
          },
          "read_success_rate": {
            "direction": "higher_is_better",
            "floor": 0.98,
            "target": 0.995,
            "unit": "rate",
            "worst_seed_floor": 0.95
          },
          "ttfp_p50_ms": {
            "direction": "lower_is_better",
            "floor": 5000.0,
            "target": 1200.0,
            "unit": "ms"
          },
          "ttfp_p95_ms": {
            "direction": "lower_is_better",
            "floor": 10000.0,
            "target": 2500.0,
            "unit": "ms"
          }
        }
      }
    }
  },
  "schema_version": 1
}"#
    }

    fn make_report(
        scenario_sha: &str,
        direct_p95_ns: [u64; 5],
        direct_counts: [[u64; 2]; 5],
        corrupt_per_seed: [u64; 5],
    ) -> ParsedScorecardReport {
        let mut p95_sorted = direct_p95_ns;
        p95_sorted.sort_unstable();
        let med_ns = p95_sorted[2];
        let p25_ns = p95_sorted[1];
        let p75_ns = p95_sorted[3];
        let worst_ns = p95_sorted[4];

        let rsr = RatioMetricSummary::higher_is_better(
            direct_counts
                .iter()
                .map(|[n, d]| RatioPair::new(*n, *d))
                .collect(),
        );
        let corrupt_total: u64 = corrupt_per_seed.iter().sum();
        let corrupt_max: u64 = corrupt_per_seed.iter().copied().max().unwrap_or(0);
        let all_passed = corrupt_total == 0;

        let make_profile = |p95_med: u64,
                            p95_p25: u64,
                            p95_p75: u64,
                            p95_worst: u64,
                            p95_arr: [u64; 5],
                            counts: [[u64; 2]; 5],
                            rsr_sum: &RatioMetricSummary,
                            corrupt_arr: [u64; 5],
                            c_tot: u64,
                            c_max: u64,
                            ok: bool| {
            let mut fps = BTreeMap::new();
            for s in 1000..=1004u64 {
                fps.insert(s, format!("{:064x}", s));
            }
            let mut metrics = BTreeMap::new();
            metrics.insert(
                "ttfp_p50_ms".to_owned(),
                ParsedMetricData {
                    median: Some(100.0),
                    p25: Some(95.0),
                    p75: Some(105.0),
                    worst: Some(110.0),
                    censored: false,
                    unmeasurable: false,
                    per_seed: vec![
                        Some(90.0),
                        Some(95.0),
                        Some(100.0),
                        Some(105.0),
                        Some(110.0),
                    ],
                },
            );
            metrics.insert(
                "ttfp_p95_ms".to_owned(),
                ParsedMetricData {
                    median: Some(nanos_to_ms(p95_med)),
                    p25: Some(nanos_to_ms(p95_p25)),
                    p75: Some(nanos_to_ms(p95_p75)),
                    worst: Some(nanos_to_ms(p95_worst)),
                    censored: false,
                    unmeasurable: false,
                    per_seed: p95_arr.into_iter().map(|v| Some(nanos_to_ms(v))).collect(),
                },
            );
            metrics.insert(
                "read_success_rate".to_owned(),
                ParsedMetricData {
                    median: rsr_sum.median,
                    p25: rsr_sum.p25,
                    p75: rsr_sum.p75,
                    worst: rsr_sum.worst,
                    censored: false,
                    unmeasurable: false,
                    per_seed: counts
                        .into_iter()
                        .map(|[n, d]| RatioPair::new(n, d).as_f64())
                        .collect(),
                },
            );
            metrics.insert(
                "read_bandwidth_amplification".to_owned(),
                ParsedMetricData {
                    median: Some(1.5),
                    p25: Some(1.4),
                    p75: Some(1.6),
                    worst: Some(1.7),
                    censored: false,
                    unmeasurable: false,
                    per_seed: vec![Some(1.4), Some(1.45), Some(1.5), Some(1.6), Some(1.7)],
                },
            );

            let mut dimensions = BTreeMap::new();
            for (name, stage) in ALL_DIMENSIONS {
                if stage == 1 {
                    dimensions.insert(
                        name.to_owned(),
                        ParsedDimension {
                            status: DimensionStatus::Active,
                            metrics: metrics.clone(),
                        },
                    );
                } else {
                    dimensions.insert(
                        name.to_owned(),
                        ParsedDimension {
                            status: DimensionStatus::NotYetActive,
                            metrics: BTreeMap::new(),
                        },
                    );
                }
            }

            ParsedProfileEntry {
                trace_fingerprints: fps,
                safety_invariants: ParsedSafetyInvariants {
                    all_passed: ok,
                    corrupt_accepted_count: ParsedInvariantCounter {
                        total: c_tot,
                        max: c_max,
                        per_seed: corrupt_arr.to_vec(),
                    },
                    storage_budget_violations: ParsedInvariantCounter {
                        total: 0,
                        max: 0,
                        per_seed: vec![0; 5],
                    },
                    pinned_eviction_count: ParsedInvariantCounter {
                        total: 0,
                        max: 0,
                        per_seed: vec![0; 5],
                    },
                    duplicate_seed_trace_check: Some(ParsedDuplicateSeedCheck {
                        all_passed: true,
                        per_seed: (1000..=1004u64).map(|s| (s, true)).collect(),
                    }),
                },
                dimensions,
            }
        };

        let ok_counts = [[100, 100]; 5];
        let ok_rsr = RatioMetricSummary::higher_is_better(vec![RatioPair::new(100, 100); 5]);
        let tor_p95 = [
            2_000_000_000,
            2_100_000_000,
            2_200_000_000,
            2_300_000_000,
            2_400_000_000,
        ];

        let mut profiles = BTreeMap::new();
        profiles.insert(
            "direct".to_owned(),
            make_profile(
                med_ns,
                p25_ns,
                p75_ns,
                worst_ns,
                direct_p95_ns,
                direct_counts,
                &rsr,
                corrupt_per_seed,
                corrupt_total,
                corrupt_max,
                all_passed,
            ),
        );
        profiles.insert(
            "tor".to_owned(),
            make_profile(
                tor_p95[2], tor_p95[1], tor_p95[3], tor_p95[4], tor_p95, ok_counts, &ok_rsr,
                [0; 5], 0, 0, true,
            ),
        );

        let mut scenarios = BTreeMap::new();
        scenarios.insert("stage1-opening-speed".to_owned(), profiles);

        ParsedScorecardReport {
            provenance: ParsedProvenance {
                simulator_version: "0.1.0".to_owned(),
                suite: "pr_smoke".to_owned(),
                scenario_manifest_sha256: scenario_sha.to_owned(),
                link_profile_sha256: "b".repeat(64),
                scenario_manifests_sha256: None,
                link_profiles_sha256: None,
                seed_set_id: "pr-smoke-v1".to_owned(),
                seeds: vec![1000, 1001, 1002, 1003, 1004],
            },
            scenarios,
        }
    }

    #[test]
    fn matching_baseline_passes_and_emits_markdown_without_composite_score() {
        let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
        let sha = "a".repeat(64);
        let p95 = [
            300_000_000,
            310_000_000,
            320_000_000,
            330_000_000,
            340_000_000,
        ];
        let base = make_report(&sha, p95, [[100, 100]; 5], [0; 5]);
        let cand = base.clone();

        let cmp = compare_scorecards(&base, &cand, &thresholds, CompareOptions::default())
            .expect("comparison succeeds");
        assert!(cmp.passed);
        let md = cmp.render_markdown();
        assert!(md.contains("`direct`"));
        assert!(md.contains("`tor`"));
        assert!(md.contains("`NOT_YET_ACTIVE`"));
        assert!(md.contains("Overall Verdict:** `PASS`"));
    }

    #[test]
    fn detects_provenance_drift_unless_audit_mode_enabled() {
        let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
        let p95 = [300_000_000; 5];
        let base = make_report(&"a".repeat(64), p95, [[100, 100]; 5], [0; 5]);
        let cand = make_report(&"c".repeat(64), p95, [[100, 100]; 5], [0; 5]);

        let err = compare_scorecards(&base, &cand, &thresholds, CompareOptions::default())
            .expect_err("provenance mismatch must fail");
        assert!(matches!(err, CompareError::ProvenanceMismatch(_)));
        assert!(err.to_string().contains("scenario_manifest_sha256"));

        let audit = compare_scorecards(
            &base,
            &cand,
            &thresholds,
            CompareOptions {
                allow_rebaseline_audit: true,
            },
        )
        .expect("rebaseline audit mode allows drifted provenance");
        assert!(audit.passed);
        assert!(audit.render_markdown().contains("REBASELINE_AUDIT"));
    }

    #[test]
    fn fails_on_median_floor_worst_seed_floor_and_corrupt_accepted_invariant() {
        let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
        let sha = "a".repeat(64);
        let base = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0; 5]);

        // 1. Latency median floor breach (> 500ms).
        let slow_cand = make_report(&sha, [600_000_000; 5], [[100, 100]; 5], [0; 5]);
        let slow_cmp =
            compare_scorecards(&base, &slow_cand, &thresholds, CompareOptions::default())
                .expect("comparison executes");
        assert!(!slow_cmp.passed);
        assert!(slow_cmp.metric_rows.iter().any(|r| r.profile == "direct"
            && r.metric == "ttfp_p95_ms"
            && r.status == MetricStatus::FloorFail));

        // 2. read_success_rate worst-seed floor breach (median 99% >= 98%, worst 94% < 95%).
        let worst_seed_cand = make_report(
            &sha,
            [300_000_000; 5],
            [[94, 100], [99, 100], [99, 100], [100, 100], [100, 100]],
            [0; 5],
        );
        let ws_cmp = compare_scorecards(
            &base,
            &worst_seed_cand,
            &thresholds,
            CompareOptions::default(),
        )
        .expect("comparison executes");
        assert!(!ws_cmp.passed);
        assert!(ws_cmp.metric_rows.iter().any(|r| r.profile == "direct"
            && r.metric == "read_success_rate"
            && r.status == MetricStatus::FloorFail));

        // 3. Zero-tolerance corrupt_accepted_count > 0 on one seed.
        let corrupt_cand = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0, 0, 1, 0, 0]);
        let corrupt_cmp =
            compare_scorecards(&base, &corrupt_cand, &thresholds, CompareOptions::default())
                .expect("comparison executes");
        assert!(!corrupt_cmp.passed);
        assert!(
            corrupt_cmp
                .invariant_checks
                .iter()
                .any(|c| c.profile == "direct" && c.status == MetricStatus::InvariantFail)
        );
    }

    #[test]
    fn bootstrap_ci_is_bit_for_bit_deterministic() {
        let base = vec![
            Some(100.0),
            Some(110.0),
            Some(120.0),
            Some(130.0),
            Some(140.0),
        ];
        let cand = vec![
            Some(90.0),
            Some(95.0),
            Some(115.0),
            Some(125.0),
            Some(120.0),
        ];
        let first = compute_paired_delta(
            &base,
            &cand,
            MetricUnit::Milliseconds,
            10_000,
            DEFAULT_BOOTSTRAP_SEED,
            "s",
            "direct",
            "opening_speed",
            "ttfp_p95_ms",
        )
        .expect("paired delta");
        let second = compute_paired_delta(
            &base,
            &cand,
            MetricUnit::Milliseconds,
            10_000,
            DEFAULT_BOOTSTRAP_SEED,
            "s",
            "direct",
            "opening_speed",
            "ttfp_p95_ms",
        )
        .expect("paired delta");
        assert_eq!(first, second);
        assert!(first.ci95_low <= first.median_delta);
        assert!(first.median_delta <= first.ci95_high);
        assert!(first.median_delta < 0.0);
    }

    #[test]
    fn changed_candidate_within_floors_passes_and_reports_nonzero_delta() {
        let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
        let sha = "a".repeat(64);
        let base = make_report(
            &sha,
            [
                320_000_000,
                330_000_000,
                340_000_000,
                350_000_000,
                360_000_000,
            ],
            [[100, 100]; 5],
            [0; 5],
        );
        let mut cand = make_report(
            &sha,
            [
                290_000_000,
                300_000_000,
                310_000_000,
                320_000_000,
                330_000_000,
            ],
            [[100, 100]; 5],
            [0; 5],
        );
        // Simulate changed trace fingerprints from a legitimate protocol edit.
        for fp in cand
            .scenarios
            .get_mut("stage1-opening-speed")
            .unwrap()
            .get_mut("direct")
            .unwrap()
            .trace_fingerprints
            .values_mut()
        {
            *fp = "f".repeat(64);
        }

        let cmp = compare_scorecards(&base, &cand, &thresholds, CompareOptions::default())
            .expect("comparison executes");
        assert!(cmp.passed);

        let p95_row = cmp
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "ttfp_p95_ms")
            .expect("direct ttfp_p95_ms row");
        assert_eq!(p95_row.status, MetricStatus::Pass);
        let delta = p95_row.paired_delta.expect("paired delta");
        assert!((delta.median_delta - (-30.0)).abs() < 1e-9);

        let direct_inv = cmp
            .invariant_checks
            .iter()
            .find(|c| c.profile == "direct")
            .expect("direct invariant row");
        assert_eq!(direct_inv.status, MetricStatus::Pass);
        assert_eq!(direct_inv.trace_fingerprints_changed_from_baseline, 5);
    }

    #[test]
    fn duplicate_seed_check_rejects_failure_and_missing_check_on_non_first_seed() {
        let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
        let sha = "a".repeat(64);
        let base = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0; 5]);

        // 1. Failure on non-first seed (1003) fails comparison even when seed 1000 passed.
        let mut failed_non_first = base.clone();
        let dup_fail = failed_non_first
            .scenarios
            .get_mut("stage1-opening-speed")
            .unwrap()
            .get_mut("tor")
            .unwrap()
            .safety_invariants
            .duplicate_seed_trace_check
            .as_mut()
            .unwrap();
        dup_fail.per_seed.insert(1003, false);
        let fail_cmp = compare_scorecards(
            &base,
            &failed_non_first,
            &thresholds,
            CompareOptions::default(),
        )
        .expect("comparison executes");
        assert!(!fail_cmp.passed);
        let tor_inv = fail_cmp
            .invariant_checks
            .iter()
            .find(|c| c.profile == "tor")
            .unwrap();
        assert_eq!(tor_inv.status, MetricStatus::InvariantFail);
        assert_eq!(tor_inv.duplicate_seed_check_passed, Some(false));
        assert!(
            tor_inv
                .failure_reasons
                .iter()
                .any(|r| r.contains("failed on seed 1003")),
            "expected seed 1003 failure reason, got: {:?}",
            tor_inv.failure_reasons
        );

        // 2. Missing check on non-first seed (1004) fails comparison even when all_passed is true.
        let mut missing_non_first = base.clone();
        let dup_missing = missing_non_first
            .scenarios
            .get_mut("stage1-opening-speed")
            .unwrap()
            .get_mut("direct")
            .unwrap()
            .safety_invariants
            .duplicate_seed_trace_check
            .as_mut()
            .unwrap();
        dup_missing.per_seed.remove(&1004);
        let miss_cmp = compare_scorecards(
            &base,
            &missing_non_first,
            &thresholds,
            CompareOptions::default(),
        )
        .expect("comparison executes");
        assert!(!miss_cmp.passed);
        let direct_inv = miss_cmp
            .invariant_checks
            .iter()
            .find(|c| c.profile == "direct")
            .unwrap();
        assert_eq!(direct_inv.status, MetricStatus::InvariantFail);
        assert_eq!(direct_inv.duplicate_seed_check_passed, Some(false));
        assert!(
            direct_inv
                .failure_reasons
                .iter()
                .any(|r| r.contains("missing duplicate-seed trace determinism check for seed 1004")),
            "expected seed 1004 missing reason, got: {:?}",
            direct_inv.failure_reasons
        );
    }

    #[test]
    fn require_trace_determinism_false_is_rejected_and_cannot_bypass_replay_check() {
        // 1. Thresholds JSON explicitly setting require_trace_determinism=false is rejected.
        let disabled_json = sample_thresholds_json().replacen(
            "\"require_trace_determinism\": true",
            "\"require_trace_determinism\": false",
            1,
        );
        assert_ne!(disabled_json, sample_thresholds_json());
        let err = ThresholdsConfig::parse_str(&disabled_json)
            .expect_err("require_trace_determinism=false must be rejected");
        assert!(
            err.to_string().contains("require_trace_determinism"),
            "expected require_trace_determinism validation error, got: {err}"
        );

        let sha = "a".repeat(64);
        let base = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0; 5]);

        // Candidate missing non-first seed 1004 while aggregate flags remain true.
        let mut missing_1004 = base.clone();
        missing_1004
            .scenarios
            .get_mut("stage1-opening-speed")
            .unwrap()
            .get_mut("direct")
            .unwrap()
            .safety_invariants
            .duplicate_seed_trace_check
            .as_mut()
            .unwrap()
            .per_seed
            .remove(&1004);

        // Candidate with failed non-first seed 1003 while aggregate flags remain true.
        let mut failed_1003 = base.clone();
        failed_1003
            .scenarios
            .get_mut("stage1-opening-speed")
            .unwrap()
            .get_mut("tor")
            .unwrap()
            .safety_invariants
            .duplicate_seed_trace_check
            .as_mut()
            .unwrap()
            .per_seed
            .insert(1003, false);

        // 2. Programmatically mutated ThresholdsConfig with require_trace_determinism=false
        //    is rejected before comparison can pass.
        let mut disabled_thresholds =
            ThresholdsConfig::parse_str(sample_thresholds_json()).expect("valid thresholds");
        disabled_thresholds
            .safety_invariants
            .require_trace_determinism = false;
        for cand in [&missing_1004, &failed_1003] {
            let cmp_err =
                compare_scorecards(&base, cand, &disabled_thresholds, CompareOptions::default())
                    .expect_err("compare must reject require_trace_determinism=false");
            assert!(
                cmp_err.to_string().contains("require_trace_determinism"),
                "expected require_trace_determinism error, got: {cmp_err}"
            );
        }

        // 3. Even inside evaluate_safety_invariants directly, replay evidence is
        //    enforced unconditionally regardless of the struct flag.
        let disabled_rules = SafetyInvariantThresholds {
            corrupt_accepted_count_max: 0,
            storage_budget_violations_max: 0,
            pinned_eviction_count_max: 0,
            require_trace_determinism: false,
        };
        let seeds = [1000, 1001, 1002, 1003, 1004];
        let base_direct = &base.scenarios["stage1-opening-speed"]["direct"];
        let miss_direct = &missing_1004.scenarios["stage1-opening-speed"]["direct"];
        let miss_inv = evaluate_safety_invariants(
            "stage1-opening-speed",
            "direct",
            base_direct,
            miss_direct,
            &seeds,
            disabled_rules,
        );
        assert_eq!(miss_inv.status, MetricStatus::InvariantFail);
        assert_eq!(miss_inv.duplicate_seed_check_passed, Some(false));
        assert!(
            miss_inv
                .failure_reasons
                .iter()
                .any(|r| r.contains("missing duplicate-seed trace determinism check for seed 1004")),
            "expected missing seed 1004 failure reason, got: {:?}",
            miss_inv.failure_reasons
        );

        let base_tor = &base.scenarios["stage1-opening-speed"]["tor"];
        let fail_tor = &failed_1003.scenarios["stage1-opening-speed"]["tor"];
        let fail_inv = evaluate_safety_invariants(
            "stage1-opening-speed",
            "tor",
            base_tor,
            fail_tor,
            &seeds,
            disabled_rules,
        );
        assert_eq!(fail_inv.status, MetricStatus::InvariantFail);
        assert_eq!(fail_inv.duplicate_seed_check_passed, Some(false));
        assert!(
            fail_inv
                .failure_reasons
                .iter()
                .any(|r| r.contains("failed on seed 1003")),
            "expected failed seed 1003 failure reason, got: {:?}",
            fail_inv.failure_reasons
        );
    }

    #[test]
    fn thresholds_and_compare_reject_missing_tor_empty_profile_missing_metric_and_uncovered_scenario()
     {
        // 1. Missing Tor profile.
        let mut parsed_val = JsonValue::parse(sample_thresholds_json()).unwrap();
        if let JsonValue::Object(root) = &mut parsed_val
            && let Some(JsonValue::Object(scenarios)) = root.get_mut("scenarios")
            && let Some(JsonValue::Object(stage1)) = scenarios.get_mut("stage1-opening-speed")
        {
            stage1.remove("tor");
        }
        let no_tor_json = parsed_val.to_canonical_pretty().unwrap();
        let err = ThresholdsConfig::parse_str(&no_tor_json)
            .expect_err("missing tor profile must be rejected");
        assert!(
            err.to_string().contains("tor"),
            "expected missing tor error, got: {err}"
        );

        // 2. Empty profile block.
        let mut empty_prof_val = JsonValue::parse(sample_thresholds_json()).unwrap();
        if let JsonValue::Object(root) = &mut empty_prof_val
            && let Some(JsonValue::Object(scenarios)) = root.get_mut("scenarios")
            && let Some(JsonValue::Object(stage1)) = scenarios.get_mut("stage1-opening-speed")
        {
            stage1.insert("tor".to_owned(), JsonValue::Object(BTreeMap::new()));
        }
        let empty_prof_json = empty_prof_val.to_canonical_pretty().unwrap();
        let err = ThresholdsConfig::parse_str(&empty_prof_json)
            .expect_err("empty profile block must be rejected");
        assert!(
            err.to_string().contains("empty"),
            "expected empty profile error, got: {err}"
        );

        // 3. Missing read_success_rate reliability metric.
        let mut no_rsr_val = JsonValue::parse(sample_thresholds_json()).unwrap();
        if let JsonValue::Object(root) = &mut no_rsr_val
            && let Some(JsonValue::Object(scenarios)) = root.get_mut("scenarios")
            && let Some(JsonValue::Object(stage1)) = scenarios.get_mut("stage1-opening-speed")
            && let Some(JsonValue::Object(direct)) = stage1.get_mut("direct")
            && let Some(JsonValue::Object(os)) = direct.get_mut("opening_speed")
        {
            os.remove("read_success_rate");
        }
        let no_rsr_json = no_rsr_val.to_canonical_pretty().unwrap();
        let err = ThresholdsConfig::parse_str(&no_rsr_json)
            .expect_err("missing read_success_rate must be rejected");
        assert!(
            err.to_string().contains("read_success_rate"),
            "expected missing read_success_rate error, got: {err}"
        );

        // 4. Programmatically constructed ThresholdsConfig missing Tor cannot bypass compare.
        let mut incomplete = ThresholdsConfig::parse_str(sample_thresholds_json()).unwrap();
        incomplete
            .scenarios
            .get_mut("stage1-opening-speed")
            .unwrap()
            .remove("tor");
        let sha = "a".repeat(64);
        let base = make_report(&sha, [300_000_000; 5], [[100, 100]; 5], [0; 5]);
        let err = compare_scorecards(&base, &base, &incomplete, CompareOptions::default())
            .expect_err("compare must reject incomplete thresholds missing tor");
        assert!(err.to_string().contains("tor"));

        // 5. Extra scenario in candidate omitted from thresholds cannot bypass safety/floor checks.
        let valid_thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).unwrap();
        let mut extra_cand = base.clone();
        let extra_profiles = extra_cand.scenarios["stage1-opening-speed"].clone();
        extra_cand
            .scenarios
            .insert("stage1-uncovered".to_owned(), extra_profiles);
        let err = compare_scorecards(
            &base,
            &extra_cand,
            &valid_thresholds,
            CompareOptions::default(),
        )
        .expect_err("uncovered candidate scenario must be rejected");
        assert!(err.to_string().contains("stage1-uncovered"));
    }

    #[test]
    fn raw_measurements_govern_floor_and_target_boundaries_over_rounded_display_floats() {
        let thresholds = ThresholdsConfig::parse_str(sample_thresholds_json()).expect("thresholds");
        let sha = "a".repeat(64);

        let build_json_report = |p95_display_median: &str,
                                 p95_raw_ns: u64,
                                 rsr_display_median: &str,
                                 rsr_display_worst: &str,
                                 rsr_counts_json: &str| {
            format!(
                r#"{{
  "non_simulated_refs": [],
  "provenance": {{
    "link_profile_sha256": "{}",
    "scenario_manifest_sha256": "{sha}",
    "seed_set_id": "pr-smoke-v1",
    "seeds": [1000, 1001, 1002, 1003, 1004],
    "simulator_version": "0.1.0",
    "suite": "pr_smoke"
  }},
  "scenarios": {{
    "stage1-opening-speed": {{
      "direct": {{
        "dimensions": {{
          "attack_survival": {{ "status": "not_yet_active" }},
          "durability": {{ "status": "not_yet_active" }},
          "ease_of_use": {{ "status": "not_yet_active" }},
          "edit_cost": {{ "status": "not_yet_active" }},
          "fairness": {{ "status": "not_yet_active" }},
          "hosting_cost": {{ "status": "not_yet_active" }},
          "opening_speed": {{
            "metrics": {{
              "read_bandwidth_amplification": {{
                "median": 1.5,
                "p25": 1.5,
                "p75": 1.5,
                "per_seed_bytes": [[150, 100], [150, 100], [150, 100], [150, 100], [150, 100]],
                "unmeasurable": false,
                "worst": 1.5
              }},
              "read_success_rate": {{
                "median": {rsr_display_median},
                "per_seed_counts": {rsr_counts_json},
                "unmeasurable": false,
                "worst": {rsr_display_worst}
              }},
              "ttfp_p50_ms": {{
                "censored": false,
                "median": 100.0,
                "median_ns": 100000000,
                "p25": 100.0,
                "p25_ns": 100000000,
                "p75": 100.0,
                "p75_ns": 100000000,
                "per_seed_censored": [false, false, false, false, false],
                "per_seed_ns": [100000000, 100000000, 100000000, 100000000, 100000000],
                "unmeasurable": false,
                "worst": 100.0,
                "worst_ns": 100000000
              }},
              "ttfp_p95_ms": {{
                "censored": false,
                "median": {p95_display_median},
                "median_ns": {p95_raw_ns},
                "p25": {p95_display_median},
                "p25_ns": {p95_raw_ns},
                "p75": {p95_display_median},
                "p75_ns": {p95_raw_ns},
                "per_seed_censored": [false, false, false, false, false],
                "per_seed_ns": [{p95_raw_ns}, {p95_raw_ns}, {p95_raw_ns}, {p95_raw_ns}, {p95_raw_ns}],
                "unmeasurable": false,
                "worst": {p95_display_median},
                "worst_ns": {p95_raw_ns}
              }}
            }},
            "status": "active"
          }},
          "privacy": {{ "status": "not_yet_active" }}
        }},
        "safety_invariants": {{
          "all_passed": true,
          "corrupt_accepted_count": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }},
          "duplicate_seed_trace_check": {{
            "all_passed": true,
            "per_seed": {{ "1000": true, "1001": true, "1002": true, "1003": true, "1004": true }}
          }},
          "pinned_eviction_count": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }},
          "storage_budget_violations": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }}
        }},
        "trace_fingerprints": {{
          "1000": "{fp}", "1001": "{fp}", "1002": "{fp}", "1003": "{fp}", "1004": "{fp}"
        }}
      }},
      "tor": {{
        "dimensions": {{
          "attack_survival": {{ "status": "not_yet_active" }},
          "durability": {{ "status": "not_yet_active" }},
          "ease_of_use": {{ "status": "not_yet_active" }},
          "edit_cost": {{ "status": "not_yet_active" }},
          "fairness": {{ "status": "not_yet_active" }},
          "hosting_cost": {{ "status": "not_yet_active" }},
          "opening_speed": {{
            "metrics": {{
              "read_bandwidth_amplification": {{
                "median": 1.5,
                "p25": 1.5,
                "p75": 1.5,
                "per_seed_bytes": [[150, 100], [150, 100], [150, 100], [150, 100], [150, 100]],
                "unmeasurable": false,
                "worst": 1.5
              }},
              "read_success_rate": {{
                "median": 1.0,
                "per_seed_counts": [[100, 100], [100, 100], [100, 100], [100, 100], [100, 100]],
                "unmeasurable": false,
                "worst": 1.0
              }},
              "ttfp_p50_ms": {{
                "censored": false,
                "median": 1000.0,
                "median_ns": 1000000000,
                "per_seed_censored": [false, false, false, false, false],
                "per_seed_ns": [1000000000, 1000000000, 1000000000, 1000000000, 1000000000],
                "unmeasurable": false,
                "worst": 1000.0,
                "worst_ns": 1000000000
              }},
              "ttfp_p95_ms": {{
                "censored": false,
                "median": 2000.0,
                "median_ns": 2000000000,
                "per_seed_censored": [false, false, false, false, false],
                "per_seed_ns": [2000000000, 2000000000, 2000000000, 2000000000, 2000000000],
                "unmeasurable": false,
                "worst": 2000.0,
                "worst_ns": 2000000000
              }}
            }},
            "status": "active"
          }},
          "privacy": {{ "status": "not_yet_active" }}
        }},
        "safety_invariants": {{
          "all_passed": true,
          "corrupt_accepted_count": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }},
          "duplicate_seed_trace_check": {{
            "all_passed": true,
            "per_seed": {{ "1000": true, "1001": true, "1002": true, "1003": true, "1004": true }}
          }},
          "pinned_eviction_count": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }},
          "storage_budget_violations": {{ "max": 0, "per_seed": [0, 0, 0, 0, 0], "total": 0 }}
        }},
        "trace_fingerprints": {{
          "1000": "{fp}", "1001": "{fp}", "1002": "{fp}", "1003": "{fp}", "1004": "{fp}"
        }}
      }}
    }}
  }},
  "schema_version": 1
}}"#,
                "b".repeat(64),
                fp = "c".repeat(64),
            )
        };

        let base = ParsedScorecardReport::parse_str(&build_json_report(
            "300.0",
            300_000_000,
            "1.0",
            "1.0",
            "[[100, 100], [100, 100], [100, 100], [100, 100], [100, 100]]",
        ))
        .expect("baseline parses");

        // 1. Raw direct p95 median = 500_000_001 ns (> 500 ms floor), recorded display = 500.0 ms.
        let p95_breach_cand = ParsedScorecardReport::parse_str(&build_json_report(
            "500.0",
            500_000_001,
            "1.0",
            "1.0",
            "[[100, 100], [100, 100], [100, 100], [100, 100], [100, 100]]",
        ))
        .expect("rounded display float within consistency tolerance parses");
        let p95_cmp = compare_scorecards(
            &base,
            &p95_breach_cand,
            &thresholds,
            CompareOptions::default(),
        )
        .expect("comparison executes");
        assert!(!p95_cmp.passed);
        let p95_row = p95_cmp
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "ttfp_p95_ms")
            .unwrap();
        assert_eq!(p95_row.status, MetricStatus::FloorFail);
        assert_eq!(p95_row.candidate_median, Some(500.000001));
        assert!(
            p95_row
                .failure_reason
                .as_deref()
                .is_some_and(|m| m.contains("500.000001 ms")),
            "expected precise failure reason, got: {:?}",
            p95_row.failure_reason
        );

        // 2. Raw read_success_rate worst = 9499999/10000000 (< 0.95 worst_seed_floor),
        //    recorded display worst = 0.95.
        let rsr_worst_cand = ParsedScorecardReport::parse_str(&build_json_report(
            "300.0",
            300_000_000,
            "0.99",
            "0.95",
            "[[9499999, 10000000], [99, 100], [99, 100], [100, 100], [100, 100]]",
        ))
        .expect("rounded worst display float parses");
        let rsr_worst_cmp = compare_scorecards(
            &base,
            &rsr_worst_cand,
            &thresholds,
            CompareOptions::default(),
        )
        .expect("comparison executes");
        assert!(!rsr_worst_cmp.passed);
        let rsr_row = rsr_worst_cmp
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "read_success_rate")
            .unwrap();
        assert_eq!(rsr_row.status, MetricStatus::FloorFail);
        assert!(
            rsr_row
                .failure_reason
                .as_deref()
                .is_some_and(|m| m.contains("worst_seed_floor")),
            "expected worst_seed_floor failure reason, got: {:?}",
            rsr_row.failure_reason
        );

        // 3. Raw read_success_rate median = 9799999/10000000 (< 0.98 floor),
        //    recorded display median = 0.98.
        let rsr_med_cand = ParsedScorecardReport::parse_str(&build_json_report(
            "300.0",
            300_000_000,
            "0.98",
            "0.9799999",
            "[[9799999, 10000000], [9799999, 10000000], [9799999, 10000000], [99, 100], [100, 100]]",
        ))
        .expect("rounded median display float parses");
        let rsr_med_cmp =
            compare_scorecards(&base, &rsr_med_cand, &thresholds, CompareOptions::default())
                .expect("comparison executes");
        assert!(!rsr_med_cmp.passed);
        assert!(rsr_med_cmp.metric_rows.iter().any(|r| {
            r.profile == "direct"
                && r.metric == "read_success_rate"
                && r.status == MetricStatus::FloorFail
        }));

        // 4. Target boundary: raw p95 median = 300_000_001 ns (> 300 ms target, <= 500 ms floor),
        //    recorded display = 300.0 ms -> PASS (not TARGET_MET).
        let target_cand = ParsedScorecardReport::parse_str(&build_json_report(
            "300.0",
            300_000_001,
            "1.0",
            "1.0",
            "[[100, 100], [100, 100], [100, 100], [100, 100], [100, 100]]",
        ))
        .expect("rounded target display float parses");
        let target_cmp =
            compare_scorecards(&base, &target_cand, &thresholds, CompareOptions::default())
                .expect("comparison executes");
        assert!(target_cmp.passed);
        let target_row = target_cmp
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "ttfp_p95_ms")
            .unwrap();
        assert_eq!(target_row.status, MetricStatus::Pass);
    }
}
