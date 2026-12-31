//! ADR 0008 scorecard comparison, provenance enforcement, zero-tolerance
//! safety-invariant checks, deterministic 95% paired bootstrap CIs, paired
//! Wilcoxon signed-rank and diagnostic sign tests, per-profile floor
//! evaluation across Dimensions 1–4, and standardized Markdown diff reporting.
//!
//! Submodules:
//! - `exact`: arbitrary-precision non-negative integer/rational arithmetic,
//!   `DecimalBound`, and lossless `ExactPairedDelta` helpers.
//! - `thresholds`: shared `thresholds.json` schema keys, known metric specs,
//!   `MetricThreshold`, and `ThresholdsConfig` loading and coverage validation.
//! - `report_parser`: canonical JSON scorecard report data models and raw
//!   per-seed metric parsing.
//! - `report_validators`: per-dimension consistency validators for Durability,
//!   Hosting Cost, traffic subfields, and Edit Cost reports.
//! - `json_helpers`: shared strict JSON extraction and numeric/array helpers.
//! - `product`: separate, opt-in ADR 0034 evidence, never an active scorecard.
//! - `stats`: paired per-seed delta summaries, exact Wilcoxon signed-rank and
//!   diagnostic sign tests, and deterministic ChaCha20 95% bootstrap CIs.
//! - `engine`: `compare_scorecards`, scenario/profile coverage enforcement,
//!   provenance mismatch detection, and safety-invariant evaluation.
//! - `render`: Markdown diff rendering, failure collection, canonical JSON
//!   serialization, and breach formatting helpers.

mod engine;
mod exact;
mod json_helpers;
pub(crate) mod product;
mod render;
mod report_parser;
mod report_validators;
mod stats;
#[cfg(test)]
mod tests;
mod thresholds;

use std::fmt;

use crate::scorecard::PRE_SHARDING_OBJECTS_UNIT;

// Re-export the full public `compare` facade from submodules; in a binary
// crate some public types/constants are only referenced via struct fields,
// sibling modules, or `#[cfg(test)]` suites.
#[allow(unused_imports)]
pub use self::engine::{
    CompareOptions, ComparisonReport, InactiveDimensionEntry, MetricComparisonRow,
    ProfileInvariantCheck, compare_scorecards,
};
#[allow(unused_imports)]
pub use self::exact::DecimalBound;
#[allow(unused_imports)]
pub use self::report_parser::{
    ParsedDimension, ParsedDuplicateSeedCheck, ParsedInvariantCounter, ParsedMetricData,
    ParsedProfileEntry, ParsedProvenance, ParsedSafetyInvariants, ParsedScorecardReport,
    ParsedTrafficRawBytes, RawPerSeedValues,
};
#[allow(unused_imports)]
pub use self::stats::{
    PairedDeltaSummary, PairedStatisticalChecks, SignTestResult, StatisticalClassification,
    WilcoxonTestResult,
};
pub(crate) use self::stats::{PairedTest, paired_raw_statistics};
#[cfg(test)]
pub use self::stats::{compute_exact_sign_test, compute_wilcoxon_signed_rank};
#[allow(unused_imports)]
pub use self::thresholds::{
    DimensionMetricThresholds, METRIC_THRESHOLD_ALLOWED_KEYS, MetricThreshold, ProfileThresholds,
    ScenarioThresholds, THRESHOLD_ROOT_ALLOWED_KEYS, ThresholdsConfig,
};

/// Default ADR 0008 bootstrap resample count for 95% paired confidence intervals.
pub const DEFAULT_BOOTSTRAP_RESAMPLES: usize = 10_000;

/// Default pinned analysis seed for deterministic bootstrap CIs (ADR 0008).
pub const DEFAULT_BOOTSTRAP_SEED: u64 = 20_261_223;

/// Minimum paired seed count required before Full ADR statistical
/// classifications (`IMPROVED` / `REGRESSED` / `NOISE`) activate (ADR 0008).
pub const FULL_ADR_MIN_SEEDS: usize = 20;

/// Two-sided significance level for the Full ADR paired Wilcoxon signed-rank
/// gate (ADR 0008).
pub const WILCOXON_ALPHA: f64 = 0.05;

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

/// Supported link profiles in canonical report order (`dual` is additional,
/// never a substitute for `direct` or `tor`).
pub const ALLOWED_PROFILES: [&str; 3] = ["direct", "tor", "dual"];

/// Valid ADR 0008 suite keys accepted under top-level `thresholds.suites`.
pub const ALLOWED_SUITES: [&str; 3] = ["pr_smoke", "full_adr", "holdout"];

/// Link profiles required on every `full_adr` and `holdout` scenario
/// (matching `suite.rs`: `direct`, `tor`, and `dual`).
pub const FULL_AND_HOLDOUT_REQUIRED_PROFILES: [&str; 3] = ["direct", "tor", "dual"];

pub(super) fn required_profiles_for_suite(suite_name: &str) -> &'static [&'static str] {
    match suite_name {
        "full_adr" | "holdout" => &FULL_AND_HOLDOUT_REQUIRED_PROFILES,
        _ => &REQUIRED_PROFILES,
    }
}

/// Mandatory Stage 1 Opening Speed metrics required under every active
/// `(scenario, profile)` Opening Speed block (ADR 0008).
pub const REQUIRED_STAGE1_OPENING_SPEED_METRICS: [&str; 4] = [
    "read_bandwidth_amplification",
    "read_success_rate",
    "ttfp_p50_ms",
    "ttfp_p95_ms",
];

/// Mandatory Stage 2 Durability metrics required under every active
/// `(scenario, profile)` Durability block (ADR 0008).
pub const REQUIRED_STAGE2_DURABILITY_METRICS: [&str; 3] =
    ["data_loss_fraction", "recovery_time_s", "time_below_k2_s"];

/// Mandatory Stage 2 Hosting Cost metrics required under every active
/// `(scenario, profile)` Hosting Cost block (`traffic_gb_per_useful_gb_per_day`
/// is required additionally when `window_days >= 0.25`).
pub const REQUIRED_STAGE2_HOSTING_COST_METRICS: [&str; 2] =
    ["storage_gb_per_useful_gb", "traffic_gb_per_useful_gb"];

/// Mandatory Stage 2 Edit Cost metrics required under every active
/// `(scenario, profile)` Edit Cost block (ADR 0008).
pub const REQUIRED_STAGE2_EDIT_COST_METRICS: [&str; 6] = [
    "bytes_sent_per_edit_p50",
    "bytes_sent_per_edit_p95",
    "edit_propagation_time_p50_s",
    "edit_propagation_time_p95_s",
    "shards_changed_per_edit_p50",
    "shards_changed_per_edit_p95",
];

pub(super) fn canonical_profile_order(name: &str) -> usize {
    match name {
        "direct" => 0,
        "tor" => 1,
        "dual" => 2,
        _ => 3,
    }
}

pub(super) fn canonical_dimension_order(name: &str) -> usize {
    ALL_DIMENSIONS
        .iter()
        .position(|(d, _)| *d == name)
        .unwrap_or(ALL_DIMENSIONS.len())
}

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
    Seconds,
    Rate,
    Ratio,
    GbPerUsefulGb,
    GbPerUsefulGbPerDay,
    Bytes,
    ObjectsPreSharding,
    Shards,
    Count,
}

impl MetricUnit {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Milliseconds => "ms",
            Self::Seconds => "s",
            Self::Rate => "rate",
            Self::Ratio => "ratio",
            Self::GbPerUsefulGb => "GB/GB",
            Self::GbPerUsefulGbPerDay => "GB/GB/day",
            Self::Bytes => "bytes",
            Self::ObjectsPreSharding => PRE_SHARDING_OBJECTS_UNIT,
            Self::Shards => "shards",
            Self::Count => "count",
        }
    }

    pub(super) fn parse(raw: &str, ctx: &str) -> Result<Self, CompareError> {
        match raw {
            "ms" => Ok(Self::Milliseconds),
            "s" => Ok(Self::Seconds),
            "rate" => Ok(Self::Rate),
            "ratio" => Ok(Self::Ratio),
            "GB/GB" => Ok(Self::GbPerUsefulGb),
            "GB/GB/day" => Ok(Self::GbPerUsefulGbPerDay),
            "bytes" => Ok(Self::Bytes),
            "objects_pre_sharding" => Ok(Self::ObjectsPreSharding),
            "shards" => Ok(Self::Shards),
            "count" => Ok(Self::Count),
            other => Err(CompareError::invalid(format!(
                "{ctx}: unsupported unit '{other}' (expected 'ms', 's', 'rate', 'ratio', 'GB/GB', 'GB/GB/day', 'bytes', 'objects_pre_sharding', 'shards', or 'count')"
            ))),
        }
    }

    #[must_use]
    pub fn format_value(self, value: f64) -> String {
        match self {
            Self::Milliseconds => format!("{value:.2} ms"),
            Self::Seconds => format!("{value:.2} s"),
            Self::Rate => format!("{:.2}%", value * 100.0),
            Self::Ratio => format!("{value:.3}x"),
            Self::GbPerUsefulGb => format!("{value:.3} GB/GB"),
            Self::GbPerUsefulGbPerDay => format!("{value:.3} GB/GB/day"),
            Self::Bytes => format!("{value:.0} B"),
            Self::ObjectsPreSharding => format!("{value:.0} obj"),
            Self::Shards => format!("{value:.0} shards"),
            Self::Count => format!("{value:.0}"),
        }
    }

    #[must_use]
    pub fn format_delta(self, delta: f64) -> String {
        match self {
            Self::Milliseconds => format!("{delta:+.2} ms"),
            Self::Seconds => format!("{delta:+.2} s"),
            Self::Rate => format!("{delta:+.2} pp"),
            Self::Ratio => format!("{delta:+.3}x"),
            Self::GbPerUsefulGb => format!("{delta:+.3} GB/GB"),
            Self::GbPerUsefulGbPerDay => format!("{delta:+.3} GB/GB/day"),
            Self::Bytes => format!("{delta:+.0} B"),
            Self::ObjectsPreSharding => format!("{delta:+.0} obj"),
            Self::Shards => format!("{delta:+.0} shards"),
            Self::Count => format!("{delta:+.0}"),
        }
    }

    #[must_use]
    pub fn format_magnitude(self, value: f64) -> String {
        match self {
            Self::Rate => format!("{:.2} pp", value * 100.0),
            other => other.format_value(value),
        }
    }

    #[must_use]
    pub fn format_delta_scalar(self, delta: f64) -> String {
        match self {
            Self::Milliseconds | Self::Seconds | Self::Rate => format!("{delta:+.2}"),
            Self::Ratio | Self::GbPerUsefulGb | Self::GbPerUsefulGbPerDay => {
                format!("{delta:+.3}")
            }
            Self::Bytes | Self::ObjectsPreSharding | Self::Shards | Self::Count => {
                format!("{delta:+.0}")
            }
        }
    }
}

/// Exact raw per-seed JSON representation expected for a metric so
/// incompatible units or formulas cannot silently pass comparison.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RawMetricKind {
    DurationNsMs,
    DurationNsSecs,
    RatioCounts,
    RatioBytes,
    WideRatioByteNs,
    ScalarCounts,
    ScalarBytes,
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

    pub(super) fn parse(raw: &str, ctx: &str) -> Result<Self, CompareError> {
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
