//! ADR 0008 scorecard comparison, provenance enforcement, zero-tolerance
//! safety-invariant checks, deterministic 95% paired bootstrap CIs, paired
//! Wilcoxon signed-rank and diagnostic sign tests, per-profile floor
//! evaluation across Dimensions 1–4, and standardized Markdown diff reporting.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::fs;
use std::path::Path;

use collective_runtime::{ChaCha20Rng, DeterministicRng};
use sha2::{Digest, Sha256};

use crate::json::{JsonError, JsonValue};
use crate::scorecard::{
    MIN_STEADY_STATE_WINDOW_NS, NANOS_PER_DAY, PRE_SHARDING_OBJECTS_UNIT, RatioMetricSummary,
    RatioPair, RatioPairU128, SCORECARD_SCHEMA_VERSION, ScalarU64MetricSummary,
    WideRatioMetricSummary, nanos_to_ms, nanos_to_secs, nearest_rank_index, nearest_rank_u64,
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

/// Exact 128-bit permutation DP ceiling for the Wilcoxon signed-rank test
/// (covers all PR Smoke `n = 5`, Holdout `n = 10..20`, and Full ADR
/// `n = 20..64` runs with exact mid-rank tie handling; larger `m` uses a
/// tie-corrected normal approximation with continuity correction).
const EXACT_WILCOXON_MAX_NONZERO: usize = 64;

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

fn required_profiles_for_suite(suite_name: &str) -> &'static [&'static str] {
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

fn canonical_profile_order(name: &str) -> usize {
    match name {
        "direct" => 0,
        "tor" => 1,
        "dual" => 2,
        _ => 3,
    }
}

fn canonical_dimension_order(name: &str) -> usize {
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

    fn parse(raw: &str, ctx: &str) -> Result<Self, CompareError> {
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

#[derive(Clone, Copy, Debug)]
struct KnownMetricSpec {
    direction: MetricDirection,
    allowed_units: &'static [MetricUnit],
    raw_kind: RawMetricKind,
    requires_worst_seed_floor: bool,
    requires_explicit_unit: bool,
    forbids_zero_raw_value: bool,
}

fn known_metric_spec(dim_name: &str, metric_name: &str) -> Option<KnownMetricSpec> {
    match (dim_name, metric_name) {
        ("opening_speed", "ttfp_p50_ms" | "ttfp_p95_ms" | "ttfp_p99_ms") => Some(KnownMetricSpec {
            direction: MetricDirection::LowerIsBetter,
            allowed_units: &[MetricUnit::Milliseconds],
            raw_kind: RawMetricKind::DurationNsMs,
            requires_worst_seed_floor: false,
            requires_explicit_unit: false,
            forbids_zero_raw_value: false,
        }),
        ("opening_speed", "read_success_rate") => Some(KnownMetricSpec {
            direction: MetricDirection::HigherIsBetter,
            allowed_units: &[MetricUnit::Rate],
            raw_kind: RawMetricKind::RatioCounts,
            requires_worst_seed_floor: true,
            requires_explicit_unit: false,
            forbids_zero_raw_value: false,
        }),
        ("opening_speed", "read_bandwidth_amplification") => Some(KnownMetricSpec {
            direction: MetricDirection::LowerIsBetter,
            allowed_units: &[MetricUnit::Ratio],
            raw_kind: RawMetricKind::RatioBytes,
            requires_worst_seed_floor: false,
            requires_explicit_unit: false,
            forbids_zero_raw_value: false,
        }),
        ("durability", "data_loss_fraction") => Some(KnownMetricSpec {
            direction: MetricDirection::LowerIsBetter,
            allowed_units: &[MetricUnit::Rate],
            raw_kind: RawMetricKind::RatioBytes,
            requires_worst_seed_floor: true,
            requires_explicit_unit: false,
            forbids_zero_raw_value: false,
        }),
        ("durability", "recovery_time_s" | "time_below_k2_s") => Some(KnownMetricSpec {
            direction: MetricDirection::LowerIsBetter,
            allowed_units: &[MetricUnit::Seconds],
            raw_kind: RawMetricKind::DurationNsSecs,
            requires_worst_seed_floor: false,
            requires_explicit_unit: false,
            forbids_zero_raw_value: false,
        }),
        ("hosting_cost", "storage_gb_per_useful_gb" | "traffic_gb_per_useful_gb") => {
            Some(KnownMetricSpec {
                direction: MetricDirection::LowerIsBetter,
                allowed_units: &[MetricUnit::GbPerUsefulGb, MetricUnit::Ratio],
                raw_kind: RawMetricKind::WideRatioByteNs,
                requires_worst_seed_floor: false,
                requires_explicit_unit: false,
                forbids_zero_raw_value: false,
            })
        }
        ("hosting_cost", "traffic_gb_per_useful_gb_per_day") => Some(KnownMetricSpec {
            direction: MetricDirection::LowerIsBetter,
            allowed_units: &[MetricUnit::GbPerUsefulGbPerDay],
            raw_kind: RawMetricKind::WideRatioByteNs,
            requires_worst_seed_floor: false,
            requires_explicit_unit: false,
            forbids_zero_raw_value: false,
        }),
        ("edit_cost", "shards_changed_per_edit_p50" | "shards_changed_per_edit_p95") => {
            Some(KnownMetricSpec {
                direction: MetricDirection::LowerIsBetter,
                allowed_units: &[MetricUnit::ObjectsPreSharding, MetricUnit::Shards],
                raw_kind: RawMetricKind::ScalarCounts,
                requires_worst_seed_floor: false,
                requires_explicit_unit: true,
                forbids_zero_raw_value: true,
            })
        }
        ("edit_cost", "bytes_sent_per_edit_p50" | "bytes_sent_per_edit_p95") => {
            Some(KnownMetricSpec {
                direction: MetricDirection::LowerIsBetter,
                allowed_units: &[MetricUnit::Bytes],
                raw_kind: RawMetricKind::ScalarBytes,
                requires_worst_seed_floor: false,
                requires_explicit_unit: false,
                forbids_zero_raw_value: false,
            })
        }
        ("edit_cost", "edit_propagation_time_p50_s" | "edit_propagation_time_p95_s") => {
            Some(KnownMetricSpec {
                direction: MetricDirection::LowerIsBetter,
                allowed_units: &[MetricUnit::Seconds],
                raw_kind: RawMetricKind::DurationNsSecs,
                requires_worst_seed_floor: false,
                requires_explicit_unit: false,
                forbids_zero_raw_value: false,
            })
        }
        _ => None,
    }
}

fn is_stage1_to_2_dimension(dim_name: &str) -> bool {
    matches!(
        dim_name,
        "opening_speed" | "durability" | "hosting_cost" | "edit_cost"
    )
}

fn validate_threshold_against_spec(
    dim_name: &str,
    metric_name: &str,
    threshold: &MetricThreshold,
    ctx: &str,
) -> Result<(), CompareError> {
    if let Some(spec) = known_metric_spec(dim_name, metric_name) {
        if threshold.direction != spec.direction {
            return Err(CompareError::invalid(format!(
                "{ctx}.direction: expected '{}' for {dim_name}.{metric_name}, found '{}'",
                spec.direction.as_str(),
                threshold.direction.as_str()
            )));
        }
        if !spec.allowed_units.contains(&threshold.unit) {
            let expected: Vec<&str> = spec.allowed_units.iter().map(|u| u.as_str()).collect();
            return Err(CompareError::invalid(format!(
                "{ctx}.unit: incompatible unit '{}' for {dim_name}.{metric_name} (expected one of {:?})",
                threshold.unit.as_str(),
                expected
            )));
        }
        if spec.requires_worst_seed_floor && threshold.worst_seed_floor.is_none() {
            return Err(CompareError::invalid(format!(
                "{ctx}: reliability metric '{metric_name}' must declare 'worst_seed_floor' per ADR 0008"
            )));
        }
    } else if is_stage1_to_2_dimension(dim_name) {
        return Err(CompareError::invalid(format!(
            "{ctx}: unrecognized metric '{metric_name}' under dimension '{dim_name}'"
        )));
    }
    Ok(())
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

/// Arbitrary-precision non-negative integer (little-endian base `2^64` limbs,
/// no trailing zero limbs) for exact decimal and rational practical-effect
/// comparisons without floating-point rounding drift.
#[derive(Clone, Debug, PartialEq, Eq)]
struct BigUint {
    limbs: Vec<u64>,
}

impl BigUint {
    fn zero() -> Self {
        Self { limbs: Vec::new() }
    }

    fn is_zero(&self) -> bool {
        self.limbs.is_empty()
    }

    fn trim(&mut self) {
        while self.limbs.last() == Some(&0) {
            self.limbs.pop();
        }
    }

    fn from_u64(v: u64) -> Self {
        if v == 0 {
            Self::zero()
        } else {
            Self { limbs: vec![v] }
        }
    }

    fn from_u128(v: u128) -> Self {
        let mut out = Self {
            limbs: vec![v as u64, (v >> 64) as u64],
        };
        out.trim();
        out
    }

    fn from_u256(v: [u64; 4]) -> Self {
        let mut out = Self { limbs: v.to_vec() };
        out.trim();
        out
    }

    fn mul_u64(&self, rhs: u64) -> Self {
        if self.is_zero() || rhs == 0 {
            return Self::zero();
        }
        let mut limbs = Vec::with_capacity(self.limbs.len() + 1);
        let mut carry = 0u128;
        for &limb in &self.limbs {
            let prod = u128::from(limb) * u128::from(rhs) + carry;
            limbs.push(prod as u64);
            carry = prod >> 64;
        }
        if carry > 0 {
            limbs.push(carry as u64);
        }
        Self { limbs }
    }

    fn add_u64(&mut self, rhs: u64) {
        if rhs == 0 {
            return;
        }
        let mut carry = u128::from(rhs);
        for limb in &mut self.limbs {
            let sum = u128::from(*limb) + carry;
            *limb = sum as u64;
            carry = sum >> 64;
            if carry == 0 {
                return;
            }
        }
        if carry > 0 {
            self.limbs.push(carry as u64);
        }
    }

    fn mul(&self, rhs: &Self) -> Self {
        if self.is_zero() || rhs.is_zero() {
            return Self::zero();
        }
        let mut limbs = vec![0u64; self.limbs.len() + rhs.limbs.len()];
        for (i, &a) in self.limbs.iter().enumerate() {
            let mut carry = 0u128;
            for (j, &b) in rhs.limbs.iter().enumerate() {
                let prod = u128::from(a) * u128::from(b) + u128::from(limbs[i + j]) + carry;
                limbs[i + j] = prod as u64;
                carry = prod >> 64;
            }
            limbs[i + rhs.limbs.len()] = carry as u64;
        }
        let mut out = Self { limbs };
        out.trim();
        out
    }

    fn pow10(mut exp: u32) -> Self {
        let mut result = Self::from_u64(1);
        let mut base = Self::from_u64(10);
        while exp > 0 {
            if exp & 1 == 1 {
                result = result.mul(&base);
            }
            exp >>= 1;
            if exp > 0 {
                base = base.mul(&base);
            }
        }
        result
    }

    /// Return `(mantissa, bit_exponent)` using the top 1–2 limbs so large
    /// integers convert to `f64` ratios without intermediate overflow.
    fn top_mantissa_and_exp2(&self) -> (f64, i32) {
        const TWO_64: f64 = 18_446_744_073_709_551_616.0;
        match self.limbs.len() {
            0 => (0.0, 0),
            1 => (self.limbs[0] as f64, 0),
            k => {
                let hi = self.limbs[k - 1] as f64;
                let lo = self.limbs[k - 2] as f64;
                (hi * TWO_64 + lo, ((k - 2) * 64) as i32)
            }
        }
    }
}

impl Ord for BigUint {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match self.limbs.len().cmp(&other.limbs.len()) {
            std::cmp::Ordering::Equal => {
                for idx in (0..self.limbs.len()).rev() {
                    match self.limbs[idx].cmp(&other.limbs[idx]) {
                        std::cmp::Ordering::Equal => {}
                        ord => return ord,
                    }
                }
                std::cmp::Ordering::Equal
            }
            ord => ord,
        }
    }
}

impl PartialOrd for BigUint {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Exact non-negative rational `num / den` (`den > 0`).
#[derive(Clone, Debug)]
struct ExactNonNegRational {
    num: BigUint,
    den: BigUint,
}

impl ExactNonNegRational {
    fn zero() -> Self {
        Self {
            num: BigUint::zero(),
            den: BigUint::from_u64(1),
        }
    }

    fn new(num: BigUint, den: BigUint) -> Self {
        debug_assert!(
            !den.is_zero(),
            "ExactNonNegRational denominator must be > 0"
        );
        if num.is_zero() {
            Self::zero()
        } else {
            Self { num, den }
        }
    }

    fn is_zero(&self) -> bool {
        self.num.is_zero()
    }

    fn mul(&self, other: &Self) -> Self {
        if self.is_zero() || other.is_zero() {
            Self::zero()
        } else {
            Self {
                num: self.num.mul(&other.num),
                den: self.den.mul(&other.den),
            }
        }
    }

    fn cmp_val(&self, other: &Self) -> std::cmp::Ordering {
        self.num.mul(&other.den).cmp(&other.num.mul(&self.den))
    }

    fn to_f64(&self) -> f64 {
        if self.num.is_zero() {
            return 0.0;
        }
        let (mn, en) = self.num.top_mantissa_and_exp2();
        let (md, ed) = self.den.top_mantissa_and_exp2();
        let ratio = mn / md;
        let exp_diff = en - ed;
        if exp_diff == 0 {
            ratio
        } else if exp_diff > 1100 {
            f64::INFINITY
        } else if exp_diff < -1150 {
            0.0
        } else {
            let half = exp_diff / 2;
            ratio * 2.0_f64.powi(half) * 2.0_f64.powi(exp_diff - half)
        }
    }
}

impl PartialEq for ExactNonNegRational {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_val(other).is_eq()
    }
}

impl Eq for ExactNonNegRational {}

/// Non-negative configured decimal bound preserving both its exact rational
/// value for practical-effect clearance and its finite `f64` value for display
/// and canonical JSON serialization.
#[derive(Clone, Debug)]
pub struct DecimalBound {
    display: f64,
    exact: ExactNonNegRational,
}

impl PartialEq for DecimalBound {
    fn eq(&self, other: &Self) -> bool {
        self.exact == other.exact
    }
}

impl DecimalBound {
    const MAX_DECIMAL_DIGITS: usize = 1024;
    const MAX_ABS_EXP10: i64 = 1024;

    /// Parse a non-negative RFC 8259 decimal literal into an exact rational
    /// bound paired with its display `f64`.
    pub fn from_decimal_str(raw: &str, display: f64, ctx: &str) -> Result<Self, CompareError> {
        if !display.is_finite() {
            return Err(CompareError::invalid(format!(
                "{ctx}: number must be finite"
            )));
        }
        let trimmed = raw.trim();
        let (negative, unsigned) = match trimmed.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, trimmed),
        };
        let (mantissa_str, exp_str) = match unsigned.find(['e', 'E']) {
            Some(pos) => (&unsigned[..pos], Some(&unsigned[pos + 1..])),
            None => (unsigned, None),
        };
        let (int_part, frac_part) = match mantissa_str.find('.') {
            Some(pos) => (&mantissa_str[..pos], &mantissa_str[pos + 1..]),
            None => (mantissa_str, ""),
        };
        if int_part.is_empty()
            || !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(CompareError::invalid(format!(
                "{ctx}: invalid decimal literal '{raw}'"
            )));
        }

        let mut digits = Vec::with_capacity(int_part.len() + frac_part.len());
        digits.extend_from_slice(int_part.as_bytes());
        digits.extend_from_slice(frac_part.as_bytes());

        let first_nz = digits.iter().position(|&b| b != b'0');
        let Some(start) = first_nz else {
            // Exact zero (including "-0.0").
            return Ok(Self {
                display: 0.0,
                exact: ExactNonNegRational::zero(),
            });
        };
        if negative {
            return Err(CompareError::invalid(format!("{ctx} must be >= 0")));
        }

        let mut end = digits.len();
        let mut trailing_zeros = 0i64;
        while end > start && digits[end - 1] == b'0' {
            end -= 1;
            trailing_zeros += 1;
        }
        let sig_digits = &digits[start..end];
        if sig_digits.len() > Self::MAX_DECIMAL_DIGITS {
            return Err(CompareError::invalid(format!(
                "{ctx}: decimal literal '{raw}' exceeds maximum supported precision ({} digits)",
                Self::MAX_DECIMAL_DIGITS
            )));
        }

        let explicit_exp: i64 = match exp_str {
            Some(es) => es.parse::<i64>().map_err(|_| {
                CompareError::invalid(format!(
                    "{ctx}: invalid exponent in decimal literal '{raw}'"
                ))
            })?,
            None => 0,
        };
        let frac_len = i64::try_from(frac_part.len())
            .map_err(|_| CompareError::invalid(format!("{ctx}: exponent overflow in '{raw}'")))?;
        let total_exp = explicit_exp
            .checked_sub(frac_len)
            .and_then(|v| v.checked_add(trailing_zeros))
            .ok_or_else(|| CompareError::invalid(format!("{ctx}: exponent overflow in '{raw}'")))?;
        if !(-Self::MAX_ABS_EXP10..=Self::MAX_ABS_EXP10).contains(&total_exp) {
            return Err(CompareError::invalid(format!(
                "{ctx}: decimal exponent {total_exp} in '{raw}' exceeds supported range [-{}, {}]",
                Self::MAX_ABS_EXP10,
                Self::MAX_ABS_EXP10
            )));
        }

        let mut mantissa = BigUint::zero();
        for &b in sig_digits {
            mantissa = mantissa.mul_u64(10);
            mantissa.add_u64(u64::from(b - b'0'));
        }
        let exp_mag = total_exp.unsigned_abs() as u32;
        let exact = if total_exp >= 0 {
            ExactNonNegRational::new(mantissa.mul(&BigUint::pow10(exp_mag)), BigUint::from_u64(1))
        } else {
            ExactNonNegRational::new(mantissa, BigUint::pow10(exp_mag))
        };

        Ok(Self {
            display: if display == 0.0 { 0.0 } else { display },
            exact,
        })
    }

    #[cfg(test)]
    pub fn from_f64(value: f64) -> Result<Self, CompareError> {
        if !value.is_finite() {
            return Err(CompareError::invalid("decimal bound must be finite"));
        }
        if value < 0.0 {
            return Err(CompareError::invalid("decimal bound must be >= 0"));
        }
        let clean = if value == 0.0 { 0.0 } else { value };
        let raw = format!("{clean:e}");
        Self::from_decimal_str(&raw, clean, "decimal_bound")
    }

    #[must_use]
    pub const fn as_f64(&self) -> f64 {
        self.display
    }
}

/// Canonical allowed top-level keys in `scorecard/thresholds.json`, shared by
/// `compare`, `record`, and `history`.
pub const THRESHOLD_ROOT_ALLOWED_KEYS: &[&str] = &[
    "schema_version",
    "active_stage",
    "description",
    "bootstrap_resamples",
    "bootstrap_seed",
    "dimensions",
    "safety_invariants",
    "suites",
    "scenarios",
];

/// Canonical allowed per-metric keys in `scorecard/thresholds.json`, shared by
/// `compare`, `record`, and `history`.
pub const METRIC_THRESHOLD_ALLOWED_KEYS: &[&str] = &[
    "direction",
    "unit",
    "definition_id",
    "amendment",
    "rebaseline_id",
    "floor",
    "worst_seed_floor",
    "target",
    "min_practical_effect_abs",
    "min_practical_effect_rel",
    "notes",
];

/// Per-`(scenario, profile, dimension, metric)` threshold configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct MetricThreshold {
    pub direction: MetricDirection,
    pub unit: MetricUnit,
    pub definition_id: Option<String>,
    pub amendment: Option<String>,
    pub rebaseline_id: Option<String>,
    pub floor: f64,
    pub worst_seed_floor: Option<f64>,
    pub target: f64,
    pub min_practical_effect_abs: Option<DecimalBound>,
    pub min_practical_effect_rel: Option<DecimalBound>,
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
    pub suites: Option<BTreeMap<String, Vec<String>>>,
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
        reject_unknown_keys(obj, "thresholds root", THRESHOLD_ROOT_ALLOWED_KEYS)?;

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
                        let threshold =
                            parse_metric_threshold(dim_name, metric_name, metric_val, &mctx)?;
                        metric_map.insert(metric_name.clone(), threshold);
                    }
                    dim_map.insert(dim_name.clone(), metric_map);
                }
                profiles_map.insert(profile_name.clone(), dim_map);
            }
            scenarios.insert(scenario_name.clone(), profiles_map);
        }

        let suites = match obj.get("suites") {
            None | Some(JsonValue::Null) => None,
            Some(val) => {
                let suites_obj = require_object(val, "suites")?;
                if suites_obj.is_empty() {
                    return Err(CompareError::invalid(
                        "suites: must declare at least one suite when present",
                    ));
                }
                let mut parsed_suites = BTreeMap::new();
                for (suite_name, suite_val) in suites_obj {
                    if !ALLOWED_SUITES.contains(&suite_name.as_str()) {
                        return Err(CompareError::invalid(format!(
                            "suites: unsupported suite '{suite_name}' (expected one of {ALLOWED_SUITES:?})"
                        )));
                    }
                    let sctx = format!("suites.{suite_name}");
                    let arr = require_array(suite_val, &sctx)?;
                    if arr.is_empty() {
                        return Err(CompareError::invalid(format!(
                            "{sctx}: must declare at least one scenario"
                        )));
                    }
                    let mut scenario_list = Vec::with_capacity(arr.len());
                    for (idx, item) in arr.iter().enumerate() {
                        let scenario_name = item.as_str().ok_or_else(|| {
                            CompareError::invalid(format!(
                                "{sctx}[{idx}]: expected scenario name string, found {}",
                                item.type_name()
                            ))
                        })?;
                        if scenario_name.trim().is_empty() {
                            return Err(CompareError::invalid(format!(
                                "{sctx}[{idx}]: scenario name must not be empty"
                            )));
                        }
                        scenario_list.push(scenario_name.to_owned());
                    }
                    parsed_suites.insert(suite_name.clone(), scenario_list);
                }
                Some(parsed_suites)
            }
        };

        let config = Self {
            active_stage,
            description,
            bootstrap_resamples,
            bootstrap_seed,
            dimensions,
            safety_invariants,
            suites,
            scenarios,
        };
        config.validate_coverage()?;
        Ok(config)
    }

    /// Resolve the exact canonical set of scenario names expected for
    /// `suite_name`.
    ///
    /// When `suites` is declared, returns the exact scenario partition for
    /// `suite_name` (failing if `suite_name` is undeclared). When `suites` is
    /// absent, returns all scenarios in `self.scenarios` (preserving legacy
    /// single-suite 1:1 behavior).
    pub fn expected_scenarios_for_suite<'a>(
        &'a self,
        suite_name: &str,
    ) -> Result<BTreeSet<&'a str>, CompareError> {
        match &self.suites {
            Some(suites) => {
                let Some(scenario_list) = suites.get(suite_name) else {
                    let declared: Vec<&str> = suites.keys().map(String::as_str).collect();
                    return Err(CompareError::invalid(format!(
                        "thresholds.suites does not declare suite '{suite_name}' (declared suites: {declared:?})"
                    )));
                };
                Ok(scenario_list.iter().map(String::as_str).collect())
            }
            None => Ok(self.scenarios.keys().map(String::as_str).collect()),
        }
    }

    /// Verify that zero-tolerance safety invariants cannot be weakened, that
    /// every declared scenario covers both required link profiles (`direct` and
    /// `tor`, with optional `dual` scored separately — and `dual` mandatory on
    /// `full_adr` and `holdout` suites when `suites` is declared), that
    /// profiles within a scenario declare matching active dimensions with all
    /// required metrics (including `worst_seed_floor` on reliability metrics),
    /// and that every active rollout dimension is covered across the suite (and
    /// independently within each declared suite when `suites` is present) per
    /// ADR 0008.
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

        let mut suite_covered_dimensions: BTreeSet<String> = BTreeSet::new();

        for (scenario_name, profiles) in &self.scenarios {
            let sctx = format!("scenarios.{scenario_name}");
            for required_profile in REQUIRED_PROFILES {
                if !profiles.contains_key(required_profile) {
                    return Err(CompareError::invalid(format!(
                        "{sctx}: missing required ADR 0008 link profile '{required_profile}' (every network scenario requires both 'direct' and 'tor'; 'dual' is additional, never a substitute)"
                    )));
                }
            }
            for profile_name in profiles.keys() {
                if !ALLOWED_PROFILES.contains(&profile_name.as_str()) {
                    return Err(CompareError::invalid(format!(
                        "{sctx}: unsupported link profile '{profile_name}' (expected one of {ALLOWED_PROFILES:?})"
                    )));
                }
            }

            let reference_dims: BTreeSet<&String> = profiles["direct"].keys().collect();
            if reference_dims.is_empty() {
                return Err(CompareError::invalid(format!(
                    "{sctx}.direct: profile threshold block must not be empty"
                )));
            }

            for (profile_name, dims) in profiles {
                let pctx = format!("{sctx}.{profile_name}");
                if dims.is_empty() {
                    return Err(CompareError::invalid(format!(
                        "{pctx}: profile threshold block must not be empty"
                    )));
                }
                let this_dims: BTreeSet<&String> = dims.keys().collect();
                if this_dims != reference_dims {
                    return Err(CompareError::invalid(format!(
                        "{pctx}: active dimensions ({this_dims:?}) must match '{sctx}.direct' ({reference_dims:?})"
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
                    for (metric_name, threshold) in metrics {
                        validate_threshold_against_spec(
                            dim_name,
                            metric_name,
                            threshold,
                            &format!("{pctx}.{dim_name}.{metric_name}"),
                        )?;
                    }
                    validate_required_dimension_metrics(dim_name, metrics, &pctx)?;
                    suite_covered_dimensions.insert(dim_name.clone());
                }
            }
        }

        if let Some(suites) = &self.suites {
            if suites.is_empty() {
                return Err(CompareError::invalid(
                    "suites: must declare at least one suite when present",
                ));
            }
            let mut assigned: BTreeMap<&str, &str> = BTreeMap::new();
            for (suite_name, scenario_names) in suites {
                if !ALLOWED_SUITES.contains(&suite_name.as_str()) {
                    return Err(CompareError::invalid(format!(
                        "suites: unsupported suite '{suite_name}' (expected one of {ALLOWED_SUITES:?})"
                    )));
                }
                if scenario_names.is_empty() {
                    return Err(CompareError::invalid(format!(
                        "suites.{suite_name}: must declare at least one scenario"
                    )));
                }
                let suite_required_profiles = required_profiles_for_suite(suite_name);
                let mut per_suite_covered: BTreeSet<&str> = BTreeSet::new();

                for scenario_name in scenario_names {
                    if scenario_name.trim().is_empty() {
                        return Err(CompareError::invalid(format!(
                            "suites.{suite_name}: scenario name must not be empty"
                        )));
                    }
                    if let Some(prev_suite) =
                        assigned.insert(scenario_name.as_str(), suite_name.as_str())
                    {
                        if prev_suite == suite_name {
                            return Err(CompareError::invalid(format!(
                                "suites.{suite_name}: duplicate scenario '{scenario_name}'"
                            )));
                        }
                        return Err(CompareError::invalid(format!(
                            "suites.{suite_name}: scenario '{scenario_name}' already assigned to suite '{prev_suite}' (thresholds.suites must cleanly partition thresholds.scenarios)"
                        )));
                    }
                    let Some(profiles) = self.scenarios.get(scenario_name) else {
                        return Err(CompareError::invalid(format!(
                            "suites.{suite_name}: unknown scenario '{scenario_name}' not found in thresholds.scenarios"
                        )));
                    };
                    for &req_profile in suite_required_profiles {
                        if !profiles.contains_key(req_profile) {
                            return Err(CompareError::invalid(format!(
                                "scenarios.{scenario_name}: missing required link profile '{req_profile}' for suite '{suite_name}'"
                            )));
                        }
                    }
                    for dim_name in profiles["direct"].keys() {
                        per_suite_covered.insert(dim_name.as_str());
                    }
                }

                for &active_dim in &active_dimensions {
                    if !per_suite_covered.contains(active_dim) {
                        return Err(CompareError::invalid(format!(
                            "suites.{suite_name}: suite is missing active dimension '{active_dim}' (active_stage={}); every active dimension must be covered by at least one scenario in suite '{suite_name}'",
                            self.active_stage
                        )));
                    }
                }
            }

            for scenario_name in self.scenarios.keys() {
                if !assigned.contains_key(scenario_name.as_str()) {
                    return Err(CompareError::invalid(format!(
                        "scenarios.{scenario_name}: scenario is not assigned to any suite in thresholds.suites (thresholds.suites must cleanly partition thresholds.scenarios)"
                    )));
                }
            }
        } else {
            for &active_dim in &active_dimensions {
                if !suite_covered_dimensions.contains(active_dim) {
                    return Err(CompareError::invalid(format!(
                        "scenarios: suite is missing active dimension '{active_dim}' (active_stage={}); every active dimension must be covered by at least one scenario across the suite",
                        self.active_stage
                    )));
                }
            }
        }

        Ok(())
    }
}

fn validate_required_dimension_metrics(
    dim_name: &str,
    metrics: &DimensionMetricThresholds,
    pctx: &str,
) -> Result<(), CompareError> {
    match dim_name {
        "opening_speed" => {
            for required_metric in REQUIRED_STAGE1_OPENING_SPEED_METRICS {
                let Some(threshold) = metrics.get(required_metric) else {
                    return Err(CompareError::invalid(format!(
                        "{pctx}.opening_speed: missing required Stage 1 metric '{required_metric}'"
                    )));
                };
                if required_metric == "read_success_rate" && threshold.worst_seed_floor.is_none() {
                    return Err(CompareError::invalid(format!(
                        "{pctx}.opening_speed.read_success_rate: must declare 'worst_seed_floor' per ADR 0008"
                    )));
                }
            }
        }
        "durability" => {
            for required_metric in REQUIRED_STAGE2_DURABILITY_METRICS {
                let Some(threshold) = metrics.get(required_metric) else {
                    return Err(CompareError::invalid(format!(
                        "{pctx}.durability: missing required Stage 2 metric '{required_metric}'"
                    )));
                };
                if required_metric == "data_loss_fraction" && threshold.worst_seed_floor.is_none() {
                    return Err(CompareError::invalid(format!(
                        "{pctx}.durability.data_loss_fraction: must declare 'worst_seed_floor' per ADR 0008"
                    )));
                }
            }
        }
        "hosting_cost" => {
            for required_metric in REQUIRED_STAGE2_HOSTING_COST_METRICS {
                if !metrics.contains_key(required_metric) {
                    return Err(CompareError::invalid(format!(
                        "{pctx}.hosting_cost: missing required Stage 2 metric '{required_metric}'"
                    )));
                }
            }
        }
        "edit_cost" => {
            for required_metric in REQUIRED_STAGE2_EDIT_COST_METRICS {
                if !metrics.contains_key(required_metric) {
                    return Err(CompareError::invalid(format!(
                        "{pctx}.edit_cost: missing required Stage 2 metric '{required_metric}'"
                    )));
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn parse_metric_threshold(
    dim_name: &str,
    metric_name: &str,
    val: &JsonValue,
    ctx: &str,
) -> Result<MetricThreshold, CompareError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(obj, ctx, METRIC_THRESHOLD_ALLOWED_KEYS)?;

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
    let definition_id = optional_non_empty_str(obj, "definition_id", ctx)?.map(str::to_owned);
    let amendment = optional_non_empty_str(obj, "amendment", ctx)?.map(str::to_owned);
    let rebaseline_id = optional_non_empty_str(obj, "rebaseline_id", ctx)?.map(str::to_owned);
    let floor = require_finite_f64(obj, "floor", ctx)?;
    let worst_seed_floor = optional_finite_f64(obj, "worst_seed_floor", ctx)?;
    let target = require_finite_f64(obj, "target", ctx)?;
    let min_practical_effect_abs =
        optional_non_negative_decimal_bound(obj, "min_practical_effect_abs", ctx)?;
    let min_practical_effect_rel =
        optional_non_negative_decimal_bound(obj, "min_practical_effect_rel", ctx)?;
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

    let threshold = MetricThreshold {
        direction,
        unit,
        definition_id,
        amendment,
        rebaseline_id,
        floor,
        worst_seed_floor,
        target,
        min_practical_effect_abs,
        min_practical_effect_rel,
        notes,
    };
    validate_threshold_against_spec(dim_name, metric_name, &threshold, ctx)?;
    Ok(threshold)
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

/// Exact raw per-seed measurements retained alongside display floats so paired
/// Wilcoxon signed-rank and sign tests preserve exact zero checks and exact
/// magnitude ties without binary floating-point subtraction drift.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RawPerSeedValues {
    /// Exact integer nanosecond, count, or byte measurements.
    U64(Vec<Option<u64>>),
    /// Exact 64-bit integer ratio pairs (`read_success_rate`,
    /// `read_bandwidth_amplification`, `data_loss_fraction`).
    RatioU64(Vec<RatioPair>),
    /// Exact 128-bit integer byte-nanosecond ratio pairs
    /// (`storage_gb_per_useful_gb`, `traffic_gb_per_useful_gb*`).
    RatioU128(Vec<RatioPairU128>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedTrafficRawBytes {
    pub total: Vec<u64>,
    pub egress: Vec<u64>,
    pub ingress: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ParsedMetricData {
    pub unit: Option<MetricUnit>,
    pub raw_kind: RawMetricKind,
    pub raw_per_seed: RawPerSeedValues,
    pub median: Option<f64>,
    pub p25: Option<f64>,
    pub p75: Option<f64>,
    pub worst: Option<f64>,
    pub censored: bool,
    pub unmeasurable: bool,
    pub per_seed: Vec<Option<f64>>,
    pub recovery_completed: Option<bool>,
    pub per_seed_recovery_completed: Option<Vec<bool>>,
    pub edit_converged: Option<bool>,
    pub per_seed_edit_converged: Option<Vec<bool>>,
    pub byte_ns_denominators: Option<Vec<u128>>,
    pub traffic_raw_bytes: Option<ParsedTrafficRawBytes>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ParsedDimension {
    pub status: DimensionStatus,
    pub metrics: BTreeMap<String, ParsedMetricData>,
    pub recovery_completed: Option<bool>,
    pub per_seed_recovery_completed: Option<Vec<bool>>,
    pub edit_converged: Option<bool>,
    pub per_seed_edit_converged: Option<Vec<bool>>,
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
        let mut recovery_completed = None;
        let mut per_seed_recovery_completed = None;
        let mut edit_converged = None;
        let mut per_seed_edit_converged = None;

        if status == DimensionStatus::Active {
            let diagnostics_obj = match dobj.get("diagnostics") {
                None | Some(JsonValue::Null) => None,
                Some(v) => Some(require_object(v, &format!("{dctx}.diagnostics"))?),
            };
            let window_duration_ns = if dim_name == "hosting_cost" {
                let diag = diagnostics_obj.ok_or_else(|| {
                    CompareError::invalid(format!(
                        "{dctx}: active hosting_cost dimension requires 'diagnostics' with 'window_duration_ns'"
                    ))
                })?;
                let win_ns =
                    require_u64(diag, "window_duration_ns", &format!("{dctx}.diagnostics"))?;
                if win_ns == 0 {
                    return Err(CompareError::invalid(format!(
                        "{dctx}.diagnostics.window_duration_ns must be > 0"
                    )));
                }
                if let Some(daily_flag) = optional_bool(
                    diag,
                    "steady_state_daily_rate_applicable",
                    &format!("{dctx}.diagnostics"),
                )? {
                    let expected = win_ns >= MIN_STEADY_STATE_WINDOW_NS;
                    if daily_flag != expected {
                        return Err(CompareError::invalid(format!(
                            "{dctx}.diagnostics.steady_state_daily_rate_applicable ({daily_flag}) disagrees with window_duration_ns ({win_ns} ns vs threshold {MIN_STEADY_STATE_WINDOW_NS} ns)"
                        )));
                    }
                }
                Some(win_ns)
            } else {
                None
            };

            let mval = require_field(dobj, "metrics", &dctx)?;
            let mobj = require_object(mval, &format!("{dctx}.metrics"))?;
            if mobj.is_empty() {
                return Err(CompareError::invalid(format!(
                    "{dctx}.metrics: active dimension must contain at least one metric"
                )));
            }
            for (metric_name, metric_val) in mobj {
                let mctx = format!("{dctx}.metrics.{metric_name}");
                let parsed = parse_metric_data(
                    dim_name,
                    metric_name,
                    metric_val,
                    seed_count,
                    window_duration_ns,
                    &mctx,
                )?;
                metrics.insert(metric_name.clone(), parsed);
            }

            match dim_name.as_str() {
                "durability" => {
                    let (rc, per_seed_rc) = validate_durability_flags(
                        dobj,
                        diagnostics_obj,
                        &metrics,
                        seed_count,
                        &dctx,
                    )?;
                    recovery_completed = rc;
                    per_seed_recovery_completed = per_seed_rc;
                }
                "hosting_cost" => {
                    let diag = diagnostics_obj.expect("validated hosting_cost diagnostics");
                    let win_ns = window_duration_ns.expect("validated window_duration_ns");
                    validate_hosting_cost_consistency(diag, &metrics, win_ns, seed_count, &dctx)?;
                }
                "edit_cost" => {
                    let (ec, per_seed_ec) = validate_edit_cost_flags(
                        dobj,
                        diagnostics_obj,
                        &metrics,
                        seed_count,
                        &dctx,
                    )?;
                    edit_converged = ec;
                    per_seed_edit_converged = per_seed_ec;
                }
                _ => {}
            }
        }
        dimensions.insert(
            dim_name.clone(),
            ParsedDimension {
                status,
                metrics,
                recovery_completed,
                per_seed_recovery_completed,
                edit_converged,
                per_seed_edit_converged,
            },
        );
    }

    Ok(ParsedProfileEntry {
        trace_fingerprints,
        safety_invariants,
        dimensions,
    })
}

fn validate_durability_flags(
    dobj: &BTreeMap<String, JsonValue>,
    diagnostics_obj: Option<&BTreeMap<String, JsonValue>>,
    metrics: &BTreeMap<String, ParsedMetricData>,
    seed_count: usize,
    dctx: &str,
) -> Result<(Option<bool>, Option<Vec<bool>>), CompareError> {
    let diag = diagnostics_obj.ok_or_else(|| {
        CompareError::invalid(format!(
            "{dctx}: active durability dimension requires 'diagnostics' with canonical departure byte arrays"
        ))
    })?;
    let diag_ctx = format!("{dctx}.diagnostics");
    let pre_depart_bytes = parse_u64_array(
        require_field(diag, "pre_depart_bytes_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.pre_depart_bytes_per_seed"),
    )?;
    let surviving_bytes = parse_u64_array(
        require_field(diag, "verifiable_surviving_bytes_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.verifiable_surviving_bytes_per_seed"),
    )?;
    for idx in 0..seed_count {
        if pre_depart_bytes[idx] == 0 {
            return Err(CompareError::invalid(format!(
                "{diag_ctx}.pre_depart_bytes_per_seed[{idx}]: pre_depart_bytes must be > 0 (ADR 0008)"
            )));
        }
        if surviving_bytes[idx] > pre_depart_bytes[idx] {
            return Err(CompareError::invalid(format!(
                "{diag_ctx}.verifiable_surviving_bytes_per_seed[{idx}] ({}) exceeds pre_depart_bytes_per_seed[{idx}] ({})",
                surviving_bytes[idx], pre_depart_bytes[idx]
            )));
        }
    }
    if let Some(dlf) = metrics.get("data_loss_fraction")
        && let RawPerSeedValues::RatioU64(pairs) = &dlf.raw_per_seed
    {
        for idx in 0..seed_count {
            let expected_lost = pre_depart_bytes[idx] - surviving_bytes[idx];
            if pairs[idx].denominator != pre_depart_bytes[idx]
                || pairs[idx].numerator != expected_lost
            {
                return Err(CompareError::invalid(format!(
                    "{dctx}.metrics.data_loss_fraction.per_seed_bytes[{idx}] ([{}, {}]) disagrees with canonical departure bytes (pre_depart={}, verifiable_surviving={}, expected_lost={expected_lost})",
                    pairs[idx].numerator,
                    pairs[idx].denominator,
                    pre_depart_bytes[idx],
                    surviving_bytes[idx]
                )));
            }
        }
    }

    let dim_rc = optional_bool(dobj, "recovery_completed", dctx)?;
    let dim_per_seed_rc =
        optional_bool_array(dobj, "per_seed_recovery_completed", seed_count, dctx)?;

    let Some(rec_time) = metrics.get("recovery_time_s") else {
        if let (Some(agg), Some(per)) = (dim_rc, &dim_per_seed_rc)
            && agg != per.iter().all(|&b| b)
        {
            return Err(CompareError::invalid(format!(
                "{dctx}.recovery_completed ({agg}) disagrees with per_seed_recovery_completed ({per:?})"
            )));
        }
        return Ok((dim_rc, dim_per_seed_rc));
    };

    let inferred_per_seed: Vec<bool> = rec_time.per_seed.iter().map(Option::is_some).collect();
    let inferred_agg = inferred_per_seed.iter().all(|&b| b);

    if let Some(ref per) = dim_per_seed_rc
        && per != &inferred_per_seed
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.per_seed_recovery_completed ({per:?}) disagrees with recovery_time_s.per_seed_ns nullability ({inferred_per_seed:?})"
        )));
    }
    if let Some(ref per) = rec_time.per_seed_recovery_completed
        && per != &inferred_per_seed
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.metrics.recovery_time_s.per_seed_recovery_completed ({per:?}) disagrees with recovery_time_s.per_seed_ns nullability ({inferred_per_seed:?})"
        )));
    }
    if let Some(agg) = dim_rc
        && agg != inferred_agg
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.recovery_completed ({agg}) disagrees with recovery_time_s.per_seed_ns ({inferred_agg})"
        )));
    }
    if let Some(agg) = rec_time.recovery_completed
        && agg != inferred_agg
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.metrics.recovery_time_s.recovery_completed ({agg}) disagrees with recovery_time_s.per_seed_ns ({inferred_agg})"
        )));
    }

    Ok((Some(inferred_agg), Some(inferred_per_seed)))
}

fn validate_hosting_cost_consistency(
    diagnostics_obj: &BTreeMap<String, JsonValue>,
    metrics: &BTreeMap<String, ParsedMetricData>,
    window_duration_ns: u64,
    seed_count: usize,
    dctx: &str,
) -> Result<(), CompareError> {
    let expected_daily = window_duration_ns >= MIN_STEADY_STATE_WINDOW_NS;
    let has_daily = metrics.contains_key("traffic_gb_per_useful_gb_per_day");
    if has_daily != expected_daily {
        return Err(CompareError::invalid(format!(
            "{dctx}: traffic_gb_per_useful_gb_per_day presence ({has_daily}) disagrees with window_duration_ns ({window_duration_ns} ns; daily rate required iff >= {MIN_STEADY_STATE_WINDOW_NS} ns per ADR 0008)"
        )));
    }

    // All Hosting Cost metrics in a run must share the exact same
    // window_u_corpus_byte_ns denominators per seed.
    let mut reference: Option<(&str, &[u128])> = None;
    for name in [
        "storage_gb_per_useful_gb",
        "traffic_gb_per_useful_gb",
        "traffic_gb_per_useful_gb_per_day",
    ] {
        if let Some(m) = metrics.get(name)
            && let Some(dens) = m.byte_ns_denominators.as_deref()
        {
            if dens.len() != seed_count {
                return Err(CompareError::invalid(format!(
                    "{dctx}.metrics.{name}: denominator count {} != seed count {seed_count}",
                    dens.len()
                )));
            }
            if let Some((ref_name, ref_dens)) = reference {
                if dens != ref_dens {
                    return Err(CompareError::invalid(format!(
                        "{dctx}.metrics.{name}: per_seed_byte_ns U_corpus denominators disagree with {ref_name}"
                    )));
                }
            } else {
                reference = Some((name, dens));
            }
        }
    }

    // Cross-check ordinary and daily traffic raw wire totals and directional bytes.
    if let (Some(ord), Some(daily)) = (
        metrics.get("traffic_gb_per_useful_gb"),
        metrics.get("traffic_gb_per_useful_gb_per_day"),
    ) && let (Some(ord_raw), Some(daily_raw)) =
        (&ord.traffic_raw_bytes, &daily.traffic_raw_bytes)
    {
        if ord_raw.total != daily_raw.total {
            return Err(CompareError::invalid(format!(
                "{dctx}: traffic_gb_per_useful_gb_per_day per_seed_wire_bytes ({:?}) disagrees with traffic_gb_per_useful_gb ({:?})",
                daily_raw.total, ord_raw.total
            )));
        }
        if ord_raw.egress != daily_raw.egress {
            return Err(CompareError::invalid(format!(
                "{dctx}: traffic_gb_per_useful_gb_per_day egress bytes ({:?}) disagrees with traffic_gb_per_useful_gb ({:?})",
                daily_raw.egress, ord_raw.egress
            )));
        }
        if ord_raw.ingress != daily_raw.ingress {
            return Err(CompareError::invalid(format!(
                "{dctx}: traffic_gb_per_useful_gb_per_day ingress bytes ({:?}) disagrees with traffic_gb_per_useful_gb ({:?})",
                daily_raw.ingress, ord_raw.ingress
            )));
        }
    }

    // When diagnostic directional byte arrays are present, cross-check against traffic metrics.
    if let Some(ord) = metrics.get("traffic_gb_per_useful_gb")
        && let Some(ord_raw) = &ord.traffic_raw_bytes
    {
        let diag_ctx = format!("{dctx}.diagnostics");
        if let Some(val) = diagnostics_obj.get("window_egress_bytes_per_seed") {
            let diag_eg = parse_u64_array(
                val,
                seed_count,
                &format!("{diag_ctx}.window_egress_bytes_per_seed"),
            )?;
            if diag_eg != ord_raw.egress {
                return Err(CompareError::invalid(format!(
                    "{diag_ctx}.window_egress_bytes_per_seed ({diag_eg:?}) disagrees with traffic_gb_per_useful_gb.egress.per_seed_bytes ({:?})",
                    ord_raw.egress
                )));
            }
        }
        if let Some(val) = diagnostics_obj.get("window_ingress_bytes_per_seed") {
            let diag_in = parse_u64_array(
                val,
                seed_count,
                &format!("{diag_ctx}.window_ingress_bytes_per_seed"),
            )?;
            if diag_in != ord_raw.ingress {
                return Err(CompareError::invalid(format!(
                    "{diag_ctx}.window_ingress_bytes_per_seed ({diag_in:?}) disagrees with traffic_gb_per_useful_gb.ingress.per_seed_bytes ({:?})",
                    ord_raw.ingress
                )));
            }
        }
    }

    Ok(())
}

fn validate_edit_cost_flags(
    dobj: &BTreeMap<String, JsonValue>,
    diagnostics_obj: Option<&BTreeMap<String, JsonValue>>,
    metrics: &BTreeMap<String, ParsedMetricData>,
    seed_count: usize,
    dctx: &str,
) -> Result<(Option<bool>, Option<Vec<bool>>), CompareError> {
    let diag = diagnostics_obj.ok_or_else(|| {
        CompareError::invalid(format!(
            "{dctx}: active edit_cost dimension requires 'diagnostics' with canonical per_seed_edits and edit counts"
        ))
    })?;
    let diag_ctx = format!("{dctx}.diagnostics");

    let scheduled_per_seed = parse_u64_array(
        require_field(diag, "scheduled_edits_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.scheduled_edits_per_seed"),
    )?;
    let committed_per_seed = parse_u64_array(
        require_field(diag, "committed_edits_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.committed_edits_per_seed"),
    )?;
    let converged_per_seed = parse_u64_array(
        require_field(diag, "converged_edits_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.converged_edits_per_seed"),
    )?;
    let per_seed_edits_arr = require_array(
        require_field(diag, "per_seed_edits", &diag_ctx)?,
        &format!("{diag_ctx}.per_seed_edits"),
    )?;
    if per_seed_edits_arr.len() != seed_count {
        return Err(CompareError::invalid(format!(
            "{diag_ctx}.per_seed_edits: length {} does not match provenance seed count {seed_count}",
            per_seed_edits_arr.len()
        )));
    }

    let mut authoritative_per_seed_conv = Vec::with_capacity(seed_count);
    let mut exp_shards_p50 = Vec::with_capacity(seed_count);
    let mut exp_shards_p95 = Vec::with_capacity(seed_count);
    let mut exp_bytes_p50 = Vec::with_capacity(seed_count);
    let mut exp_bytes_p95 = Vec::with_capacity(seed_count);
    let mut exp_prop_p50_ns = Vec::with_capacity(seed_count);
    let mut exp_prop_p95_ns = Vec::with_capacity(seed_count);

    for seed_idx in 0..seed_count {
        let seed_ctx = format!("{diag_ctx}.per_seed_edits[{seed_idx}]");
        let edits_arr = require_array(&per_seed_edits_arr[seed_idx], &seed_ctx)?;
        if edits_arr.is_empty() {
            return Err(CompareError::invalid(format!(
                "{seed_ctx}: active edit_cost seed must record at least one scheduled edit"
            )));
        }
        let scheduled = scheduled_per_seed[seed_idx];
        if edits_arr.len() as u64 != scheduled {
            return Err(CompareError::invalid(format!(
                "{seed_ctx}: edit count ({}) disagrees with scheduled_edits_per_seed[{seed_idx}] ({scheduled})",
                edits_arr.len()
            )));
        }

        let mut actual_committed = 0u64;
        let mut actual_converged = 0u64;
        let mut changed_samples = Vec::with_capacity(edits_arr.len());
        let mut bytes_samples = Vec::with_capacity(edits_arr.len());
        let mut prop_ns_samples = Vec::with_capacity(edits_arr.len());

        for (edit_pos, edit_val) in edits_arr.iter().enumerate() {
            let ectx = format!("{seed_ctx}[{edit_pos}]");
            let eobj = require_object(edit_val, &ectx)?;
            let edit_index = require_u64(eobj, "edit_index", &ectx)?;
            let expected_index = edit_pos as u64;
            if edit_index != expected_index {
                return Err(CompareError::invalid(format!(
                    "{ectx}.edit_index ({edit_index}) must match canonical scheduled edit index {expected_index} (expected consecutive 0..{scheduled})"
                )));
            }
            let committed = require_bool(eobj, "committed", &ectx)?;
            let converged = require_bool(eobj, "converged", &ectx)?;
            let k_target = require_u64(eobj, "k_target", &ectx)?;
            if k_target < 2 {
                return Err(CompareError::invalid(format!(
                    "{ectx}.k_target ({k_target}) must be >= 2 (ADR 0008)"
                )));
            }
            let observed_tx = require_u64(eobj, "observed_tx_bytes", &ectx)?;
            let observed_ctrl = require_u64(eobj, "observed_control_tx_bytes", &ectx)?;
            let observed_pay = require_u64(eobj, "observed_payload_tx_bytes", &ectx)?;
            if observed_ctrl.checked_add(observed_pay) != Some(observed_tx) {
                return Err(CompareError::invalid(format!(
                    "{ectx}: observed_control_tx_bytes ({observed_ctrl}) + observed_payload_tx_bytes ({observed_pay}) != observed_tx_bytes ({observed_tx})"
                )));
            }
            let objects_changed = optional_u64(eobj, "objects_changed", &ectx)?;
            let new_object_bytes = optional_u64(eobj, "new_object_bytes", &ectx)?;
            let bytes_sent = optional_u64(eobj, "bytes_sent_per_edit", &ectx)?;
            let prop_ns = optional_u64(eobj, "propagation_duration_ns", &ectx)?;

            if committed {
                let Some(changed) = objects_changed else {
                    return Err(CompareError::invalid(format!(
                        "{ectx}: committed edit must have non-null objects_changed"
                    )));
                };
                if changed == 0 {
                    return Err(CompareError::invalid(format!(
                        "{ectx}: committed no-op edit (objects_changed == 0) is forbidden (ADR 0008)"
                    )));
                }
                if new_object_bytes.is_none() {
                    return Err(CompareError::invalid(format!(
                        "{ectx}: committed edit must have non-null new_object_bytes"
                    )));
                }
                actual_committed += 1;
                changed_samples.push(changed);

                if converged {
                    let Some(bs) = bytes_sent else {
                        return Err(CompareError::invalid(format!(
                            "{ectx}: converged edit must have non-null bytes_sent_per_edit"
                        )));
                    };
                    if bs != observed_tx {
                        return Err(CompareError::invalid(format!(
                            "{ectx}: bytes_sent_per_edit ({bs}) disagrees with observed_tx_bytes ({observed_tx})"
                        )));
                    }
                    let Some(pns) = prop_ns else {
                        return Err(CompareError::invalid(format!(
                            "{ectx}: converged edit must have non-null propagation_duration_ns"
                        )));
                    };
                    actual_converged += 1;
                    bytes_samples.push(bs);
                    prop_ns_samples.push(pns);
                } else {
                    if bytes_sent.is_some() || prop_ns.is_some() {
                        return Err(CompareError::invalid(format!(
                            "{ectx}: unconverged edit must have null bytes_sent_per_edit and propagation_duration_ns"
                        )));
                    }
                }
            } else {
                if converged
                    || objects_changed.is_some()
                    || new_object_bytes.is_some()
                    || bytes_sent.is_some()
                    || prop_ns.is_some()
                {
                    return Err(CompareError::invalid(format!(
                        "{ectx}: uncommitted edit must have converged=false and null objects_changed/new_object_bytes/bytes_sent_per_edit/propagation_duration_ns"
                    )));
                }
            }
        }

        if actual_committed != committed_per_seed[seed_idx] {
            return Err(CompareError::invalid(format!(
                "{diag_ctx}.committed_edits_per_seed[{seed_idx}] ({}) disagrees with per_seed_edits committed count ({actual_committed})",
                committed_per_seed[seed_idx]
            )));
        }
        if actual_converged != converged_per_seed[seed_idx] {
            return Err(CompareError::invalid(format!(
                "{diag_ctx}.converged_edits_per_seed[{seed_idx}] ({}) disagrees with per_seed_edits converged count ({actual_converged})",
                converged_per_seed[seed_idx]
            )));
        }

        let seed_all_committed = actual_committed == scheduled;
        let seed_converged = actual_converged == scheduled;
        authoritative_per_seed_conv.push(seed_converged);

        if seed_all_committed {
            exp_shards_p50.push(nearest_rank_u64(&changed_samples, 50));
            exp_shards_p95.push(nearest_rank_u64(&changed_samples, 95));
        } else {
            exp_shards_p50.push(None);
            exp_shards_p95.push(None);
        }

        if seed_converged {
            exp_bytes_p50.push(nearest_rank_u64(&bytes_samples, 50));
            exp_bytes_p95.push(nearest_rank_u64(&bytes_samples, 95));
            exp_prop_p50_ns.push(nearest_rank_u64(&prop_ns_samples, 50));
            exp_prop_p95_ns.push(nearest_rank_u64(&prop_ns_samples, 95));
        } else {
            exp_bytes_p50.push(None);
            exp_bytes_p95.push(None);
            exp_prop_p50_ns.push(None);
            exp_prop_p95_ns.push(None);
        }
    }

    // Recomputed per-seed nearest-rank values must match every reported metric.
    for (metric_name, expected_raw) in [
        ("shards_changed_per_edit_p50", &exp_shards_p50),
        ("shards_changed_per_edit_p95", &exp_shards_p95),
        ("bytes_sent_per_edit_p50", &exp_bytes_p50),
        ("bytes_sent_per_edit_p95", &exp_bytes_p95),
        ("edit_propagation_time_p50_s", &exp_prop_p50_ns),
        ("edit_propagation_time_p95_s", &exp_prop_p95_ns),
    ] {
        if let Some(m) = metrics.get(metric_name)
            && let RawPerSeedValues::U64(reported) = &m.raw_per_seed
            && reported != expected_raw
        {
            return Err(CompareError::invalid(format!(
                "{dctx}.metrics.{metric_name}: per-seed raw values ({reported:?}) disagree with nearest-rank recomputation from diagnostics.per_seed_edits ({expected_raw:?})"
            )));
        }
    }

    let authoritative_agg = authoritative_per_seed_conv.iter().all(|&b| b);
    let dim_conv = optional_bool(dobj, "edit_converged", dctx)?;
    let dim_per_seed = optional_bool_array(dobj, "per_seed_edit_converged", seed_count, dctx)?;

    if let Some(agg) = dim_conv
        && agg != authoritative_agg
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.edit_converged ({agg}) disagrees with diagnostics.per_seed_edits convergence ({authoritative_agg})"
        )));
    }
    if let Some(ref per) = dim_per_seed
        && per != &authoritative_per_seed_conv
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.per_seed_edit_converged ({per:?}) disagrees with diagnostics.per_seed_edits convergence ({authoritative_per_seed_conv:?})"
        )));
    }

    for (metric_name, m) in metrics {
        if let Some(m_agg) = m.edit_converged
            && m_agg != authoritative_agg
        {
            return Err(CompareError::invalid(format!(
                "{dctx}.metrics.{metric_name}.edit_converged ({m_agg}) disagrees with diagnostics.per_seed_edits convergence ({authoritative_agg})"
            )));
        }
        if let Some(ref m_per) = m.per_seed_edit_converged
            && m_per != &authoritative_per_seed_conv
        {
            return Err(CompareError::invalid(format!(
                "{dctx}.metrics.{metric_name}.per_seed_edit_converged ({m_per:?}) disagrees with diagnostics.per_seed_edits convergence ({authoritative_per_seed_conv:?})"
            )));
        }
    }

    Ok((Some(authoritative_agg), Some(authoritative_per_seed_conv)))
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
    dim_name: &str,
    metric_name: &str,
    val: &JsonValue,
    seed_count: usize,
    window_duration_ns: Option<u64>,
    ctx: &str,
) -> Result<ParsedMetricData, CompareError> {
    let obj = require_object(val, ctx)?;
    let spec = known_metric_spec(dim_name, metric_name);
    if spec.is_none() && is_stage1_to_2_dimension(dim_name) {
        return Err(CompareError::invalid(format!(
            "{ctx}: unrecognized metric '{metric_name}' under dimension '{dim_name}'"
        )));
    }

    let declared_unit = match optional_str(obj, "unit", ctx)? {
        Some(raw) => Some(MetricUnit::parse(raw, &format!("{ctx}.unit"))?),
        None => None,
    };
    if let Some(sp) = spec {
        if let Some(unit) = declared_unit {
            if !sp.allowed_units.contains(&unit) {
                let expected: Vec<&str> = sp.allowed_units.iter().map(|u| u.as_str()).collect();
                return Err(CompareError::invalid(format!(
                    "{ctx}.unit: incompatible unit '{}' for {dim_name}.{metric_name} (expected one of {expected:?})",
                    unit.as_str()
                )));
            }
        } else if sp.requires_explicit_unit {
            return Err(CompareError::invalid(format!(
                "{ctx}: metric '{metric_name}' must declare an explicit 'unit' field (e.g., '{PRE_SHARDING_OBJECTS_UNIT}')"
            )));
        }
    }

    let recorded_median = optional_finite_f64(obj, "median", ctx)?;
    let recorded_p25 = optional_finite_f64(obj, "p25", ctx)?;
    let recorded_p75 = optional_finite_f64(obj, "p75", ctx)?;
    let recorded_worst = optional_finite_f64(obj, "worst", ctx)?;
    let censored = optional_bool(obj, "censored", ctx)?.unwrap_or(false);
    let recorded_unmeasurable = optional_bool(obj, "unmeasurable", ctx)?;
    let recovery_completed = optional_bool(obj, "recovery_completed", ctx)?;
    let per_seed_recovery_completed =
        optional_bool_array(obj, "per_seed_recovery_completed", seed_count, ctx)?;
    let edit_converged = optional_bool(obj, "edit_converged", ctx)?;
    let per_seed_edit_converged =
        optional_bool_array(obj, "per_seed_edit_converged", seed_count, ctx)?;

    let raw_kind = match spec {
        Some(sp) => sp.raw_kind,
        None => infer_raw_kind(metric_name, obj, ctx)?,
    };

    let mut byte_ns_denominators = None;
    let mut traffic_raw_bytes = None;
    let (raw_per_seed, per_seed, expected_median, expected_p25, expected_p75, expected_worst) =
        match raw_kind {
            RawMetricKind::DurationNsMs | RawMetricKind::DurationNsSecs => {
                reject_unexpected_raw_fields(
                    obj,
                    "per_seed_ns",
                    &["per_seed_byte_ns", "per_seed_counts", "per_seed_bytes"],
                    ctx,
                )?;
                let ns_val = require_field(obj, "per_seed_ns", ctx)?;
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
                for (field, exp) in [
                    ("p25_ns", exp_p25_ns),
                    ("median_ns", exp_med_ns),
                    ("p75_ns", exp_p75_ns),
                    ("worst_ns", exp_worst_ns),
                ] {
                    if obj.contains_key(field) {
                        let rec = optional_u64(obj, field, ctx)?;
                        if exp != rec {
                            return Err(CompareError::invalid(format!(
                                "{ctx}.{field} ({rec:?}) disagrees with per_seed_ns ({exp:?})"
                            )));
                        }
                    }
                }
                let convert_ns: fn(u64) -> f64 = match raw_kind {
                    RawMetricKind::DurationNsSecs => nanos_to_secs,
                    _ => nanos_to_ms,
                };
                let per_seed_display: Vec<Option<f64>> =
                    raw_ns.iter().copied().map(|v| v.map(convert_ns)).collect();
                (
                    RawPerSeedValues::U64(raw_ns),
                    per_seed_display,
                    exp_med_ns.map(convert_ns),
                    exp_p25_ns.map(convert_ns),
                    exp_p75_ns.map(convert_ns),
                    exp_worst_ns.map(convert_ns),
                )
            }
            RawMetricKind::WideRatioByteNs => {
                reject_unexpected_raw_fields(
                    obj,
                    "per_seed_byte_ns",
                    &["per_seed_ns", "per_seed_counts", "per_seed_bytes"],
                    ctx,
                )?;
                let pairs = parse_u128_pairs(
                    require_field(obj, "per_seed_byte_ns", ctx)?,
                    seed_count,
                    &format!("{ctx}.per_seed_byte_ns"),
                )?;
                if pairs.iter().any(|p| p.denominator == 0) {
                    return Err(CompareError::invalid(format!(
                        "{ctx}.per_seed_byte_ns: U_corpus integral denominator must be > 0 (ADR 0008)"
                    )));
                }
                traffic_raw_bytes = validate_traffic_subfields(
                    metric_name,
                    obj,
                    &pairs,
                    seed_count,
                    window_duration_ns,
                    ctx,
                )?;
                byte_ns_denominators = Some(pairs.iter().map(|p| p.denominator).collect());
                let summary = WideRatioMetricSummary::lower_is_better(pairs.clone());
                let per_seed_f: Vec<Option<f64>> =
                    pairs.iter().copied().map(RatioPairU128::as_f64).collect();
                (
                    RawPerSeedValues::RatioU128(pairs),
                    per_seed_f,
                    summary.median,
                    summary.p25,
                    summary.p75,
                    summary.worst,
                )
            }
            RawMetricKind::RatioCounts | RawMetricKind::RatioBytes => {
                let (field, forbidden): (&str, &[&str]) = if raw_kind == RawMetricKind::RatioCounts
                {
                    (
                        "per_seed_counts",
                        &["per_seed_ns", "per_seed_byte_ns", "per_seed_bytes"],
                    )
                } else {
                    (
                        "per_seed_bytes",
                        &["per_seed_ns", "per_seed_byte_ns", "per_seed_counts"],
                    )
                };
                reject_unexpected_raw_fields(obj, field, forbidden, ctx)?;
                let pairs = parse_u64_pairs(
                    require_field(obj, field, ctx)?,
                    seed_count,
                    &format!("{ctx}.{field}"),
                )?;
                if metric_name == "data_loss_fraction" && pairs.iter().any(|p| p.denominator == 0) {
                    return Err(CompareError::invalid(format!(
                        "{ctx}.{field}: data_loss_fraction pre_depart_bytes denominator must be > 0 (ADR 0008)"
                    )));
                }
                if metric_name == "data_loss_fraction"
                    && pairs.iter().any(|p| p.numerator > p.denominator)
                {
                    return Err(CompareError::invalid(format!(
                        "{ctx}.{field}: data_loss_fraction lost_bytes exceeds pre_depart_bytes"
                    )));
                }
                if (metric_name == "read_success_rate"
                    || metric_name == "local_hit_rate"
                    || spec.is_some_and(|sp| sp.allowed_units == [MetricUnit::Rate]))
                    && let Some((idx, pair)) = pairs
                        .iter()
                        .enumerate()
                        .find(|(_, p)| p.numerator > p.denominator)
                {
                    return Err(CompareError::invalid(format!(
                        "{ctx}.{field}[{idx}]: rate numerator ({}) exceeds denominator ({}) for '{metric_name}'",
                        pair.numerator, pair.denominator
                    )));
                }
                let higher_is_better = spec.map_or_else(
                    || metric_name == "read_success_rate" || metric_name == "local_hit_rate",
                    |sp| sp.direction == MetricDirection::HigherIsBetter,
                );
                let summary = if higher_is_better {
                    RatioMetricSummary::higher_is_better(pairs.clone())
                } else {
                    RatioMetricSummary::lower_is_better(pairs.clone())
                };
                let per_seed_f: Vec<Option<f64>> =
                    pairs.iter().copied().map(RatioPair::as_f64).collect();
                (
                    RawPerSeedValues::RatioU64(pairs),
                    per_seed_f,
                    summary.median,
                    summary.p25,
                    summary.p75,
                    summary.worst,
                )
            }
            RawMetricKind::ScalarCounts | RawMetricKind::ScalarBytes => {
                let (field, forbidden): (&str, &[&str]) = if raw_kind == RawMetricKind::ScalarCounts
                {
                    (
                        "per_seed_counts",
                        &["per_seed_ns", "per_seed_byte_ns", "per_seed_bytes"],
                    )
                } else {
                    (
                        "per_seed_bytes",
                        &["per_seed_ns", "per_seed_byte_ns", "per_seed_counts"],
                    )
                };
                reject_unexpected_raw_fields(obj, field, forbidden, ctx)?;
                let arr =
                    require_array(require_field(obj, field, ctx)?, &format!("{ctx}.{field}"))?;
                if arr.len() != seed_count {
                    return Err(CompareError::invalid(format!(
                        "{ctx}.{field}: length {} does not match provenance seed count {seed_count}",
                        arr.len()
                    )));
                }
                let forbid_zero = spec.is_some_and(|sp| sp.forbids_zero_raw_value);
                let mut raw_vals = Vec::with_capacity(seed_count);
                for (idx, item) in arr.iter().enumerate() {
                    if item.is_null() {
                        raw_vals.push(None);
                    } else {
                        let v = item.as_u64().ok_or_else(|| {
                            CompareError::invalid(format!(
                                "{ctx}.{field}[{idx}]: expected scalar u64 or null, found {}",
                                item.type_name()
                            ))
                        })?;
                        if forbid_zero && v == 0 {
                            return Err(CompareError::invalid(format!(
                                "{ctx}.{field}[{idx}]: committed no-op count 0 is forbidden for '{metric_name}' (ADR 0008)"
                            )));
                        }
                        raw_vals.push(Some(v));
                    }
                }
                let summary = ScalarU64MetricSummary::from_per_seed(raw_vals.clone());
                for (summary_field, exp) in [
                    ("p25", summary.p25),
                    ("median", summary.median),
                    ("p75", summary.p75),
                    ("worst", summary.worst),
                ] {
                    if obj.contains_key(summary_field) {
                        let rec = optional_u64(obj, summary_field, ctx)?;
                        if exp != rec {
                            return Err(CompareError::invalid(format!(
                                "{ctx}.{summary_field} ({rec:?}) disagrees with exact integer summary ({exp:?}) from {field}"
                            )));
                        }
                    }
                }
                let per_seed_f: Vec<Option<f64>> = raw_vals
                    .iter()
                    .copied()
                    .map(|v| v.map(|n| n as f64))
                    .collect();
                (
                    RawPerSeedValues::U64(raw_vals),
                    per_seed_f,
                    summary.median.map(|n| n as f64),
                    summary.p25.map(|n| n as f64),
                    summary.p75.map(|n| n as f64),
                    summary.worst.map(|n| n as f64),
                )
            }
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

    if let Some(rec_u) = recorded_unmeasurable
        && rec_u != expected_median.is_none()
    {
        return Err(CompareError::invalid(format!(
            "{ctx}.unmeasurable ({rec_u}) disagrees with recomputed median ({expected_median:?})"
        )));
    }
    let unmeasurable = expected_median.is_none();

    Ok(ParsedMetricData {
        unit: declared_unit,
        raw_kind,
        raw_per_seed,
        median: expected_median,
        p25: expected_p25,
        p75: expected_p75,
        worst: expected_worst,
        censored,
        unmeasurable,
        per_seed,
        recovery_completed,
        per_seed_recovery_completed,
        edit_converged,
        per_seed_edit_converged,
        byte_ns_denominators,
        traffic_raw_bytes,
    })
}

fn infer_raw_kind(
    metric_name: &str,
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
) -> Result<RawMetricKind, CompareError> {
    if obj.contains_key("per_seed_ns") {
        return Ok(if metric_name.ends_with("_s") {
            RawMetricKind::DurationNsSecs
        } else {
            RawMetricKind::DurationNsMs
        });
    }
    if obj.contains_key("per_seed_byte_ns") {
        return Ok(RawMetricKind::WideRatioByteNs);
    }
    if let Some(arr) = obj.get("per_seed_counts").and_then(JsonValue::as_array) {
        return Ok(if arr.first().is_some_and(|v| v.as_array().is_some()) {
            RawMetricKind::RatioCounts
        } else {
            RawMetricKind::ScalarCounts
        });
    }
    if let Some(arr) = obj.get("per_seed_bytes").and_then(JsonValue::as_array) {
        return Ok(if arr.first().is_some_and(|v| v.as_array().is_some()) {
            RawMetricKind::RatioBytes
        } else {
            RawMetricKind::ScalarBytes
        });
    }
    Err(CompareError::invalid(format!(
        "{ctx}: metric is missing per-seed raw values ('per_seed_ns', 'per_seed_byte_ns', 'per_seed_counts', or 'per_seed_bytes')"
    )))
}

fn reject_unexpected_raw_fields(
    obj: &BTreeMap<String, JsonValue>,
    expected_field: &str,
    forbidden: &[&str],
    ctx: &str,
) -> Result<(), CompareError> {
    for &field in forbidden {
        if obj.contains_key(field) {
            return Err(CompareError::invalid(format!(
                "{ctx}: unexpected raw field '{field}' (expected '{expected_field}')"
            )));
        }
    }
    Ok(())
}

fn parse_u64_pairs(
    val: &JsonValue,
    seed_count: usize,
    ctx: &str,
) -> Result<Vec<RatioPair>, CompareError> {
    let arr = require_array(val, ctx)?;
    if arr.len() != seed_count {
        return Err(CompareError::invalid(format!(
            "{ctx}: length {} does not match provenance seed count {seed_count}",
            arr.len()
        )));
    }
    let mut pairs = Vec::with_capacity(seed_count);
    for (idx, item) in arr.iter().enumerate() {
        let pair = require_array(item, &format!("{ctx}[{idx}]"))?;
        if pair.len() != 2 {
            return Err(CompareError::invalid(format!(
                "{ctx}[{idx}]: expected [numerator, denominator] pair"
            )));
        }
        let num = pair[0]
            .as_u64()
            .ok_or_else(|| CompareError::invalid(format!("{ctx}[{idx}][0]: expected u64")))?;
        let den = pair[1]
            .as_u64()
            .ok_or_else(|| CompareError::invalid(format!("{ctx}[{idx}][1]: expected u64")))?;
        pairs.push(RatioPair::new(num, den));
    }
    Ok(pairs)
}

fn parse_u128_pairs(
    val: &JsonValue,
    seed_count: usize,
    ctx: &str,
) -> Result<Vec<RatioPairU128>, CompareError> {
    let arr = require_array(val, ctx)?;
    if arr.len() != seed_count {
        return Err(CompareError::invalid(format!(
            "{ctx}: length {} does not match provenance seed count {seed_count}",
            arr.len()
        )));
    }
    let mut pairs = Vec::with_capacity(seed_count);
    for (idx, item) in arr.iter().enumerate() {
        let pair = require_array(item, &format!("{ctx}[{idx}]"))?;
        if pair.len() != 2 {
            return Err(CompareError::invalid(format!(
                "{ctx}[{idx}]: expected [numerator, denominator] pair"
            )));
        }
        let num = pair[0]
            .as_u128()
            .ok_or_else(|| CompareError::invalid(format!("{ctx}[{idx}][0]: expected u128")))?;
        let den = pair[1]
            .as_u128()
            .ok_or_else(|| CompareError::invalid(format!("{ctx}[{idx}][1]: expected u128")))?;
        pairs.push(RatioPairU128::new(num, den));
    }
    Ok(pairs)
}

fn validate_traffic_subfields(
    metric_name: &str,
    obj: &BTreeMap<String, JsonValue>,
    total_pairs: &[RatioPairU128],
    seed_count: usize,
    window_duration_ns: Option<u64>,
    ctx: &str,
) -> Result<Option<ParsedTrafficRawBytes>, CompareError> {
    if !matches!(
        metric_name,
        "traffic_gb_per_useful_gb" | "traffic_gb_per_useful_gb_per_day"
    ) {
        return Ok(None);
    }

    let win_ns = window_duration_ns.ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}: traffic metric requires hosting_cost diagnostics.window_duration_ns"
        ))
    })?;
    let scale_ns = if metric_name == "traffic_gb_per_useful_gb_per_day" {
        if win_ns < MIN_STEADY_STATE_WINDOW_NS {
            return Err(CompareError::invalid(format!(
                "{ctx}: traffic_gb_per_useful_gb_per_day emitted for short window {win_ns} ns (< {MIN_STEADY_STATE_WINDOW_NS} ns)"
            )));
        }
        NANOS_PER_DAY
    } else {
        win_ns
    };

    let raw_wire = parse_u64_array(
        require_field(obj, "per_seed_wire_bytes", ctx)?,
        seed_count,
        &format!("{ctx}.per_seed_wire_bytes"),
    )?;

    for (idx, (&bytes, pair)) in raw_wire.iter().zip(total_pairs.iter()).enumerate() {
        let expected_num = u128::from(bytes) * u128::from(scale_ns);
        if pair.numerator != expected_num {
            return Err(CompareError::invalid(format!(
                "{ctx}.per_seed_byte_ns[{idx}][0] ({}) disagrees with per_seed_wire_bytes[{idx}] ({bytes}) * {scale_ns} ({expected_num})",
                pair.numerator
            )));
        }
    }

    // Require and validate egress + ingress == total conservation and exact scaling.
    let eg_obj = require_object(require_field(obj, "egress", ctx)?, &format!("{ctx}.egress"))?;
    let in_obj = require_object(
        require_field(obj, "ingress", ctx)?,
        &format!("{ctx}.ingress"),
    )?;
    let eg_pairs = parse_u128_pairs(
        require_field(eg_obj, "per_seed_byte_ns", &format!("{ctx}.egress"))?,
        seed_count,
        &format!("{ctx}.egress.per_seed_byte_ns"),
    )?;
    let in_pairs = parse_u128_pairs(
        require_field(in_obj, "per_seed_byte_ns", &format!("{ctx}.ingress"))?,
        seed_count,
        &format!("{ctx}.ingress.per_seed_byte_ns"),
    )?;
    let eg_b = parse_u64_array(
        require_field(eg_obj, "per_seed_bytes", &format!("{ctx}.egress"))?,
        seed_count,
        &format!("{ctx}.egress.per_seed_bytes"),
    )?;
    let in_b = parse_u64_array(
        require_field(in_obj, "per_seed_bytes", &format!("{ctx}.ingress"))?,
        seed_count,
        &format!("{ctx}.ingress.per_seed_bytes"),
    )?;

    for idx in 0..seed_count {
        if eg_pairs[idx].denominator != total_pairs[idx].denominator
            || in_pairs[idx].denominator != total_pairs[idx].denominator
        {
            return Err(CompareError::invalid(format!(
                "{ctx}: egress/ingress per_seed_byte_ns[{idx}] denominator disagrees with total"
            )));
        }
        let exp_eg_num = u128::from(eg_b[idx]) * u128::from(scale_ns);
        if eg_pairs[idx].numerator != exp_eg_num {
            return Err(CompareError::invalid(format!(
                "{ctx}.egress.per_seed_byte_ns[{idx}][0] ({}) disagrees with egress.per_seed_bytes[{idx}] ({}) * {scale_ns} ({exp_eg_num})",
                eg_pairs[idx].numerator, eg_b[idx]
            )));
        }
        let exp_in_num = u128::from(in_b[idx]) * u128::from(scale_ns);
        if in_pairs[idx].numerator != exp_in_num {
            return Err(CompareError::invalid(format!(
                "{ctx}.ingress.per_seed_byte_ns[{idx}][0] ({}) disagrees with ingress.per_seed_bytes[{idx}] ({}) * {scale_ns} ({exp_in_num})",
                in_pairs[idx].numerator, in_b[idx]
            )));
        }
        if eg_b[idx].checked_add(in_b[idx]) != Some(raw_wire[idx]) {
            return Err(CompareError::invalid(format!(
                "{ctx}: egress ({}) + ingress ({}) != per_seed_wire_bytes ({}) at seed index {idx}",
                eg_b[idx], in_b[idx], raw_wire[idx]
            )));
        }
        if eg_pairs[idx].numerator.checked_add(in_pairs[idx].numerator)
            != Some(total_pairs[idx].numerator)
        {
            return Err(CompareError::invalid(format!(
                "{ctx}: egress + ingress per_seed_byte_ns[{idx}] numerator disagrees with total"
            )));
        }
    }

    Ok(Some(ParsedTrafficRawBytes {
        total: raw_wire,
        egress: eg_b,
        ingress: in_b,
    }))
}

fn parse_u64_array(
    val: &JsonValue,
    seed_count: usize,
    ctx: &str,
) -> Result<Vec<u64>, CompareError> {
    let arr = require_array(val, ctx)?;
    if arr.len() != seed_count {
        return Err(CompareError::invalid(format!(
            "{ctx}: length {} does not match provenance seed count {seed_count}",
            arr.len()
        )));
    }
    let mut out = Vec::with_capacity(seed_count);
    for (idx, item) in arr.iter().enumerate() {
        let v = item.as_u64().ok_or_else(|| {
            CompareError::invalid(format!(
                "{ctx}[{idx}]: expected u64, found {}",
                item.type_name()
            ))
        })?;
        out.push(v);
    }
    Ok(out)
}

fn optional_bool_array(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    seed_count: usize,
    ctx: &str,
) -> Result<Option<Vec<bool>>, CompareError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let actx = format!("{ctx}.{key}");
            let arr = require_array(val, &actx)?;
            if arr.len() != seed_count {
                return Err(CompareError::invalid(format!(
                    "{actx}: length {} does not match provenance seed count {seed_count}",
                    arr.len()
                )));
            }
            let mut out = Vec::with_capacity(seed_count);
            for (idx, item) in arr.iter().enumerate() {
                let b = item.as_bool().ok_or_else(|| {
                    CompareError::invalid(format!(
                        "{actx}[{idx}]: expected boolean, found {}",
                        item.type_name()
                    ))
                })?;
                out.push(b);
            }
            Ok(Some(out))
        }
    }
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

/// Diagnostic Full ADR (`n >= 20`) paired statistical classification (ADR 0008).
///
/// Classifications are strictly diagnostic annotations and **never** change the
/// `compare` exit code (which is governed exclusively by input/coverage
/// validity, provenance, zero-tolerance safety/determinism invariants, and
/// metric floors).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatisticalClassification {
    /// `n >= 20`, 95% paired bootstrap CI excludes zero on the improving side,
    /// two-sided paired Wilcoxon signed-rank `p < 0.05`, and
    /// `|median_delta_raw| >= max(abs, rel * |baseline_median|)`.
    Improved,
    /// `n >= 20`, 95% paired bootstrap CI excludes zero on the regressing side,
    /// two-sided paired Wilcoxon signed-rank `p < 0.05`, and
    /// `|median_delta_raw| >= max(abs, rel * |baseline_median|)`.
    Regressed,
    /// `n >= 20`, but at least one of CI directionality, Wilcoxon `p < 0.05`,
    /// or practical-effect threshold was not cleared.
    Noise,
    /// Paired deltas exist, but `n < 20` (e.g., PR Smoke `n = 5`); Full ADR
    /// significance gating activates at `n >= 20`.
    InsufficientSeeds,
    /// Paired deltas could not be formed (unpaired seeds or unmeasurable seed).
    NotApplicable,
}

impl StatisticalClassification {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Improved => "IMPROVED",
            Self::Regressed => "REGRESSED",
            Self::Noise => "NOISE",
            Self::InsufficientSeeds => "INSUFFICIENT_SEEDS",
            Self::NotApplicable => "NOT_APPLICABLE",
        }
    }
}

/// Two-sided paired Wilcoxon signed-rank test outcome with explicit zero and
/// tie handling documentation.
///
/// Zero-difference pairs (`delta == 0.0`) are excluded prior to ranking
/// (`zero_handling = "exclude_zeros"`). Equal non-zero magnitudes `|delta|`
/// receive exact average mid-ranks. For `nonzero_count <= 64` (covering all
/// PR Smoke, Holdout, and Full ADR suites), the exact two-sided permutation
/// p-value is computed over the observed mid-rank multiset using exact 128-bit
/// integer dynamic programming (`method = "exact"`,
/// `tie_handling = "midrank_exact"`). For `nonzero_count > 64`, a tie-corrected
/// normal approximation with continuity correction is used.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct WilcoxonTestResult {
    pub nonzero_count: usize,
    pub zero_count: usize,
    pub has_ties: bool,
    pub w_plus: f64,
    pub w_minus: f64,
    pub w_stat: f64,
    pub p_value: f64,
    pub significant: bool,
    pub method: &'static str,
    pub tie_handling: &'static str,
    pub zero_handling: &'static str,
}

/// Exact two-sided paired sign test outcome (**diagnostic only**, never an
/// alternative gate to Wilcoxon `p < 0.05`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SignTestResult {
    pub positive_count: usize,
    pub negative_count: usize,
    pub zero_count: usize,
    pub nonzero_count: usize,
    pub p_value: f64,
}

/// Complete paired statistical diagnostics for one active metric row.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PairedStatisticalChecks {
    pub paired_seed_count: usize,
    pub median_delta_raw: f64,
    pub min_practical_effect_abs: Option<f64>,
    pub min_practical_effect_rel: Option<f64>,
    pub practical_effect_threshold_raw: f64,
    pub ci_excludes_zero_improving: bool,
    pub ci_excludes_zero_regressing: bool,
    pub clears_practical_effect: bool,
    pub wilcoxon: WilcoxonTestResult,
    pub sign_test: SignTestResult,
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
    pub classification: StatisticalClassification,
    pub statistical_checks: Option<PairedStatisticalChecks>,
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
    pub unscheduled_scenario_dimensions: BTreeMap<String, Vec<String>>,
    pub passed: bool,
}

/// Options governing [`compare_scorecards`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompareOptions {
    pub allow_rebaseline_audit: bool,
}

/// Compare `baseline` and `candidate` scorecard reports against `thresholds`
/// according to ADR 0008's provenance, zero-tolerance invariant, paired-seed,
/// per-profile floor, and Full ADR paired statistical rules.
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

    let expected_scenarios =
        thresholds.expected_scenarios_for_suite(&candidate.provenance.suite)?;
    validate_scenario_and_profile_coverage(baseline, candidate, thresholds, &expected_scenarios)?;

    let seeds_paired = baseline.provenance.seeds == candidate.provenance.seeds;
    let total_seeds = candidate.provenance.seeds.len();
    if seeds_paired
        && total_seeds >= FULL_ADR_MIN_SEEDS
        && thresholds.bootstrap_resamples != DEFAULT_BOOTSTRAP_RESAMPLES
    {
        return Err(CompareError::invalid(format!(
            "Full ADR paired comparisons (n = {total_seeds} >= {FULL_ADR_MIN_SEEDS}) require bootstrap_resamples == {DEFAULT_BOOTSTRAP_RESAMPLES} per ADR 0008, found {}",
            thresholds.bootstrap_resamples
        )));
    }
    let active_rollout_dimensions: Vec<&str> = ALL_DIMENSIONS
        .iter()
        .filter_map(|(name, _)| {
            thresholds
                .dimensions
                .get(*name)
                .filter(|d| d.status == DimensionStatus::Active)
                .map(|_| *name)
        })
        .collect();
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
    let mut unscheduled_scenario_dimensions = BTreeMap::new();

    for &scenario_name in &expected_scenarios {
        let threshold_profiles = &thresholds.scenarios[scenario_name];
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

        let scenario_active_dims: BTreeSet<&str> = threshold_profiles["direct"]
            .keys()
            .map(String::as_str)
            .collect();
        let unscheduled: Vec<String> = active_rollout_dimensions
            .iter()
            .filter(|dim| !scenario_active_dims.contains(*dim))
            .map(|dim| (*dim).to_owned())
            .collect();
        if !unscheduled.is_empty() {
            unscheduled_scenario_dimensions.insert(scenario_name.to_owned(), unscheduled);
        }

        // Emit profiles in canonical order (`direct`, `tor`, `dual`) without
        // ever averaging profiles together.
        let mut ordered_profiles: Vec<&String> = threshold_profiles.keys().collect();
        ordered_profiles.sort_by_key(|p| (canonical_profile_order(p), (*p).as_str()));

        for profile_name in ordered_profiles {
            let threshold_dims = &threshold_profiles[profile_name];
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

            // Enforce exact dimension activation parity across baseline,
            // candidate, and thresholds for all 8 canonical dimensions:
            // unscheduled dimensions must stay `not_yet_active`, while
            // scheduled dimensions (including failed runs) must stay `active`.
            for (dim_name, _) in ALL_DIMENSIONS {
                let base_dim = base_entry.dimensions.get(dim_name).ok_or_else(|| {
                    CompareError::invalid(format!(
                        "baseline scenario '{scenario_name}' profile '{profile_name}' is missing canonical dimension '{dim_name}'"
                    ))
                })?;
                let cand_dim = cand_entry.dimensions.get(dim_name).ok_or_else(|| {
                    CompareError::invalid(format!(
                        "candidate scenario '{scenario_name}' profile '{profile_name}' is missing canonical dimension '{dim_name}'"
                    ))
                })?;

                if threshold_dims.contains_key(dim_name) {
                    if base_dim.status != DimensionStatus::Active {
                        return Err(CompareError::invalid(format!(
                            "baseline scenario '{scenario_name}' profile '{profile_name}' dimension '{dim_name}' must be 'active' (required by thresholds)"
                        )));
                    }
                    if cand_dim.status != DimensionStatus::Active {
                        return Err(CompareError::invalid(format!(
                            "candidate scenario '{scenario_name}' profile '{profile_name}' dimension '{dim_name}' must be 'active' (a scheduled but failed measurement cannot be marked 'not_yet_active')"
                        )));
                    }
                } else {
                    if base_dim.status != DimensionStatus::NotYetActive {
                        return Err(CompareError::invalid(format!(
                            "thresholds '{scenario_name}/{profile_name}' is missing active dimension '{dim_name}' present in baseline scorecard"
                        )));
                    }
                    if cand_dim.status != DimensionStatus::NotYetActive {
                        return Err(CompareError::invalid(format!(
                            "thresholds '{scenario_name}/{profile_name}' is missing active dimension '{dim_name}' present in candidate scorecard (cannot skip active dimension floors)"
                        )));
                    }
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

            // Evaluate every active dimension in canonical ADR 0008 stage order.
            let mut ordered_dims: Vec<&String> = threshold_dims.keys().collect();
            ordered_dims.sort_by_key(|d| (canonical_dimension_order(d), (*d).as_str()));

            for dim_name in ordered_dims {
                let threshold_metrics = &threshold_dims[dim_name];
                let base_dim = &base_entry.dimensions[dim_name];
                let cand_dim = &cand_entry.dimensions[dim_name];

                // Reject active primary metrics present in baseline or
                // candidate that were omitted from thresholds (e.g., daily
                // steady-state traffic rate when window_days >= 0.25).
                for extra_metric in base_dim.metrics.keys() {
                    if !threshold_metrics.contains_key(extra_metric) {
                        return Err(CompareError::invalid(format!(
                            "thresholds '{scenario_name}/{profile_name}/{dim_name}' is missing active metric '{extra_metric}' present in baseline scorecard"
                        )));
                    }
                }
                for extra_metric in cand_dim.metrics.keys() {
                    if !threshold_metrics.contains_key(extra_metric) {
                        return Err(CompareError::invalid(format!(
                            "thresholds '{scenario_name}/{profile_name}/{dim_name}' is missing active metric '{extra_metric}' present in candidate scorecard (cannot skip active metric floors)"
                        )));
                    }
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

                    // Refuse to compare incompatible units or raw metric formulas
                    // (e.g., pre-sharding objects vs. future shards, or ms vs. s).
                    if base_metric.raw_kind != cand_metric.raw_kind {
                        return Err(CompareError::invalid(format!(
                            "'{scenario_name}/{profile_name}/{dim_name}.{metric_name}': incompatible raw metric representations between baseline ({:?}) and candidate ({:?})",
                            base_metric.raw_kind, cand_metric.raw_kind
                        )));
                    }
                    if base_metric.unit != cand_metric.unit {
                        return Err(CompareError::invalid(format!(
                            "'{scenario_name}/{profile_name}/{dim_name}.{metric_name}': incompatible metric units between baseline ({:?}) and candidate ({:?}); unit changes require a standalone re-baseline per ADR 0008",
                            base_metric.unit.map(MetricUnit::as_str),
                            cand_metric.unit.map(MetricUnit::as_str),
                        )));
                    }
                    if let Some(bu) = base_metric.unit
                        && bu != threshold.unit
                    {
                        return Err(CompareError::invalid(format!(
                            "'{scenario_name}/{profile_name}/{dim_name}.{metric_name}': baseline unit '{}' does not match threshold unit '{}'",
                            bu.as_str(),
                            threshold.unit.as_str()
                        )));
                    }
                    if let Some(cu) = cand_metric.unit
                        && cu != threshold.unit
                    {
                        return Err(CompareError::invalid(format!(
                            "'{scenario_name}/{profile_name}/{dim_name}.{metric_name}': candidate unit '{}' does not match threshold unit '{}'",
                            cu.as_str(),
                            threshold.unit.as_str()
                        )));
                    }

                    let (paired_delta, statistical_checks, classification) = if seeds_paired {
                        compute_paired_statistics(
                            base_metric,
                            cand_metric,
                            threshold,
                            thresholds.bootstrap_resamples,
                            thresholds.bootstrap_seed,
                            scenario_name,
                            profile_name,
                            dim_name,
                            metric_name,
                        )
                    } else {
                        (None, None, StatisticalClassification::NotApplicable)
                    };

                    let null_seed_count =
                        cand_metric.per_seed.iter().filter(|v| v.is_none()).count();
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
                    } else {
                        if let Some(cand_med) = cand_metric.median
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
                        if null_seed_count > 0 && threshold.worst_seed_floor.is_none() {
                            failure_reasons.push(format!(
                                "{null_seed_count}/{total_seeds} seed(s) are null/UNMEASURABLE (any active null value fails floor automatically per ADR 0008)"
                            ));
                        }
                    }

                    if dim_name == "durability"
                        && metric_name == "recovery_time_s"
                        && cand_dim.recovery_completed == Some(false)
                    {
                        failure_reasons.push(
                            "recovery_completed is false (incomplete post-departure redundancy recovery fails recovery_time_s floor per ADR 0008)"
                                .to_owned(),
                        );
                    }

                    if dim_name == "edit_cost" && cand_dim.edit_converged == Some(false) {
                        failure_reasons.push(
                            "edit_converged is false (uncommitted or unconverged edit fails all applicable Edit Cost floors per ADR 0008)"
                                .to_owned(),
                        );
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
                        scenario: scenario_name.to_owned(),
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
                        classification,
                        statistical_checks,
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
        unscheduled_scenario_dimensions,
        passed,
    })
}

fn validate_scenario_and_profile_coverage(
    baseline: &ParsedScorecardReport,
    candidate: &ParsedScorecardReport,
    thresholds: &ThresholdsConfig,
    expected_scenarios: &BTreeSet<&str>,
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
        if !expected_scenarios.contains(scenario_name.as_str()) {
            if thresholds.scenarios.contains_key(scenario_name) {
                return Err(CompareError::invalid(format!(
                    "candidate scorecard scenario '{scenario_name}' does not belong to suite '{}' declared in thresholds.suites",
                    candidate.provenance.suite
                )));
            }
            return Err(CompareError::invalid(format!(
                "thresholds is missing scenario '{scenario_name}' present in candidate scorecard (cannot skip safety invariants or floors)"
            )));
        }
    }
    for scenario_name in baseline.scenarios.keys() {
        if !expected_scenarios.contains(scenario_name.as_str()) {
            if thresholds.scenarios.contains_key(scenario_name) {
                return Err(CompareError::invalid(format!(
                    "baseline scorecard scenario '{scenario_name}' does not belong to suite '{}' declared in thresholds.suites",
                    candidate.provenance.suite
                )));
            }
            return Err(CompareError::invalid(format!(
                "thresholds is missing scenario '{scenario_name}' present in baseline scorecard"
            )));
        }
    }

    let suite_required_profiles = if thresholds.suites.is_some() {
        required_profiles_for_suite(&candidate.provenance.suite)
    } else {
        &REQUIRED_PROFILES
    };

    for &scenario_name in expected_scenarios {
        let threshold_profiles = &thresholds.scenarios[scenario_name];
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

        for &required_profile in suite_required_profiles {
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
        for profile_name in threshold_profiles.keys() {
            if !base_profiles.contains_key(profile_name) {
                return Err(CompareError::invalid(format!(
                    "baseline scorecard scenario '{scenario_name}' is missing profile '{profile_name}' declared in thresholds"
                )));
            }
            if !cand_profiles.contains_key(profile_name) {
                return Err(CompareError::invalid(format!(
                    "candidate scorecard scenario '{scenario_name}' is missing profile '{profile_name}' declared in thresholds"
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
            MetricUnit::Seconds => format!("{value:.6} s"),
            MetricUnit::Rate => format!("{:.6}%", value * 100.0),
            MetricUnit::Ratio => format!("{value:.6}x"),
            MetricUnit::GbPerUsefulGb => format!("{value:.6} GB/GB"),
            MetricUnit::GbPerUsefulGbPerDay => format!("{value:.6} GB/GB/day"),
            MetricUnit::Bytes => format!("{value} B"),
            MetricUnit::ObjectsPreSharding => format!("{value} obj"),
            MetricUnit::Shards => format!("{value} shards"),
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

/// Exact paired delta preserving lossless zero checks, signs, and magnitude
/// ordering for integers, 64-bit ratios, and 128-bit byte-ns ratios so
/// binary floating-point subtraction drift cannot split exact Wilcoxon ties.
#[derive(Clone, Copy, Debug)]
enum ExactPairedDelta {
    Int128(i128),
    RatU128 {
        positive: bool,
        abs_num: u128,
        den: u128,
    },
    RatU256 {
        positive: bool,
        abs_num: [u64; 4],
        den: [u64; 4],
    },
    #[cfg(test)]
    Float(f64),
}

impl ExactPairedDelta {
    fn is_zero(self) -> bool {
        match self {
            Self::Int128(d) => d == 0,
            Self::RatU128 { abs_num, .. } => abs_num == 0,
            Self::RatU256 { abs_num, .. } => abs_num == [0; 4],
            #[cfg(test)]
            Self::Float(d) => d == 0.0,
        }
    }

    fn is_positive(self) -> bool {
        match self {
            Self::Int128(d) => d > 0,
            Self::RatU128 {
                positive, abs_num, ..
            } => abs_num > 0 && positive,
            Self::RatU256 {
                positive, abs_num, ..
            } => abs_num != [0; 4] && positive,
            #[cfg(test)]
            Self::Float(d) => d > 0.0,
        }
    }

    fn is_negative(self) -> bool {
        !self.is_zero() && !self.is_positive()
    }

    fn cmp_signed(self, other: Self) -> std::cmp::Ordering {
        let sign_rank = |d: Self| -> i8 {
            if d.is_negative() {
                -1
            } else if d.is_positive() {
                1
            } else {
                0
            }
        };
        match sign_rank(self).cmp(&sign_rank(other)) {
            std::cmp::Ordering::Equal => {
                if self.is_negative() {
                    other.cmp_abs(self)
                } else {
                    self.cmp_abs(other)
                }
            }
            ord => ord,
        }
    }

    fn to_f64_raw(self, raw_kind: RawMetricKind) -> f64 {
        match self {
            Self::Int128(d) => match raw_kind {
                RawMetricKind::DurationNsMs => (d as f64) / 1_000_000.0,
                RawMetricKind::DurationNsSecs => (d as f64) / 1_000_000_000.0,
                _ => d as f64,
            },
            Self::RatU128 {
                positive,
                abs_num,
                den,
            } => {
                if abs_num == 0 {
                    0.0
                } else {
                    let mag = (abs_num as f64) / (den as f64);
                    if positive { mag } else { -mag }
                }
            }
            Self::RatU256 {
                positive,
                abs_num,
                den,
            } => {
                if abs_num == [0; 4] {
                    0.0
                } else {
                    let mag = u256_to_f64(abs_num) / u256_to_f64(den);
                    if positive { mag } else { -mag }
                }
            }
            #[cfg(test)]
            Self::Float(d) => d,
        }
    }

    fn to_f64_display(self, raw_kind: RawMetricKind, unit: MetricUnit) -> f64 {
        match unit {
            MetricUnit::Rate => match self {
                Self::RatU128 {
                    positive,
                    abs_num,
                    den,
                } => {
                    if abs_num == 0 {
                        0.0
                    } else {
                        let mag = match abs_num.checked_mul(100) {
                            Some(scaled) => (scaled as f64) / (den as f64),
                            None => (abs_num as f64) * 100.0 / (den as f64),
                        };
                        if positive { mag } else { -mag }
                    }
                }
                _ => self.to_f64_raw(raw_kind) * 100.0,
            },
            _ => self.to_f64_raw(raw_kind),
        }
    }

    fn abs_exact_raw(self, raw_kind: RawMetricKind) -> ExactNonNegRational {
        match self {
            Self::Int128(d) => {
                let scale = match raw_kind {
                    RawMetricKind::DurationNsMs => 1_000_000u64,
                    RawMetricKind::DurationNsSecs => 1_000_000_000u64,
                    _ => 1u64,
                };
                ExactNonNegRational::new(
                    BigUint::from_u128(d.unsigned_abs()),
                    BigUint::from_u64(scale),
                )
            }
            Self::RatU128 { abs_num, den, .. } => {
                ExactNonNegRational::new(BigUint::from_u128(abs_num), BigUint::from_u128(den))
            }
            Self::RatU256 { abs_num, den, .. } => {
                ExactNonNegRational::new(BigUint::from_u256(abs_num), BigUint::from_u256(den))
            }
            #[cfg(test)]
            Self::Float(d) => {
                DecimalBound::from_f64(d.abs())
                    .expect("finite test delta")
                    .exact
            }
        }
    }

    fn cmp_abs(self, other: Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Int128(a), Self::Int128(b)) => a.unsigned_abs().cmp(&b.unsigned_abs()),
            (
                Self::RatU128 {
                    abs_num: na,
                    den: da,
                    ..
                },
                Self::RatU128 {
                    abs_num: nb,
                    den: db,
                    ..
                },
            ) => RatioPairU128::new(na, da).cmp_valid(RatioPairU128::new(nb, db)),
            (
                Self::RatU256 {
                    abs_num: na,
                    den: da,
                    ..
                },
                Self::RatU256 {
                    abs_num: nb,
                    den: db,
                    ..
                },
            ) => cmp_u256_ratios(na, da, nb, db),
            #[cfg(test)]
            (Self::Float(a), Self::Float(b)) => a.abs().total_cmp(&b.abs()),
            _ => unreachable!("exact paired deltas in one metric share one representation"),
        }
    }
}

fn u256_to_f64(v: [u64; 4]) -> f64 {
    const TWO_64: f64 = 18_446_744_073_709_551_616.0;
    const TWO_128: f64 = TWO_64 * TWO_64;
    const TWO_192: f64 = TWO_128 * TWO_64;
    (v[3] as f64) * TWO_192 + (v[2] as f64) * TWO_128 + (v[1] as f64) * TWO_64 + (v[0] as f64)
}

fn u256_from_mul_u128(a: u128, b: u128) -> [u64; 4] {
    let al = [a as u64, (a >> 64) as u64];
    let bl = [b as u64, (b >> 64) as u64];
    let mut out = [0u64; 4];
    for i in 0..2 {
        let mut carry = 0u128;
        for j in 0..2 {
            let prod = u128::from(al[i]) * u128::from(bl[j]) + u128::from(out[i + j]) + carry;
            out[i + j] = prod as u64;
            carry = prod >> 64;
        }
        out[i + 2] = carry as u64;
    }
    out
}

fn u256_cmp(a: [u64; 4], b: [u64; 4]) -> std::cmp::Ordering {
    for idx in (0..4).rev() {
        match a[idx].cmp(&b[idx]) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }
    }
    std::cmp::Ordering::Equal
}

fn u256_sub(larger: [u64; 4], smaller: [u64; 4]) -> [u64; 4] {
    let mut out = [0u64; 4];
    let mut borrow = 0u64;
    for i in 0..4 {
        let (d1, b1) = larger[i].overflowing_sub(smaller[i]);
        let (d2, b2) = d1.overflowing_sub(borrow);
        out[i] = d2;
        borrow = u64::from(b1 || b2);
    }
    out
}

fn u512_from_mul_u256(a: [u64; 4], b: [u64; 4]) -> [u64; 8] {
    let mut out = [0u64; 8];
    for i in 0..4 {
        let mut carry = 0u128;
        for j in 0..4 {
            let prod = u128::from(a[i]) * u128::from(b[j]) + u128::from(out[i + j]) + carry;
            out[i + j] = prod as u64;
            carry = prod >> 64;
        }
        out[i + 4] = carry as u64;
    }
    out
}

fn cmp_u256_ratios(na: [u64; 4], da: [u64; 4], nb: [u64; 4], db: [u64; 4]) -> std::cmp::Ordering {
    let lhs = u512_from_mul_u256(na, db);
    let rhs = u512_from_mul_u256(nb, da);
    for idx in (0..8).rev() {
        match lhs[idx].cmp(&rhs[idx]) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }
    }
    std::cmp::Ordering::Equal
}

fn build_exact_paired_deltas(
    base: &RawPerSeedValues,
    cand: &RawPerSeedValues,
) -> Option<Vec<ExactPairedDelta>> {
    match (base, cand) {
        (RawPerSeedValues::U64(bs), RawPerSeedValues::U64(cs)) if bs.len() == cs.len() => {
            let mut out = Vec::with_capacity(bs.len());
            for (&b, &c) in bs.iter().zip(cs.iter()) {
                let (Some(bv), Some(cv)) = (b, c) else {
                    return None;
                };
                out.push(ExactPairedDelta::Int128(i128::from(cv) - i128::from(bv)));
            }
            Some(out)
        }
        (RawPerSeedValues::RatioU64(bs), RawPerSeedValues::RatioU64(cs))
            if bs.len() == cs.len() =>
        {
            let mut out = Vec::with_capacity(bs.len());
            for (&b, &c) in bs.iter().zip(cs.iter()) {
                if b.denominator == 0 || c.denominator == 0 {
                    return None;
                }
                let c_cross = u128::from(c.numerator) * u128::from(b.denominator);
                let b_cross = u128::from(b.numerator) * u128::from(c.denominator);
                let den = u128::from(c.denominator) * u128::from(b.denominator);
                out.push(ExactPairedDelta::RatU128 {
                    positive: c_cross > b_cross,
                    abs_num: c_cross.abs_diff(b_cross),
                    den,
                });
            }
            Some(out)
        }
        (RawPerSeedValues::RatioU128(bs), RawPerSeedValues::RatioU128(cs))
            if bs.len() == cs.len() =>
        {
            let mut out = Vec::with_capacity(bs.len());
            for (&b, &c) in bs.iter().zip(cs.iter()) {
                if b.denominator == 0 || c.denominator == 0 {
                    return None;
                }
                let c_cross = u256_from_mul_u128(c.numerator, b.denominator);
                let b_cross = u256_from_mul_u128(b.numerator, c.denominator);
                let den = u256_from_mul_u128(c.denominator, b.denominator);
                let (positive, abs_num) = match u256_cmp(c_cross, b_cross) {
                    std::cmp::Ordering::Greater => (true, u256_sub(c_cross, b_cross)),
                    std::cmp::Ordering::Less => (false, u256_sub(b_cross, c_cross)),
                    std::cmp::Ordering::Equal => (false, [0; 4]),
                };
                out.push(ExactPairedDelta::RatU256 {
                    positive,
                    abs_num,
                    den,
                });
            }
            Some(out)
        }
        _ => None,
    }
}

fn exact_baseline_median(
    raw: &RawPerSeedValues,
    raw_kind: RawMetricKind,
) -> Option<ExactNonNegRational> {
    match raw {
        RawPerSeedValues::U64(vals) if !vals.is_empty() => {
            let mut present = Vec::with_capacity(vals.len());
            for &v in vals {
                present.push(v?);
            }
            present.sort_unstable();
            let med = present[nearest_rank_index(present.len(), 50)];
            let scale = match raw_kind {
                RawMetricKind::DurationNsMs => 1_000_000u64,
                RawMetricKind::DurationNsSecs => 1_000_000_000u64,
                _ => 1u64,
            };
            Some(ExactNonNegRational::new(
                BigUint::from_u64(med),
                BigUint::from_u64(scale),
            ))
        }
        RawPerSeedValues::RatioU64(vals) if !vals.is_empty() => {
            if vals.iter().any(|p| p.denominator == 0) {
                return None;
            }
            let mut sorted = vals.clone();
            sorted.sort_by(|a, b| {
                (u128::from(a.numerator) * u128::from(b.denominator))
                    .cmp(&(u128::from(b.numerator) * u128::from(a.denominator)))
            });
            let med = sorted[nearest_rank_index(sorted.len(), 50)];
            Some(ExactNonNegRational::new(
                BigUint::from_u64(med.numerator),
                BigUint::from_u64(med.denominator),
            ))
        }
        RawPerSeedValues::RatioU128(vals) if !vals.is_empty() => {
            if vals.iter().any(|p| p.denominator == 0) {
                return None;
            }
            let mut sorted = vals.clone();
            sorted.sort_by(|a, b| a.cmp_valid(*b));
            let med = sorted[nearest_rank_index(sorted.len(), 50)];
            Some(ExactNonNegRational::new(
                BigUint::from_u128(med.numerator),
                BigUint::from_u128(med.denominator),
            ))
        }
        _ => None,
    }
}

/// Compute exact paired per-seed deltas, deterministic 95% ChaCha20 bootstrap
/// CI, exact two-sided paired Wilcoxon signed-rank test (with exact raw
/// integer/rational tie and zero handling), diagnostic exact paired sign test,
/// practical-effect clearance (`max(abs, rel * |base|)` in raw metric units),
/// and Full ADR (`n >= 20`) diagnostic classification requiring directional
/// agreement between the bootstrap CI and Wilcoxon signed-rank test.
#[allow(clippy::too_many_arguments)]
fn compute_paired_statistics(
    baseline: &ParsedMetricData,
    candidate: &ParsedMetricData,
    threshold: &MetricThreshold,
    resamples: usize,
    bootstrap_seed: u64,
    scenario: &str,
    profile: &str,
    dimension: &str,
    metric: &str,
) -> (
    Option<PairedDeltaSummary>,
    Option<PairedStatisticalChecks>,
    StatisticalClassification,
) {
    if baseline.per_seed.is_empty() || baseline.per_seed.len() != candidate.per_seed.len() {
        return (None, None, StatisticalClassification::NotApplicable);
    }

    let Some(exact_deltas) =
        build_exact_paired_deltas(&baseline.raw_per_seed, &candidate.raw_per_seed)
    else {
        return (None, None, StatisticalClassification::NotApplicable);
    };

    let Some((paired_delta, median_exact, ci95_low_exact, ci95_high_exact)) =
        compute_paired_delta_from_exact(
            &exact_deltas,
            baseline.raw_kind,
            threshold.unit,
            resamples,
            bootstrap_seed,
            scenario,
            profile,
            dimension,
            metric,
        )
    else {
        return (None, None, StatisticalClassification::NotApplicable);
    };

    let n = exact_deltas.len();
    let median_delta_raw = median_exact.to_f64_raw(baseline.raw_kind);

    let wilcoxon = compute_wilcoxon_from_exact(&exact_deltas);
    let sign_test = compute_sign_test_from_exact(&exact_deltas);

    let abs_median_exact = median_exact.abs_exact_raw(baseline.raw_kind);
    let base_median_exact = exact_baseline_median(&baseline.raw_per_seed, baseline.raw_kind)
        .unwrap_or_else(ExactNonNegRational::zero);

    let abs_bound_exact = threshold
        .min_practical_effect_abs
        .as_ref()
        .map(|b| &b.exact);
    let rel_bound_exact = threshold
        .min_practical_effect_rel
        .as_ref()
        .map(|b| b.exact.mul(&base_median_exact));

    let effective_threshold_exact = match (abs_bound_exact, rel_bound_exact) {
        (Some(abs), Some(rel)) => {
            if abs.cmp_val(&rel).is_ge() {
                abs.clone()
            } else {
                rel
            }
        }
        (Some(abs), None) => abs.clone(),
        (None, Some(rel)) => rel,
        (None, None) => ExactNonNegRational::zero(),
    };

    let practical_effect_threshold_raw = effective_threshold_exact.to_f64();
    let clears_practical_effect = if effective_threshold_exact.is_zero() {
        !median_exact.is_zero()
    } else {
        abs_median_exact.cmp_val(&effective_threshold_exact).is_ge()
    };

    let (ci_excludes_zero_improving, ci_excludes_zero_regressing) = match threshold.direction {
        MetricDirection::LowerIsBetter => {
            (ci95_high_exact.is_negative(), ci95_low_exact.is_positive())
        }
        MetricDirection::HigherIsBetter => {
            (ci95_low_exact.is_positive(), ci95_high_exact.is_negative())
        }
    };

    // Require Wilcoxon rank-sum direction (`W-` vs `W+`) to agree with the
    // claimed direction so skewed distributions with opposite-sign Wilcoxon
    // significance never misclassify a regression as an improvement.
    let (wilcoxon_improving, wilcoxon_regressing) = match threshold.direction {
        MetricDirection::LowerIsBetter => (
            wilcoxon.significant && wilcoxon.w_minus > wilcoxon.w_plus,
            wilcoxon.significant && wilcoxon.w_plus > wilcoxon.w_minus,
        ),
        MetricDirection::HigherIsBetter => (
            wilcoxon.significant && wilcoxon.w_plus > wilcoxon.w_minus,
            wilcoxon.significant && wilcoxon.w_minus > wilcoxon.w_plus,
        ),
    };

    let classification = if n < FULL_ADR_MIN_SEEDS {
        StatisticalClassification::InsufficientSeeds
    } else if ci_excludes_zero_improving && wilcoxon_improving && clears_practical_effect {
        StatisticalClassification::Improved
    } else if ci_excludes_zero_regressing && wilcoxon_regressing && clears_practical_effect {
        StatisticalClassification::Regressed
    } else {
        StatisticalClassification::Noise
    };

    let checks = PairedStatisticalChecks {
        paired_seed_count: n,
        median_delta_raw,
        min_practical_effect_abs: threshold
            .min_practical_effect_abs
            .as_ref()
            .map(DecimalBound::as_f64),
        min_practical_effect_rel: threshold
            .min_practical_effect_rel
            .as_ref()
            .map(DecimalBound::as_f64),
        practical_effect_threshold_raw,
        ci_excludes_zero_improving,
        ci_excludes_zero_regressing,
        clears_practical_effect,
        wilcoxon,
        sign_test,
    };

    (Some(paired_delta), Some(checks), classification)
}

/// Two-sided paired Wilcoxon signed-rank test on raw paired deltas.
///
/// - **Zero handling:** exact zero deltas are excluded before ranking
///   (`zero_handling = "exclude_zeros"`). If all deltas are zero, returns
///   `p_value = 1.0`.
/// - **Tie handling:** equal non-zero `|d|` values receive exact average
///   mid-ranks (`2 * rank` is always an exact integer).
/// - **p-value:** for `nonzero_count <= 64`, computes the exact two-sided
///   conditional permutation p-value over the observed mid-rank multiset via
///   exact 128-bit integer DP (`method = "exact"`,
///   `tie_handling = "midrank_exact"`). For `nonzero_count > 64`, computes the
///   tie-corrected normal approximation with continuity correction.
#[cfg(test)]
#[must_use]
pub fn compute_wilcoxon_signed_rank(raw_deltas: &[f64]) -> WilcoxonTestResult {
    let exact: Vec<ExactPairedDelta> = raw_deltas
        .iter()
        .copied()
        .map(ExactPairedDelta::Float)
        .collect();
    compute_wilcoxon_from_exact(&exact)
}

fn compute_wilcoxon_from_exact(deltas: &[ExactPairedDelta]) -> WilcoxonTestResult {
    let mut nonzero: Vec<ExactPairedDelta> = Vec::with_capacity(deltas.len());
    let mut zero_count = 0usize;
    for &d in deltas {
        if d.is_zero() {
            zero_count += 1;
        } else {
            nonzero.push(d);
        }
    }

    let m = nonzero.len();
    if m == 0 {
        return WilcoxonTestResult {
            nonzero_count: 0,
            zero_count,
            has_ties: false,
            w_plus: 0.0,
            w_minus: 0.0,
            w_stat: 0.0,
            p_value: 1.0,
            significant: false,
            method: "exact",
            tie_handling: "midrank_exact",
            zero_handling: "exclude_zeros",
        };
    }

    nonzero.sort_by(|a, b| a.cmp_abs(*b));

    let mut two_ranks: Vec<usize> = Vec::with_capacity(m);
    let mut two_w_plus: usize = 0;
    let mut two_w_minus: usize = 0;
    let mut has_ties = false;
    let mut tie_group_sizes: Vec<usize> = Vec::new();

    let mut start = 0;
    while start < m {
        let mut end = start + 1;
        while end < m && nonzero[end].cmp_abs(nonzero[start]).is_eq() {
            end += 1;
        }
        let group_len = end - start;
        if group_len > 1 {
            has_ties = true;
            tie_group_sizes.push(group_len);
        }
        // 1-based ranks span (start + 1)..=end, so 2 * average_mid_rank is
        // exact integer `(start + 1) + end`.
        let two_mid_rank = (start + 1) + end;
        for &entry in &nonzero[start..end] {
            two_ranks.push(two_mid_rank);
            if entry.is_positive() {
                two_w_plus += two_mid_rank;
            } else {
                two_w_minus += two_mid_rank;
            }
        }
        start = end;
    }

    let w_plus = (two_w_plus as f64) / 2.0;
    let w_minus = (two_w_minus as f64) / 2.0;
    let two_w_min = two_w_plus.min(two_w_minus);
    let w_stat = (two_w_min as f64) / 2.0;
    let total_two_rank_sum = m * (m + 1);

    let (p_value, method, tie_handling) = if m <= EXACT_WILCOXON_MAX_NONZERO {
        let p = if 2 * two_w_min == total_two_rank_sum {
            1.0
        } else {
            let mut dp = vec![0u128; two_w_min + 1];
            dp[0] = 1;
            for &two_r in &two_ranks {
                if two_r <= two_w_min {
                    for s in (two_r..=two_w_min).rev() {
                        dp[s] += dp[s - two_r];
                    }
                }
            }
            let tail: u128 = dp.into_iter().sum();
            let total_outcomes: u128 = 1u128 << m;
            let two_tail = tail.saturating_mul(2).min(total_outcomes);
            ((two_tail as f64) / (total_outcomes as f64)).clamp(0.0, 1.0)
        };
        (p, "exact", "midrank_exact")
    } else {
        let mf = m as f64;
        let mean = mf * (mf + 1.0) / 4.0;
        let tie_corr: f64 = tie_group_sizes
            .iter()
            .map(|&t| {
                let tf = t as f64;
                (tf * tf * tf - tf) / 48.0
            })
            .sum();
        let variance = mf * (mf + 1.0) * (2.0 * mf + 1.0) / 24.0 - tie_corr;
        let p = if variance <= 0.0 {
            1.0
        } else {
            let z = ((w_stat - mean).abs() - 0.5).max(0.0) / variance.sqrt();
            erfc_approx(z / std::f64::consts::SQRT_2)
        };
        (p, "normal_approx", "midrank_tie_corrected")
    };

    WilcoxonTestResult {
        nonzero_count: m,
        zero_count,
        has_ties,
        w_plus,
        w_minus,
        w_stat,
        p_value,
        significant: p_value < WILCOXON_ALPHA,
        method,
        tie_handling,
        zero_handling: "exclude_zeros",
    }
}

/// Exact two-sided paired sign test on raw paired deltas (diagnostic only).
#[cfg(test)]
#[must_use]
pub fn compute_exact_sign_test(raw_deltas: &[f64]) -> SignTestResult {
    let exact: Vec<ExactPairedDelta> = raw_deltas
        .iter()
        .copied()
        .map(ExactPairedDelta::Float)
        .collect();
    compute_sign_test_from_exact(&exact)
}

fn compute_sign_test_from_exact(deltas: &[ExactPairedDelta]) -> SignTestResult {
    let mut positive_count = 0usize;
    let mut negative_count = 0usize;
    let mut zero_count = 0usize;
    for &d in deltas {
        if d.is_zero() {
            zero_count += 1;
        } else if d.is_positive() {
            positive_count += 1;
        } else {
            negative_count += 1;
        }
    }
    let m = positive_count + negative_count;
    let p_value = if m == 0 {
        1.0
    } else {
        let k = positive_count.min(negative_count);
        if 2 * k == m {
            1.0
        } else if m <= 100 {
            let mut coeff: u128 = 1;
            let mut tail: u128 = 1;
            for i in 1..=k {
                coeff = coeff * ((m - i + 1) as u128) / (i as u128);
                tail += coeff;
            }
            let total: u128 = 1u128 << m;
            let two_tail = tail.saturating_mul(2).min(total);
            ((two_tail as f64) / (total as f64)).clamp(0.0, 1.0)
        } else {
            exact_two_sided_binomial_tail_f64(m, k)
        }
    };

    SignTestResult {
        positive_count,
        negative_count,
        zero_count,
        nonzero_count: m,
        p_value,
    }
}

/// Normalize a positive finite `f64` into `[1.0, 2.0)` while accumulating the
/// exact binary exponent shift into `exp2` (zero rounding error).
fn normalize_mantissa(mut mant: f64, mut exp2: i64) -> (f64, i64) {
    if mant == 0.0 || !mant.is_finite() {
        return (mant, exp2);
    }
    let bits = mant.to_bits();
    let biased_exp = ((bits >> 52) & 0x7ff) as i64;
    if biased_exp == 0 {
        while mant < 1.0 {
            mant *= 2.0;
            exp2 -= 1;
        }
        return (mant, exp2);
    }
    let delta = biased_exp - 1023;
    if delta != 0 {
        let normalized_bits = (bits & !(0x7ffu64 << 52)) | (1023u64 << 52);
        mant = f64::from_bits(normalized_bits);
        exp2 += delta;
    }
    (mant, exp2)
}

/// Multiply `val` by `2^exp2` using exact power-of-2 IEEE 754 scaling,
/// preserving exact subnormal results and cleanly underflowing below `2^-1074`.
fn scale_by_pow2(mut val: f64, mut exp2: i64) -> f64 {
    if val == 0.0 || !val.is_finite() {
        return val;
    }
    while exp2 > 1023 {
        val *= f64::from_bits(2046u64 << 52);
        exp2 -= 1023;
    }
    while exp2 < -1022 {
        val *= f64::from_bits(1u64 << 52);
        exp2 += 1022;
        if val == 0.0 {
            return 0.0;
        }
    }
    let scale = f64::from_bits(((exp2 + 1023) as u64) << 52);
    val * scale
}

/// Numerically stable exact two-sided binomial tail
/// `2 * sum_{i=0..=k} C(m, i) * 2^{-m}` for `2 * k < m` and arbitrarily large
/// `m`, without overflow or normal-approximation drift.
fn exact_two_sided_binomial_tail_f64(m: usize, k: usize) -> f64 {
    debug_assert!(2 * k < m);
    // Compute 2 * C(m, k) * 2^{-m} = C(m, k) * 2^{-(m - 1)} in normalized
    // `(mantissa, exp2)` form so intermediate binomial coefficients never
    // overflow `f64::MAX`.
    let mut mant = 1.0_f64;
    let mut exp2 = -(m as i64 - 1);
    for j in 1..=k {
        mant *= (m - k + j) as f64;
        mant /= j as f64;
        (mant, exp2) = normalize_mantissa(mant, exp2);
    }

    // Sum relative tail ratios `r_i = C(m, i) / C(m, k)` backwards from
    // `i = k` down to `0` (`r_k = 1.0`, `r_{i-1} = r_i * i / (m - i + 1)`),
    // which decrease strictly monotonically and never overflow.
    let mut term = 1.0_f64;
    let mut sum = 1.0_f64;
    let mut comp = 0.0_f64;
    for i in (1..=k).rev() {
        term *= (i as f64) / ((m - i + 1) as f64);
        if term == 0.0 || term < sum * 1e-18 {
            break;
        }
        let y = term - comp;
        let t = sum + y;
        comp = (t - sum) - y;
        sum = t;
    }

    mant *= sum;
    (mant, exp2) = normalize_mantissa(mant, exp2);
    scale_by_pow2(mant, exp2).clamp(0.0, 1.0)
}

/// Abramowitz & Stegun 7.1.26 complementary error function approximation
/// (`|error| <= 1.5e-7`) used only for the `m > 64` Wilcoxon normal fallback.
fn erfc_approx(x: f64) -> f64 {
    if x < 0.0 {
        return 2.0 - erfc_approx(-x);
    }
    let t = 1.0 / (1.0 + 0.327_591_1 * x);
    let poly = t
        * (0.254_829_592
            + t * (-0.284_496_736
                + t * (1.421_413_741 + t * (-1.453_152_027 + t * 1.061_405_429))));
    (poly * (-x * x).exp()).clamp(0.0, 1.0)
}

/// Compute the paired per-seed nearest-rank median delta and deterministic
/// 95% ChaCha20 bootstrap CI (`resamples` resamples with replacement) directly
/// on lossless [`ExactPairedDelta`] values, converting to display units only
/// after exact differences, median selection, and resampling complete.
#[allow(clippy::too_many_arguments)]
fn compute_paired_delta_from_exact(
    exact_deltas: &[ExactPairedDelta],
    raw_kind: RawMetricKind,
    unit: MetricUnit,
    resamples: usize,
    bootstrap_seed: u64,
    scenario: &str,
    profile: &str,
    dimension: &str,
    metric: &str,
) -> Option<(
    PairedDeltaSummary,
    ExactPairedDelta,
    ExactPairedDelta,
    ExactPairedDelta,
)> {
    if exact_deltas.is_empty() {
        return None;
    }

    let n = exact_deltas.len();
    let median_idx = nearest_rank_index(n, 50);
    let mut sorted_deltas = exact_deltas.to_vec();
    sorted_deltas.sort_by(|a, b| a.cmp_signed(*b));
    let median_exact = sorted_deltas[median_idx];

    // Fast path when all exact paired deltas are identical (exact mathematical
    // equivalence with constant bootstrap resamples).
    if sorted_deltas[0].cmp_signed(sorted_deltas[n - 1]).is_eq() {
        let median_delta = median_exact.to_f64_display(raw_kind, unit);
        return Some((
            PairedDeltaSummary {
                median_delta,
                ci95_low: median_delta,
                ci95_high: median_delta,
            },
            median_exact,
            median_exact,
            median_exact,
        ));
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
    let mut sample = vec![exact_deltas[0]; n];
    for _ in 0..resamples {
        for slot in &mut sample {
            let pick = rng.gen_range_usize(0, n);
            *slot = exact_deltas[pick];
        }
        sample.sort_by(|a, b| a.cmp_signed(*b));
        boot_medians.push(sample[median_idx]);
    }
    boot_medians.sort_by(|a, b| a.cmp_signed(*b));

    let low_idx = nearest_rank_permille_index(resamples, 25);
    let high_idx = nearest_rank_permille_index(resamples, 975);
    let ci95_low_exact = boot_medians[low_idx];
    let ci95_high_exact = boot_medians[high_idx];

    Some((
        PairedDeltaSummary {
            median_delta: median_exact.to_f64_display(raw_kind, unit),
            ci95_low: ci95_low_exact.to_f64_display(raw_kind, unit),
            ci95_high: ci95_high_exact.to_f64_display(raw_kind, unit),
        },
        median_exact,
        ci95_low_exact,
        ci95_high_exact,
    ))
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
                        "`{}` (warn: {}/{} seeds breached floor)",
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

            if let Some(unscheduled) = self.unscheduled_scenario_dimensions.get(scenario) {
                let joined = unscheduled
                    .iter()
                    .map(|d| format!("`{d}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let _ = writeln!(out);
                let _ = writeln!(
                    out,
                    "- *Unscheduled in this focused scenario:* {joined} (`NOT_YET_ACTIVE`)"
                );
            }

            if self.seeds.len() >= FULL_ADR_MIN_SEEDS {
                let _ = writeln!(out);
                let _ = writeln!(
                    out,
                    "#### Paired Statistical Checks (Full ADR, `n = {}`, Wilcoxon `alpha = 0.05`; diagnostic only)",
                    self.seeds.len()
                );
                let _ = writeln!(out);
                let _ = writeln!(
                    out,
                    "*Zero deltas excluded prior to ranking (`exclude_zeros`); ties use exact mid-rank permutation DP (`m <= 64`). Sign test is diagnostic only; classifications do not alter exit code.*"
                );
                let _ = writeln!(out);
                let _ = writeln!(
                    out,
                    "| Dimension & Metric | Profile | Wilcoxon `p` | Sign Test `p` (diag) | Min Practical Effect | Classification |"
                );
                let _ = writeln!(out, "| --- | --- | --- | --- | --- | --- |");

                for row in self.metric_rows.iter().filter(|r| r.scenario == scenario) {
                    let dim_label = dimension_display_label(&row.dimension);
                    let (w_str, s_str, eff_str) = match row.statistical_checks {
                        Some(st) => (
                            format!("{:.4} ({})", st.wilcoxon.p_value, st.wilcoxon.method),
                            format!(
                                "{:.4} (+{}/-{}/0:{})",
                                st.sign_test.p_value,
                                st.sign_test.positive_count,
                                st.sign_test.negative_count,
                                st.sign_test.zero_count
                            ),
                            row.unit.format_magnitude(st.practical_effect_threshold_raw),
                        ),
                        None => ("N/A".to_owned(), "N/A".to_owned(), "N/A".to_owned()),
                    };
                    let _ = writeln!(
                        out,
                        "| **{dim_label}:** `{}` | `{}` | `{w_str}` | `{s_str}` | `{eff_str}` | `{}` |",
                        row.metric,
                        row.profile,
                        row.classification.as_str(),
                    );
                }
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
            m.insert(
                "classification".to_owned(),
                JsonValue::string(row.classification.as_str()),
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
            m.insert(
                "statistical_checks".to_owned(),
                match row.statistical_checks {
                    Some(st) => {
                        let mut w = BTreeMap::new();
                        w.insert("has_ties".to_owned(), JsonValue::Bool(st.wilcoxon.has_ties));
                        w.insert("method".to_owned(), JsonValue::string(st.wilcoxon.method));
                        w.insert(
                            "nonzero_count".to_owned(),
                            JsonValue::uint(st.wilcoxon.nonzero_count as u64),
                        );
                        w.insert("p_value".to_owned(), JsonValue::float(st.wilcoxon.p_value));
                        w.insert(
                            "significant_alpha_0_05".to_owned(),
                            JsonValue::Bool(st.wilcoxon.significant),
                        );
                        w.insert(
                            "tie_handling".to_owned(),
                            JsonValue::string(st.wilcoxon.tie_handling),
                        );
                        w.insert("w_minus".to_owned(), JsonValue::float(st.wilcoxon.w_minus));
                        w.insert("w_plus".to_owned(), JsonValue::float(st.wilcoxon.w_plus));
                        w.insert("w_stat".to_owned(), JsonValue::float(st.wilcoxon.w_stat));
                        w.insert(
                            "zero_count".to_owned(),
                            JsonValue::uint(st.wilcoxon.zero_count as u64),
                        );
                        w.insert(
                            "zero_handling".to_owned(),
                            JsonValue::string(st.wilcoxon.zero_handling),
                        );

                        let mut s = BTreeMap::new();
                        s.insert("diagnostic_only".to_owned(), JsonValue::Bool(true));
                        s.insert(
                            "negative_count".to_owned(),
                            JsonValue::uint(st.sign_test.negative_count as u64),
                        );
                        s.insert(
                            "nonzero_count".to_owned(),
                            JsonValue::uint(st.sign_test.nonzero_count as u64),
                        );
                        s.insert("p_value".to_owned(), JsonValue::float(st.sign_test.p_value));
                        s.insert(
                            "positive_count".to_owned(),
                            JsonValue::uint(st.sign_test.positive_count as u64),
                        );
                        s.insert(
                            "zero_count".to_owned(),
                            JsonValue::uint(st.sign_test.zero_count as u64),
                        );

                        let mut sm = BTreeMap::new();
                        sm.insert(
                            "ci_excludes_zero_improving".to_owned(),
                            JsonValue::Bool(st.ci_excludes_zero_improving),
                        );
                        sm.insert(
                            "ci_excludes_zero_regressing".to_owned(),
                            JsonValue::Bool(st.ci_excludes_zero_regressing),
                        );
                        sm.insert(
                            "clears_practical_effect".to_owned(),
                            JsonValue::Bool(st.clears_practical_effect),
                        );
                        sm.insert(
                            "median_delta_raw".to_owned(),
                            JsonValue::float(st.median_delta_raw),
                        );
                        sm.insert(
                            "min_practical_effect_abs".to_owned(),
                            JsonValue::opt_float(st.min_practical_effect_abs),
                        );
                        sm.insert(
                            "min_practical_effect_rel".to_owned(),
                            JsonValue::opt_float(st.min_practical_effect_rel),
                        );
                        sm.insert(
                            "paired_seed_count".to_owned(),
                            JsonValue::uint(st.paired_seed_count as u64),
                        );
                        sm.insert(
                            "practical_effect_threshold_raw".to_owned(),
                            JsonValue::float(st.practical_effect_threshold_raw),
                        );
                        sm.insert("sign_test".to_owned(), JsonValue::Object(s));
                        sm.insert("wilcoxon".to_owned(), JsonValue::Object(w));
                        JsonValue::Object(sm)
                    }
                    None => JsonValue::Null,
                },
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

fn optional_non_empty_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<&'a str>, CompareError> {
    match optional_str(obj, key, ctx)? {
        None => Ok(None),
        Some(s) if s.trim().is_empty() => Err(CompareError::invalid(format!(
            "{ctx}.{key}: must not be empty when present"
        ))),
        Some(s) => Ok(Some(s)),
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

fn optional_non_negative_decimal_bound(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<DecimalBound>, CompareError> {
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
            if num < 0.0 {
                return Err(CompareError::invalid(format!("{ctx}.{key} must be >= 0")));
            }
            let raw = val.as_decimal_str().ok_or_else(|| {
                CompareError::invalid(format!(
                    "{ctx}.{key}: expected finite number, found {}",
                    val.type_name()
                ))
            })?;
            let bound = DecimalBound::from_decimal_str(&raw, num, &format!("{ctx}.{key}"))?;
            Ok(Some(bound))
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
                    unit: None,
                    raw_kind: RawMetricKind::DurationNsMs,
                    raw_per_seed: RawPerSeedValues::U64(vec![
                        Some(90_000_000),
                        Some(95_000_000),
                        Some(100_000_000),
                        Some(105_000_000),
                        Some(110_000_000),
                    ]),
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
                    recovery_completed: None,
                    per_seed_recovery_completed: None,
                    edit_converged: None,
                    per_seed_edit_converged: None,
                    byte_ns_denominators: None,
                    traffic_raw_bytes: None,
                },
            );
            metrics.insert(
                "ttfp_p95_ms".to_owned(),
                ParsedMetricData {
                    unit: None,
                    raw_kind: RawMetricKind::DurationNsMs,
                    raw_per_seed: RawPerSeedValues::U64(p95_arr.into_iter().map(Some).collect()),
                    median: Some(nanos_to_ms(p95_med)),
                    p25: Some(nanos_to_ms(p95_p25)),
                    p75: Some(nanos_to_ms(p95_p75)),
                    worst: Some(nanos_to_ms(p95_worst)),
                    censored: false,
                    unmeasurable: false,
                    per_seed: p95_arr.into_iter().map(|v| Some(nanos_to_ms(v))).collect(),
                    recovery_completed: None,
                    per_seed_recovery_completed: None,
                    edit_converged: None,
                    per_seed_edit_converged: None,
                    byte_ns_denominators: None,
                    traffic_raw_bytes: None,
                },
            );
            metrics.insert(
                "read_success_rate".to_owned(),
                ParsedMetricData {
                    unit: None,
                    raw_kind: RawMetricKind::RatioCounts,
                    raw_per_seed: RawPerSeedValues::RatioU64(
                        counts
                            .into_iter()
                            .map(|[n, d]| RatioPair::new(n, d))
                            .collect(),
                    ),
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
                    recovery_completed: None,
                    per_seed_recovery_completed: None,
                    edit_converged: None,
                    per_seed_edit_converged: None,
                    byte_ns_denominators: None,
                    traffic_raw_bytes: None,
                },
            );
            metrics.insert(
                "read_bandwidth_amplification".to_owned(),
                ParsedMetricData {
                    unit: None,
                    raw_kind: RawMetricKind::RatioBytes,
                    raw_per_seed: RawPerSeedValues::RatioU64(vec![
                        RatioPair::new(140, 100),
                        RatioPair::new(145, 100),
                        RatioPair::new(150, 100),
                        RatioPair::new(160, 100),
                        RatioPair::new(170, 100),
                    ]),
                    median: Some(1.5),
                    p25: Some(1.4),
                    p75: Some(1.6),
                    worst: Some(1.7),
                    censored: false,
                    unmeasurable: false,
                    per_seed: vec![Some(1.4), Some(1.45), Some(1.5), Some(1.6), Some(1.7)],
                    recovery_completed: None,
                    per_seed_recovery_completed: None,
                    edit_converged: None,
                    per_seed_edit_converged: None,
                    byte_ns_denominators: None,
                    traffic_raw_bytes: None,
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
                            recovery_completed: None,
                            per_seed_recovery_completed: None,
                            edit_converged: None,
                            per_seed_edit_converged: None,
                        },
                    );
                } else {
                    dimensions.insert(
                        name.to_owned(),
                        ParsedDimension {
                            status: DimensionStatus::NotYetActive,
                            metrics: BTreeMap::new(),
                            recovery_completed: None,
                            per_seed_recovery_completed: None,
                            edit_converged: None,
                            per_seed_edit_converged: None,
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
        let base = [
            Some(100.0),
            Some(110.0),
            Some(120.0),
            Some(130.0),
            Some(140.0),
        ];
        let cand = [
            Some(90.0),
            Some(95.0),
            Some(115.0),
            Some(125.0),
            Some(120.0),
        ];
        let exact_deltas: Vec<ExactPairedDelta> = base
            .iter()
            .zip(cand.iter())
            .map(|(b, c)| ExactPairedDelta::Float(c.unwrap() - b.unwrap()))
            .collect();
        let (first, _, _, _) = compute_paired_delta_from_exact(
            &exact_deltas,
            RawMetricKind::DurationNsMs,
            MetricUnit::Milliseconds,
            10_000,
            DEFAULT_BOOTSTRAP_SEED,
            "s",
            "direct",
            "opening_speed",
            "ttfp_p95_ms",
        )
        .expect("paired delta");
        let (second, _, _, _) = compute_paired_delta_from_exact(
            &exact_deltas,
            RawMetricKind::DurationNsMs,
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

    fn stage2_focused_thresholds_json() -> &'static str {
        r#"{
  "active_stage": 2,
  "bootstrap_resamples": 10000,
  "bootstrap_seed": 20261223,
  "dimensions": {
    "attack_survival": { "stage": 3, "status": "not_yet_active" },
    "durability": { "stage": 2, "status": "active" },
    "ease_of_use": { "stage": 4, "status": "not_yet_active" },
    "edit_cost": { "stage": 2, "status": "active" },
    "fairness": { "stage": 3, "status": "not_yet_active" },
    "hosting_cost": { "stage": 2, "status": "active" },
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
          "read_bandwidth_amplification": { "direction": "lower_is_better", "floor": 2.0, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.25, "unit": "ratio" },
          "read_success_rate": { "direction": "higher_is_better", "floor": 0.96, "min_practical_effect_abs": 0.005, "min_practical_effect_rel": 0.02, "target": 0.995, "unit": "rate", "worst_seed_floor": 0.94 },
          "ttfp_p50_ms": { "direction": "lower_is_better", "floor": 300.0, "min_practical_effect_abs": 5.0, "min_practical_effect_rel": 0.02, "target": 100.0, "unit": "ms" },
          "ttfp_p95_ms": { "direction": "lower_is_better", "floor": 800.0, "min_practical_effect_abs": 5.0, "min_practical_effect_rel": 0.02, "target": 300.0, "unit": "ms" }
        }
      },
      "tor": {
        "opening_speed": {
          "read_bandwidth_amplification": { "direction": "lower_is_better", "floor": 2.0, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.25, "unit": "ratio" },
          "read_success_rate": { "direction": "higher_is_better", "floor": 0.96, "min_practical_effect_abs": 0.005, "min_practical_effect_rel": 0.02, "target": 0.995, "unit": "rate", "worst_seed_floor": 0.94 },
          "ttfp_p50_ms": { "direction": "lower_is_better", "floor": 12000.0, "min_practical_effect_abs": 5.0, "min_practical_effect_rel": 0.02, "target": 1200.0, "unit": "ms" },
          "ttfp_p95_ms": { "direction": "lower_is_better", "floor": 20000.0, "min_practical_effect_abs": 5.0, "min_practical_effect_rel": 0.02, "target": 2500.0, "unit": "ms" }
        }
      }
    },
    "stage2-departures": {
      "direct": {
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "min_practical_effect_abs": 0.001, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
          "recovery_time_s": { "direction": "lower_is_better", "floor": 30.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 10.0, "unit": "s" },
          "time_below_k2_s": { "direction": "lower_is_better", "floor": 10.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 2.0, "unit": "s" }
        },
        "hosting_cost": {
          "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 4.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 3.2, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 2.0, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.0, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.0, "unit": "GB/GB/day" }
        }
      },
      "dual": {
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "min_practical_effect_abs": 0.001, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
          "recovery_time_s": { "direction": "lower_is_better", "floor": 45.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 15.0, "unit": "s" },
          "time_below_k2_s": { "direction": "lower_is_better", "floor": 15.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 3.0, "unit": "s" }
        },
        "hosting_cost": {
          "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 4.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 3.2, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 2.5, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.2, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 10.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.8, "unit": "GB/GB/day" }
        }
      },
      "tor": {
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "min_practical_effect_abs": 0.001, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
          "recovery_time_s": { "direction": "lower_is_better", "floor": 60.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 20.0, "unit": "s" },
          "time_below_k2_s": { "direction": "lower_is_better", "floor": 20.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 5.0, "unit": "s" }
        },
        "hosting_cost": {
          "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 4.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 3.2, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 2.5, "min_practical_effect_abs": 0.05, "min_practical_effect_rel": 0.02, "target": 1.2, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 10.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.8, "unit": "GB/GB/day" }
        }
      }
    },
    "stage2-edits": {
      "direct": {
        "edit_cost": {
          "bytes_sent_per_edit_p50": { "direction": "lower_is_better", "floor": 20000.0, "min_practical_effect_abs": 256.0, "min_practical_effect_rel": 0.02, "target": 10000.0, "unit": "bytes" },
          "bytes_sent_per_edit_p95": { "direction": "lower_is_better", "floor": 30000.0, "min_practical_effect_abs": 256.0, "min_practical_effect_rel": 0.02, "target": 15000.0, "unit": "bytes" },
          "edit_propagation_time_p50_s": { "direction": "lower_is_better", "floor": 10.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 2.0, "unit": "s" },
          "edit_propagation_time_p95_s": { "direction": "lower_is_better", "floor": 15.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 4.0, "unit": "s" },
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "min_practical_effect_abs": 1.0, "target": 3.0, "unit": "objects_pre_sharding" },
          "shards_changed_per_edit_p95": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 1.0, "target": 4.0, "unit": "objects_pre_sharding" }
        }
      },
      "tor": {
        "edit_cost": {
          "bytes_sent_per_edit_p50": { "direction": "lower_is_better", "floor": 25000.0, "min_practical_effect_abs": 256.0, "min_practical_effect_rel": 0.02, "target": 12000.0, "unit": "bytes" },
          "bytes_sent_per_edit_p95": { "direction": "lower_is_better", "floor": 35000.0, "min_practical_effect_abs": 256.0, "min_practical_effect_rel": 0.02, "target": 18000.0, "unit": "bytes" },
          "edit_propagation_time_p50_s": { "direction": "lower_is_better", "floor": 20.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 5.0, "unit": "s" },
          "edit_propagation_time_p95_s": { "direction": "lower_is_better", "floor": 30.0, "min_practical_effect_abs": 0.5, "min_practical_effect_rel": 0.05, "target": 10.0, "unit": "s" },
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "min_practical_effect_abs": 1.0, "target": 3.0, "unit": "objects_pre_sharding" },
          "shards_changed_per_edit_p95": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 1.0, "target": 4.0, "unit": "objects_pre_sharding" }
        }
      }
    }
  },
  "schema_version": 1
}"#
    }

    #[allow(clippy::too_many_arguments)]
    fn build_stage2_suite_report_json(
        seeds: &[u64],
        open_direct_p50_ns: &[u64],
        open_tor_p50_ns: &[u64],
        open_direct_rsr: &[[u64; 2]],
        dur_loss_bytes: &[[u64; 2]],
        dur_rec_ns: &[Option<u64>],
        dur_k2_ns: &[Option<u64>],
        edit_changed_p50: &[Option<u64>],
        edit_bytes_p50: &[Option<u64>],
        edit_prop_p50_ns: &[Option<u64>],
        edit_unit: &str,
    ) -> String {
        use crate::scorecard::{
            DurationSecondsMetricSummary, LatencyMetricSummary, ScalarU64MetricSummary,
        };

        let n = seeds.len();
        let make_safety = || {
            let mut per_seed_dup = BTreeMap::new();
            for &s in seeds {
                per_seed_dup.insert(s.to_string(), JsonValue::Bool(true));
            }
            let mut dup = BTreeMap::new();
            dup.insert("all_passed".to_owned(), JsonValue::Bool(true));
            dup.insert("per_seed".to_owned(), JsonValue::Object(per_seed_dup));
            let zero_counter = || {
                let mut m = BTreeMap::new();
                m.insert("max".to_owned(), JsonValue::uint(0));
                m.insert(
                    "per_seed".to_owned(),
                    JsonValue::Array(vec![JsonValue::uint(0); n]),
                );
                m.insert("total".to_owned(), JsonValue::uint(0));
                JsonValue::Object(m)
            };
            let mut s = BTreeMap::new();
            s.insert("all_passed".to_owned(), JsonValue::Bool(true));
            s.insert("corrupt_accepted_count".to_owned(), zero_counter());
            s.insert(
                "duplicate_seed_trace_check".to_owned(),
                JsonValue::Object(dup),
            );
            s.insert("pinned_eviction_count".to_owned(), zero_counter());
            s.insert("storage_budget_violations".to_owned(), zero_counter());
            JsonValue::Object(s)
        };
        let make_fps = || {
            let mut m = BTreeMap::new();
            for &s in seeds {
                m.insert(s.to_string(), JsonValue::string(format!("{s:064x}")));
            }
            JsonValue::Object(m)
        };
        let nya = || {
            let mut m = BTreeMap::new();
            m.insert("status".to_owned(), JsonValue::string("not_yet_active"));
            JsonValue::Object(m)
        };
        let make_open_dim = |p50_ns: &[u64], rsr_pairs: &[[u64; 2]]| {
            let p50 = LatencyMetricSummary::from_per_seed(
                p50_ns.iter().copied().map(Some).collect(),
                vec![false; n],
            );
            let p95 = LatencyMetricSummary::from_per_seed(
                p50_ns.iter().map(|&v| Some(v + 50_000_000)).collect(),
                vec![false; n],
            );
            let rsr = RatioMetricSummary::higher_is_better(
                rsr_pairs
                    .iter()
                    .map(|[num, den]| RatioPair::new(*num, *den))
                    .collect(),
            );
            let amp = RatioMetricSummary::lower_is_better(vec![RatioPair::new(130, 100); n]);
            let mut metrics = BTreeMap::new();
            metrics.insert(
                "read_bandwidth_amplification".to_owned(),
                amp.to_json("per_seed_bytes"),
            );
            metrics.insert(
                "read_success_rate".to_owned(),
                rsr.to_json("per_seed_counts"),
            );
            metrics.insert("ttfp_p50_ms".to_owned(), p50.to_json());
            metrics.insert("ttfp_p95_ms".to_owned(), p95.to_json());
            let mut dim = BTreeMap::new();
            dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
            dim.insert("status".to_owned(), JsonValue::string("active"));
            JsonValue::Object(dim)
        };
        let make_dur_dim = |loss: &[[u64; 2]], rec: &[Option<u64>], k2: &[Option<u64>]| {
            let dlf = RatioMetricSummary::lower_is_better(
                loss.iter().map(|[l, p]| RatioPair::new(*l, *p)).collect(),
            );
            let rec_sum = DurationSecondsMetricSummary::from_per_seed(rec.to_vec());
            let k2_sum = DurationSecondsMetricSummary::from_per_seed(k2.to_vec());
            let per_seed_rc: Vec<bool> = rec.iter().map(Option::is_some).collect();
            let all_rc = per_seed_rc.iter().all(|&b| b);

            let mut rec_map = rec_sum.to_json_map();
            rec_map.insert(
                "per_seed_recovery_completed".to_owned(),
                JsonValue::Array(per_seed_rc.iter().copied().map(JsonValue::Bool).collect()),
            );
            rec_map.insert("recovery_completed".to_owned(), JsonValue::Bool(all_rc));

            let mut metrics = BTreeMap::new();
            metrics.insert(
                "data_loss_fraction".to_owned(),
                dlf.to_json("per_seed_bytes"),
            );
            metrics.insert("recovery_time_s".to_owned(), JsonValue::Object(rec_map));
            metrics.insert(
                "time_below_k2_s".to_owned(),
                JsonValue::Object(k2_sum.to_json_map()),
            );
            let mut diag = BTreeMap::new();
            diag.insert(
                "pre_depart_bytes_per_seed".to_owned(),
                JsonValue::Array(loss.iter().map(|[_, p]| JsonValue::uint(*p)).collect()),
            );
            diag.insert(
                "verifiable_surviving_bytes_per_seed".to_owned(),
                JsonValue::Array(
                    loss.iter()
                        .map(|[l, p]| JsonValue::uint(p.saturating_sub(*l)))
                        .collect(),
                ),
            );
            let mut dim = BTreeMap::new();
            dim.insert("diagnostics".to_owned(), JsonValue::Object(diag));
            dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
            dim.insert("recovery_completed".to_owned(), JsonValue::Bool(all_rc));
            dim.insert("status".to_owned(), JsonValue::string("active"));
            JsonValue::Object(dim)
        };
        let make_hc_dim = || {
            let win_ns = MIN_STEADY_STATE_WINDOW_NS; // 0.25 days (6h) -> u128 > u64::MAX
            let u_corpus: u128 = 1_000_000;
            let u_den: u128 = u_corpus * u128::from(win_ns);
            let st_pairs = vec![RatioPairU128::new(3_300_000u128 * u128::from(win_ns), u_den); n];
            let wire_egress: u64 = 200_000;
            let wire_ingress: u64 = 300_000;
            let wire_total: u64 = wire_egress + wire_ingress;
            let tr_pairs =
                vec![RatioPairU128::new(u128::from(wire_total) * u128::from(win_ns), u_den); n];
            let eg_pairs =
                vec![RatioPairU128::new(u128::from(wire_egress) * u128::from(win_ns), u_den); n];
            let in_pairs =
                vec![RatioPairU128::new(u128::from(wire_ingress) * u128::from(win_ns), u_den); n];

            let day_pairs =
                vec![
                    RatioPairU128::new(u128::from(wire_total) * u128::from(NANOS_PER_DAY), u_den);
                    n
                ];
            let day_eg =
                vec![
                    RatioPairU128::new(u128::from(wire_egress) * u128::from(NANOS_PER_DAY), u_den);
                    n
                ];
            let day_in =
                vec![
                    RatioPairU128::new(u128::from(wire_ingress) * u128::from(NANOS_PER_DAY), u_den);
                    n
                ];

            let build_traffic =
                |tot: Vec<RatioPairU128>, eg: Vec<RatioPairU128>, ing: Vec<RatioPairU128>| {
                    let mut eg_m =
                        WideRatioMetricSummary::lower_is_better(eg).to_json_map("per_seed_byte_ns");
                    eg_m.insert(
                        "per_seed_bytes".to_owned(),
                        JsonValue::Array(vec![JsonValue::uint(wire_egress); n]),
                    );
                    let mut in_m = WideRatioMetricSummary::lower_is_better(ing)
                        .to_json_map("per_seed_byte_ns");
                    in_m.insert(
                        "per_seed_bytes".to_owned(),
                        JsonValue::Array(vec![JsonValue::uint(wire_ingress); n]),
                    );
                    let mut m = WideRatioMetricSummary::lower_is_better(tot)
                        .to_json_map("per_seed_byte_ns");
                    m.insert("egress".to_owned(), JsonValue::Object(eg_m));
                    m.insert("ingress".to_owned(), JsonValue::Object(in_m));
                    m.insert(
                        "per_seed_wire_bytes".to_owned(),
                        JsonValue::Array(vec![JsonValue::uint(wire_total); n]),
                    );
                    JsonValue::Object(m)
                };

            let mut metrics = BTreeMap::new();
            metrics.insert(
                "storage_gb_per_useful_gb".to_owned(),
                WideRatioMetricSummary::lower_is_better(st_pairs).to_json("per_seed_byte_ns"),
            );
            metrics.insert(
                "traffic_gb_per_useful_gb".to_owned(),
                build_traffic(tr_pairs, eg_pairs, in_pairs),
            );
            metrics.insert(
                "traffic_gb_per_useful_gb_per_day".to_owned(),
                build_traffic(day_pairs, day_eg, day_in),
            );
            let mut diag = BTreeMap::new();
            diag.insert(
                "steady_state_daily_rate_applicable".to_owned(),
                JsonValue::Bool(true),
            );
            diag.insert("window_duration_ns".to_owned(), JsonValue::uint(win_ns));
            let mut dim = BTreeMap::new();
            dim.insert("diagnostics".to_owned(), JsonValue::Object(diag));
            dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
            dim.insert("status".to_owned(), JsonValue::string("active"));
            JsonValue::Object(dim)
        };
        let make_edit_dim =
            |ch: &[Option<u64>], by: &[Option<u64>], pr: &[Option<u64>], unit_str: &str| {
                let per_seed_conv: Vec<bool> = pr.iter().map(Option::is_some).collect();
                let all_conv = per_seed_conv.iter().all(|&b| b);
                let ch_p50 = ScalarU64MetricSummary::from_per_seed(ch.to_vec());
                let ch_p95 = ScalarU64MetricSummary::from_per_seed(
                    ch.iter().map(|v| v.map(|x| x + 1)).collect(),
                );
                let by_p50 = ScalarU64MetricSummary::from_per_seed(by.to_vec());
                let by_p95 = ScalarU64MetricSummary::from_per_seed(
                    by.iter().map(|v| v.map(|x| x + 500)).collect(),
                );
                let pr_p50 = DurationSecondsMetricSummary::from_per_seed(pr.to_vec());
                let pr_p95 = DurationSecondsMetricSummary::from_per_seed(
                    pr.iter().map(|v| v.map(|x| x + 500_000_000)).collect(),
                );
                let conv_arr = || {
                    JsonValue::Array(per_seed_conv.iter().copied().map(JsonValue::Bool).collect())
                };
                let mut pr50_m = pr_p50.to_json_map();
                pr50_m.insert("edit_converged".to_owned(), JsonValue::Bool(all_conv));
                pr50_m.insert("per_seed_edit_converged".to_owned(), conv_arr());
                pr50_m.insert("unit".to_owned(), JsonValue::string("s"));
                let mut pr95_m = pr_p95.to_json_map();
                pr95_m.insert("edit_converged".to_owned(), JsonValue::Bool(all_conv));
                pr95_m.insert("per_seed_edit_converged".to_owned(), conv_arr());
                pr95_m.insert("unit".to_owned(), JsonValue::string("s"));

                let mut metrics = BTreeMap::new();
                metrics.insert(
                    "bytes_sent_per_edit_p50".to_owned(),
                    JsonValue::Object(by_p50.to_json_map("per_seed_bytes", "bytes")),
                );
                metrics.insert(
                    "bytes_sent_per_edit_p95".to_owned(),
                    JsonValue::Object(by_p95.to_json_map("per_seed_bytes", "bytes")),
                );
                metrics.insert(
                    "edit_propagation_time_p50_s".to_owned(),
                    JsonValue::Object(pr50_m),
                );
                metrics.insert(
                    "edit_propagation_time_p95_s".to_owned(),
                    JsonValue::Object(pr95_m),
                );
                metrics.insert(
                    "shards_changed_per_edit_p50".to_owned(),
                    JsonValue::Object(ch_p50.to_json_map("per_seed_counts", unit_str)),
                );
                metrics.insert(
                    "shards_changed_per_edit_p95".to_owned(),
                    JsonValue::Object(ch_p95.to_json_map("per_seed_counts", unit_str)),
                );
                let mut scheduled_counts = Vec::with_capacity(n);
                let mut committed_counts = Vec::with_capacity(n);
                let mut converged_counts = Vec::with_capacity(n);
                let mut per_seed_edits_json = Vec::with_capacity(n);
                for i in 0..n {
                    let is_committed = ch[i].is_some();
                    let is_converged = is_committed && by[i].is_some() && pr[i].is_some();
                    scheduled_counts.push(JsonValue::uint(2));
                    committed_counts.push(JsonValue::uint(if is_committed { 2 } else { 0 }));
                    converged_counts.push(JsonValue::uint(if is_converged { 2 } else { 0 }));
                    let build_rec = |idx: u64, ch_delta: u64, by_delta: u64, pr_delta: u64| {
                        let oc = ch[i].map(|v| v + ch_delta);
                        let bs = if is_converged {
                            by[i].map(|v| v + by_delta)
                        } else {
                            None
                        };
                        let pns = if is_converged {
                            pr[i].map(|v| v + pr_delta)
                        } else {
                            None
                        };
                        let obs_tx = bs.unwrap_or(100);
                        let obs_ctrl = obs_tx / 10;
                        let obs_pay = obs_tx - obs_ctrl;
                        let mut e = BTreeMap::new();
                        e.insert("bytes_sent_per_edit".to_owned(), JsonValue::opt_uint(bs));
                        e.insert("committed".to_owned(), JsonValue::Bool(is_committed));
                        e.insert("converged".to_owned(), JsonValue::Bool(is_converged));
                        e.insert("edit_index".to_owned(), JsonValue::uint(idx));
                        e.insert("k_target".to_owned(), JsonValue::uint(2));
                        e.insert(
                            "new_object_bytes".to_owned(),
                            JsonValue::opt_uint(oc.map(|v| v.saturating_mul(1024))),
                        );
                        e.insert("objects_changed".to_owned(), JsonValue::opt_uint(oc));
                        e.insert(
                            "observed_control_tx_bytes".to_owned(),
                            JsonValue::uint(obs_ctrl),
                        );
                        e.insert(
                            "observed_payload_tx_bytes".to_owned(),
                            JsonValue::uint(obs_pay),
                        );
                        e.insert("observed_tx_bytes".to_owned(), JsonValue::uint(obs_tx));
                        e.insert(
                            "propagation_duration_ns".to_owned(),
                            JsonValue::opt_uint(pns),
                        );
                        e.insert(
                            "scheduled_at_ns".to_owned(),
                            JsonValue::uint((idx + 1) * 1_000_000_000),
                        );
                        JsonValue::Object(e)
                    };
                    per_seed_edits_json.push(JsonValue::Array(vec![
                        build_rec(0, 0, 0, 0),
                        build_rec(1, 1, 500, 500_000_000),
                    ]));
                }
                let mut diag = BTreeMap::new();
                diag.insert(
                    "committed_edits_per_seed".to_owned(),
                    JsonValue::Array(committed_counts),
                );
                diag.insert(
                    "converged_edits_per_seed".to_owned(),
                    JsonValue::Array(converged_counts),
                );
                diag.insert(
                    "per_seed_edits".to_owned(),
                    JsonValue::Array(per_seed_edits_json),
                );
                diag.insert(
                    "scheduled_edits_per_seed".to_owned(),
                    JsonValue::Array(scheduled_counts),
                );
                let mut dim = BTreeMap::new();
                dim.insert("diagnostics".to_owned(), JsonValue::Object(diag));
                dim.insert("edit_converged".to_owned(), JsonValue::Bool(all_conv));
                dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
                dim.insert("per_seed_edit_converged".to_owned(), conv_arr());
                dim.insert("status".to_owned(), JsonValue::string("active"));
                JsonValue::Object(dim)
            };
        let make_profile = |open: Option<JsonValue>,
                            dur: Option<JsonValue>,
                            hc: Option<JsonValue>,
                            ec: Option<JsonValue>| {
            let mut dims = BTreeMap::new();
            dims.insert("attack_survival".to_owned(), nya());
            dims.insert("durability".to_owned(), dur.unwrap_or_else(&nya));
            dims.insert("ease_of_use".to_owned(), nya());
            dims.insert("edit_cost".to_owned(), ec.unwrap_or_else(&nya));
            dims.insert("fairness".to_owned(), nya());
            dims.insert("hosting_cost".to_owned(), hc.unwrap_or_else(&nya));
            dims.insert("opening_speed".to_owned(), open.unwrap_or_else(&nya));
            dims.insert("privacy".to_owned(), nya());
            let mut entry = BTreeMap::new();
            entry.insert("dimensions".to_owned(), JsonValue::Object(dims));
            entry.insert("safety_invariants".to_owned(), make_safety());
            entry.insert("trace_fingerprints".to_owned(), make_fps());
            JsonValue::Object(entry)
        };

        let ok_rsr = vec![[100, 100]; n];
        let mut s_open = BTreeMap::new();
        s_open.insert(
            "direct".to_owned(),
            make_profile(
                Some(make_open_dim(open_direct_p50_ns, open_direct_rsr)),
                None,
                None,
                None,
            ),
        );
        s_open.insert(
            "tor".to_owned(),
            make_profile(
                Some(make_open_dim(open_tor_p50_ns, &ok_rsr)),
                None,
                None,
                None,
            ),
        );

        let ok_loss = vec![[0, 10_000]; n];
        let ok_rec = vec![Some(5_000_000_000); n];
        let ok_k2 = vec![Some(1_000_000_000); n];
        let mut s_dur = BTreeMap::new();
        s_dur.insert(
            "direct".to_owned(),
            make_profile(
                None,
                Some(make_dur_dim(dur_loss_bytes, dur_rec_ns, dur_k2_ns)),
                Some(make_hc_dim()),
                None,
            ),
        );
        s_dur.insert(
            "tor".to_owned(),
            make_profile(
                None,
                Some(make_dur_dim(&ok_loss, &ok_rec, &ok_k2)),
                Some(make_hc_dim()),
                None,
            ),
        );
        s_dur.insert(
            "dual".to_owned(),
            make_profile(
                None,
                Some(make_dur_dim(&ok_loss, &ok_rec, &ok_k2)),
                Some(make_hc_dim()),
                None,
            ),
        );

        let ok_ch = vec![Some(3); n];
        let ok_by = vec![Some(8_000); n];
        let ok_pr = vec![Some(2_000_000_000); n];
        let mut s_edit = BTreeMap::new();
        s_edit.insert(
            "direct".to_owned(),
            make_profile(
                None,
                None,
                None,
                Some(make_edit_dim(
                    edit_changed_p50,
                    edit_bytes_p50,
                    edit_prop_p50_ns,
                    edit_unit,
                )),
            ),
        );
        s_edit.insert(
            "tor".to_owned(),
            make_profile(
                None,
                None,
                None,
                Some(make_edit_dim(
                    &ok_ch,
                    &ok_by,
                    &ok_pr,
                    PRE_SHARDING_OBJECTS_UNIT,
                )),
            ),
        );

        let mut scenarios = BTreeMap::new();
        scenarios.insert("stage1-opening-speed".to_owned(), JsonValue::Object(s_open));
        scenarios.insert("stage2-departures".to_owned(), JsonValue::Object(s_dur));
        scenarios.insert("stage2-edits".to_owned(), JsonValue::Object(s_edit));

        let mut prov = BTreeMap::new();
        prov.insert(
            "link_profile_sha256".to_owned(),
            JsonValue::string("b".repeat(64)),
        );
        prov.insert(
            "scenario_manifest_sha256".to_owned(),
            JsonValue::string("a".repeat(64)),
        );
        prov.insert(
            "seed_set_id".to_owned(),
            JsonValue::string("stage2-test-v1"),
        );
        prov.insert(
            "seeds".to_owned(),
            JsonValue::Array(seeds.iter().copied().map(JsonValue::uint).collect()),
        );
        prov.insert("simulator_version".to_owned(), JsonValue::string("0.1.0"));
        prov.insert("suite".to_owned(), JsonValue::string("full_adr"));

        let mut root = BTreeMap::new();
        root.insert(
            "non_simulated_refs".to_owned(),
            JsonValue::Array(Vec::new()),
        );
        root.insert("provenance".to_owned(), JsonValue::Object(prov));
        root.insert("scenarios".to_owned(), JsonValue::Object(scenarios));
        root.insert("schema_version".to_owned(), JsonValue::uint(1));
        JsonValue::Object(root).to_canonical_pretty().expect("json")
    }

    #[test]
    fn dimensions_1_to_4_partial_suite_coverage_dual_profile_and_missing_profile_rules() {
        let thresholds = ThresholdsConfig::parse_str(stage2_focused_thresholds_json())
            .expect("focused Stage 2 suite thresholds must validate");
        let seeds = [1000, 1001, 1002, 1003, 1004];
        let report_json = build_stage2_suite_report_json(
            &seeds,
            &[100_000_000; 5],
            &[10_000_000_000; 5],
            &[[99, 100]; 5],
            &[[0, 10_000]; 5],
            &[Some(5_000_000_000); 5],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(8_000); 5],
            &[Some(2_000_000_000); 5],
            PRE_SHARDING_OBJECTS_UNIT,
        );
        let base = ParsedScorecardReport::parse_str(&report_json).expect("base parses");
        let cmp = compare_scorecards(&base, &base, &thresholds, CompareOptions::default())
            .expect("Stage 2 focused suite compares cleanly");
        assert!(cmp.passed);
        // Separate direct, tor, and dual rows on stage2-departures (never averaged).
        assert!(
            cmp.metric_rows
                .iter()
                .any(|r| r.scenario == "stage2-departures" && r.profile == "dual")
        );
        let md = cmp.render_markdown();
        assert!(md.contains("`direct`"));
        assert!(md.contains("`tor`"));
        assert!(md.contains("`dual`"));
        assert!(md.contains("Unscheduled in this focused scenario"));
        assert!(md.contains("`fairness` (Stage 3)"));

        // 1. Missing active dimension across the entire suite is rejected.
        let mut missing_dim = JsonValue::parse(stage2_focused_thresholds_json()).unwrap();
        if let JsonValue::Object(root) = &mut missing_dim
            && let Some(JsonValue::Object(sc)) = root.get_mut("scenarios")
        {
            sc.remove("stage2-edits");
        }
        let err = ThresholdsConfig::parse_str(&missing_dim.to_canonical_pretty().unwrap())
            .expect_err("suite omitting active edit_cost must be rejected");
        assert!(err.to_string().contains("edit_cost"));

        // 2. Scenario with `dual` alone (missing `tor`) is rejected (`dual` is not a substitute).
        let mut dual_only = JsonValue::parse(stage2_focused_thresholds_json()).unwrap();
        if let JsonValue::Object(root) = &mut dual_only
            && let Some(JsonValue::Object(sc)) = root.get_mut("scenarios")
            && let Some(JsonValue::Object(dep)) = sc.get_mut("stage2-departures")
        {
            dep.remove("tor");
        }
        let err_dual = ThresholdsConfig::parse_str(&dual_only.to_canonical_pretty().unwrap())
            .expect_err("dual cannot substitute for tor");
        assert!(err_dual.to_string().contains("tor"));

        // 3. Candidate flipping a scheduled dimension to `not_yet_active` is rejected.
        let mut hidden_fail = base.clone();
        hidden_fail
            .scenarios
            .get_mut("stage2-edits")
            .unwrap()
            .get_mut("direct")
            .unwrap()
            .dimensions
            .get_mut("edit_cost")
            .unwrap()
            .status = DimensionStatus::NotYetActive;
        let err_hidden =
            compare_scorecards(&base, &hidden_fail, &thresholds, CompareOptions::default())
                .expect_err("scheduled dimension cannot become not_yet_active");
        assert!(err_hidden.to_string().contains("must be 'active'"));
    }

    #[test]
    fn dimensions_2_to_4_floor_edge_cases_worst_seed_null_recovery_edit_converged_and_warnings() {
        let thresholds =
            ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
        let seeds = [1000, 1001, 1002, 1003, 1004];
        let base_json = build_stage2_suite_report_json(
            &seeds,
            &[100_000_000; 5],
            &[10_000_000_000; 5],
            &[[99, 100]; 5],
            &[[0, 10_000]; 5],
            &[Some(5_000_000_000); 5],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(8_000); 5],
            &[Some(2_000_000_000); 5],
            PRE_SHARDING_OBJECTS_UNIT,
        );
        let base = ParsedScorecardReport::parse_str(&base_json).expect("base");

        // 1. data_loss_fraction > 0 on 1/5 seeds (median 0.0%, worst 1.0%) -> FLOOR_FAIL.
        let loss_cand = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds,
            &[100_000_000; 5],
            &[10_000_000_000; 5],
            &[[99, 100]; 5],
            &[
                [100, 10_000],
                [0, 10_000],
                [0, 10_000],
                [0, 10_000],
                [0, 10_000],
            ],
            &[Some(5_000_000_000); 5],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(8_000); 5],
            &[Some(2_000_000_000); 5],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("loss cand");
        let loss_cmp =
            compare_scorecards(&base, &loss_cand, &thresholds, CompareOptions::default())
                .expect("compare");
        assert!(!loss_cmp.passed);
        let dlf_row = loss_cmp
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "data_loss_fraction")
            .unwrap();
        assert_eq!(dlf_row.status, MetricStatus::FloorFail);
        assert!(
            dlf_row
                .failure_reason
                .as_deref()
                .is_some_and(|s| s.contains("worst_seed_floor"))
        );

        // 2. recovery_time_s = null on 1/5 seeds (median still 5s <= 30s floor,
        //    but recovery_completed = false) -> FLOOR_FAIL!
        let rec_cand = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds,
            &[100_000_000; 5],
            &[10_000_000_000; 5],
            &[[99, 100]; 5],
            &[[0, 10_000]; 5],
            &[
                Some(5_000_000_000),
                Some(5_000_000_000),
                Some(5_000_000_000),
                Some(5_000_000_000),
                None,
            ],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(8_000); 5],
            &[Some(2_000_000_000); 5],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("rec cand");
        let rec_cmp =
            compare_scorecards(&base, &rec_cand, &thresholds, CompareOptions::default()).unwrap();
        assert!(!rec_cmp.passed);
        let rec_row = rec_cmp
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "recovery_time_s")
            .unwrap();
        assert_eq!(rec_row.status, MetricStatus::FloorFail);
        assert!(
            rec_row
                .failure_reason
                .as_deref()
                .is_some_and(|s| s.contains("recovery_completed is false"))
        );

        // 3. edit_converged = false on 1/5 seeds (committed-but-unconverged:
        //    shards_changed stays finite 3 <= 6 floor, yet ALL 6 direct edit_cost
        //    metrics must FLOOR_FAIL!).
        let edit_cand = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds,
            &[100_000_000; 5],
            &[10_000_000_000; 5],
            &[[99, 100]; 5],
            &[[0, 10_000]; 5],
            &[Some(5_000_000_000); 5],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(8_000), Some(8_000), Some(8_000), Some(8_000), None],
            &[
                Some(2_000_000_000),
                Some(2_000_000_000),
                Some(2_000_000_000),
                Some(2_000_000_000),
                None,
            ],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("edit cand");
        let edit_cmp =
            compare_scorecards(&base, &edit_cand, &thresholds, CompareOptions::default()).unwrap();
        assert!(!edit_cmp.passed);
        let direct_edit_rows: Vec<&MetricComparisonRow> = edit_cmp
            .metric_rows
            .iter()
            .filter(|r| r.profile == "direct" && r.dimension == "edit_cost")
            .collect();
        assert_eq!(direct_edit_rows.len(), 6);
        for row in direct_edit_rows {
            assert_eq!(
                row.status,
                MetricStatus::FloorFail,
                "edit_converged=false must fail all edit_cost floors, including {}",
                row.metric
            );
        }

        // 4. >10% individual-seed floor breach warning on 20-seed latency metric:
        //    2/20 = 10% -> no warning; 3/20 = 15% -> seed_breach_warning = true.
        let seeds20: Vec<u64> = (10_000..10_020).collect();
        let base20 = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &[100_000_000; 20],
            &[10_000_000_000; 20],
            &[[99, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &[Some(2_000_000_000); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("base20");

        let mut p50_2_breach = [100_000_000u64; 20];
        p50_2_breach[0] = 350_000_000;
        p50_2_breach[1] = 350_000_000;
        let cand_2 = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &p50_2_breach,
            &[10_000_000_000; 20],
            &[[99, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &[Some(2_000_000_000); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .unwrap();
        let cmp_2 =
            compare_scorecards(&base20, &cand_2, &thresholds, CompareOptions::default()).unwrap();
        let row_2 = cmp_2
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "ttfp_p50_ms")
            .unwrap();
        assert!(cmp_2.passed);
        assert_eq!(row_2.seeds_breaching_floor, 2);
        assert!(!row_2.seed_breach_warning);

        p50_2_breach[2] = 350_000_000;
        let cand_3 = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &p50_2_breach,
            &[10_000_000_000; 20],
            &[[99, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &[Some(2_000_000_000); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .unwrap();
        let cmp_3 =
            compare_scorecards(&base20, &cand_3, &thresholds, CompareOptions::default()).unwrap();
        let row_3 = cmp_3
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "ttfp_p50_ms")
            .unwrap();
        assert!(cmp_3.passed);
        assert_eq!(row_3.seeds_breaching_floor, 3);
        assert!(row_3.seed_breach_warning);
        assert!(
            cmp_3
                .render_markdown()
                .contains("3/20 seeds breached floor")
        );
    }

    #[test]
    fn raw_unit_round_trips_and_incompatible_unit_or_formula_rejection() {
        let thresholds =
            ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
        let seeds = [1000, 1001, 1002, 1003, 1004];
        let base_json = build_stage2_suite_report_json(
            &seeds,
            &[100_000_000; 5],
            &[10_000_000_000; 5],
            &[[99, 100]; 5],
            &[[0, 10_000]; 5],
            &[Some(5_000_000_000); 5],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(8_000); 5],
            &[Some(2_000_000_000); 5],
            PRE_SHARDING_OBJECTS_UNIT,
        );
        let base = ParsedScorecardReport::parse_str(&base_json).expect("base");

        // 1. Incompatible Edit Cost unit: baseline `objects_pre_sharding` vs
        //    candidate `shards` must fail EVEN with --allow-rebaseline-audit.
        let shards_cand_json = build_stage2_suite_report_json(
            &seeds,
            &[100_000_000; 5],
            &[10_000_000_000; 5],
            &[[99, 100]; 5],
            &[[0, 10_000]; 5],
            &[Some(5_000_000_000); 5],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(8_000); 5],
            &[Some(2_000_000_000); 5],
            "shards",
        );
        let shards_cand = ParsedScorecardReport::parse_str(&shards_cand_json).expect("shards cand");
        let unit_err = compare_scorecards(
            &base,
            &shards_cand,
            &thresholds,
            CompareOptions {
                allow_rebaseline_audit: true,
            },
        )
        .expect_err("cannot compare objects_pre_sharding against shards");
        assert!(unit_err.to_string().contains("incompatible metric units"));

        // 2. Thresholds declaring mismatched units (`ms` on `recovery_time_s`,
        //    `GB/GB` on `traffic_gb_per_useful_gb_per_day`, `count` on `shards_changed_per_edit_p50`).
        for (needle, replacement) in [
            (
                r#""recovery_time_s": { "direction": "lower_is_better", "floor": 30.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 10.0, "unit": "s" }"#,
                r#""recovery_time_s": { "direction": "lower_is_better", "floor": 30.0, "min_practical_effect_abs": 1.0, "min_practical_effect_rel": 0.05, "target": 10.0, "unit": "ms" }"#,
            ),
            (
                r#""traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.0, "unit": "GB/GB/day" }"#,
                r#""traffic_gb_per_useful_gb_per_day": { "direction": "lower_is_better", "floor": 8.0, "min_practical_effect_abs": 0.1, "min_practical_effect_rel": 0.02, "target": 4.0, "unit": "GB/GB" }"#,
            ),
            (
                r#""shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "min_practical_effect_abs": 1.0, "target": 3.0, "unit": "objects_pre_sharding" }"#,
                r#""shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "min_practical_effect_abs": 1.0, "target": 3.0, "unit": "count" }"#,
            ),
        ] {
            let bad = stage2_focused_thresholds_json().replacen(needle, replacement, 1);
            assert_ne!(bad, stage2_focused_thresholds_json());
            let err = ThresholdsConfig::parse_str(&bad).expect_err("incompatible unit must fail");
            assert!(err.to_string().contains("incompatible unit"), "got: {err}");
        }

        // 3. Wrong display scaling (ms recorded for `_s` metric `recovery_time_s`).
        let bad_scale = base_json.replacen(
            "\"median\": 5.0,\n                \"median_ns\": 5000000000,",
            "\"median\": 5000.0,\n                \"median_ns\": 5000000000,",
            1,
        );
        assert_ne!(bad_scale, base_json);
        assert!(ParsedScorecardReport::parse_str(&bad_scale).is_err());

        // 4. Committed no-op `0` inside `shards_changed_per_edit_p50` is rejected.
        let bad_zero = base_json.replacen(
            "\"per_seed_counts\": [3, 3, 3, 3, 3],",
            "\"per_seed_counts\": [0, 3, 3, 3, 3],",
            1,
        );
        assert_ne!(bad_zero, base_json);
        let err_zero = ParsedScorecardReport::parse_str(&bad_zero)
            .expect_err("0 objects_changed must be rejected");
        assert!(err_zero.to_string().contains("no-op"));
    }

    #[test]
    fn full_adr_statistics_disagreeing_practical_bounds_ties_zeros_and_diagnostic_sign_test() {
        // 1. Exact Wilcoxon signed-rank p-values (untied, tied, zeros excluded, fallback).
        // Untied n=20 critical boundary: W=52 -> p=0.048457 < 0.05; W=53 -> p=0.053169 > 0.05.
        // Sum of ranks {17, 18, 17}? Make exact subset sum = 52 using ranks {20, 19, 13}:
        let mut d_w52: Vec<f64> = (1..=20).map(|i| -(i as f64)).collect();
        d_w52[12] = 13.0; // rank 13
        d_w52[18] = 19.0; // rank 19
        d_w52[19] = 20.0; // rank 20 -> W+ = 52
        let w52 = compute_wilcoxon_signed_rank(&d_w52);
        assert_eq!(w52.w_stat, 52.0);
        assert!(w52.significant);
        assert!((w52.p_value - 50_794.0 / 1_048_576.0).abs() < 1e-12);
        assert_eq!(w52.method, "exact");

        let mut d_w53: Vec<f64> = (1..=20).map(|i| -(i as f64)).collect();
        d_w53[13] = 14.0; // rank 14
        d_w53[18] = 19.0; // rank 19
        d_w53[19] = 20.0; // rank 20 -> W+ = 53
        let w53 = compute_wilcoxon_signed_rank(&d_w53);
        assert_eq!(w53.w_stat, 53.0);
        assert!(!w53.significant);
        assert!((w53.p_value - 55_752.0 / 1_048_576.0).abs() < 1e-12);

        // Tied deltas: 15 at -10.0 and 5 at +10.0 -> exact mid-rank DP equals exact sign test (0.041389...).
        let mut d_tied = vec![-10.0; 15];
        d_tied.extend(vec![10.0; 5]);
        let w_tied = compute_wilcoxon_signed_rank(&d_tied);
        let s_tied = compute_exact_sign_test(&d_tied);
        assert!(w_tied.has_ties);
        assert_eq!(w_tied.tie_handling, "midrank_exact");
        assert!((w_tied.p_value - 43_400.0 / 1_048_576.0).abs() < 1e-12);
        assert!((s_tied.p_value - 43_400.0 / 1_048_576.0).abs() < 1e-12);

        // Zeros excluded (`exclude_zeros`): 6 negative, 0 positive, 14 zero -> p = 2/64 = 0.03125.
        let mut d_zeros = vec![-5.0; 6];
        d_zeros.extend(vec![0.0; 14]);
        let w_zeros = compute_wilcoxon_signed_rank(&d_zeros);
        assert_eq!(w_zeros.zero_count, 14);
        assert_eq!(w_zeros.nonzero_count, 6);
        assert!((w_zeros.p_value - 0.03125).abs() < 1e-12);

        // Normal-approximation fallback for m > 64.
        let d_large = vec![-1.0; 70];
        let w_large = compute_wilcoxon_signed_rank(&d_large);
        assert_eq!(w_large.method, "normal_approx");
        assert!(w_large.significant);

        // 2. Disagreeing practical-effect bounds (`abs` vs `rel * |baseline_median|`),
        //    diagnostic-only sign test (sign p < 0.05 yet Wilcoxon p >= 0.05 -> NOISE),
        //    and diagnostic REGRESSED classification keeping exit code PASS when within floor.
        let thresholds =
            ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
        let seeds20: Vec<u64> = (10_000..10_020).collect();

        // Baseline: direct p50 = 100 ms (abs=5ms > rel=2ms -> bound=5ms),
        //           tor p50 = 10_000 ms (rel=200ms > abs=5ms -> bound=200ms),
        //           direct read_success_rate = 97% (rel=1.94pp > abs=0.5pp -> bound=1.94pp).
        let base20 = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &[100_000_000; 20],
            &[10_000_000_000; 20],
            &[[97, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &[Some(2_000_000_000); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("base20");

        // Candidate A:
        // - direct ttfp_p50_ms: -3ms (clears rel=2ms, FAILS abs=5ms -> NOISE!)
        // - tor ttfp_p50_ms: -50ms (clears abs=5ms, FAILS rel=200ms -> NOISE!)
        // - direct read_success_rate: +1pp (+0.01 raw; clears abs=0.005, FAILS rel=0.0194 -> NOISE!)
        // - direct edit_propagation_time_p50_s: 15 seeds -0.1s + 5 seeds +1.5s
        //   -> sign test p = 0.0414 < 0.05 (diagnostic!), Wilcoxon p > 0.5 -> NOISE!
        // - direct recovery_time_s: +3.0s across all 20 seeds (8s <= 30s floor!)
        //   -> statistically REGRESSED, yet stays above floor -> passed == true!
        let mut edit_prop_diag = [1_900_000_000u64; 20];
        for slot in &mut edit_prop_diag[15..20] {
            *slot = 3_500_000_000;
        }
        let cand_a = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &[97_000_000; 20],
            &[9_950_000_000; 20],
            &[[98, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(8_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &edit_prop_diag.map(Some),
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("cand_a");

        let cmp_a1 =
            compare_scorecards(&base20, &cand_a, &thresholds, CompareOptions::default()).unwrap();
        let cmp_a2 =
            compare_scorecards(&base20, &cand_a, &thresholds, CompareOptions::default()).unwrap();
        assert_eq!(
            cmp_a1, cmp_a2,
            "20-seed bootstrap CI and stats must be bit-identical"
        );
        assert!(
            cmp_a1.passed,
            "diagnostic REGRESSED within floors must not fail exit code"
        );

        fn find_row<'a>(
            cmp: &'a ComparisonReport,
            profile: &str,
            metric: &str,
        ) -> &'a MetricComparisonRow {
            cmp.metric_rows
                .iter()
                .find(|r| r.profile == profile && r.metric == metric)
                .unwrap()
        }

        let d_p50 = find_row(&cmp_a1, "direct", "ttfp_p50_ms");
        assert_eq!(d_p50.classification, StatisticalClassification::Noise);
        assert_eq!(
            d_p50
                .statistical_checks
                .unwrap()
                .practical_effect_threshold_raw,
            5.0
        );

        let t_p50 = find_row(&cmp_a1, "tor", "ttfp_p50_ms");
        assert_eq!(t_p50.classification, StatisticalClassification::Noise);
        assert_eq!(
            t_p50
                .statistical_checks
                .unwrap()
                .practical_effect_threshold_raw,
            200.0
        );

        let d_rsr = find_row(&cmp_a1, "direct", "read_success_rate");
        assert_eq!(d_rsr.classification, StatisticalClassification::Noise);
        assert!(!d_rsr.statistical_checks.unwrap().clears_practical_effect);

        let e_prop = find_row(&cmp_a1, "direct", "edit_propagation_time_p50_s");
        let e_stats = e_prop.statistical_checks.unwrap();
        assert!(
            e_stats.sign_test.p_value < 0.05,
            "diagnostic sign test p should be < 0.05 (got {})",
            e_stats.sign_test.p_value
        );
        assert!(
            !e_stats.wilcoxon.significant,
            "Wilcoxon p should be >= 0.05 (got {})",
            e_stats.wilcoxon.p_value
        );
        assert_eq!(
            e_prop.classification,
            StatisticalClassification::Noise,
            "sign test is diagnostic only and must not gate improvement"
        );

        let d_rec = find_row(&cmp_a1, "direct", "recovery_time_s");
        assert_eq!(d_rec.classification, StatisticalClassification::Regressed);
        assert_eq!(d_rec.status, MetricStatus::TargetMet);

        let md = cmp_a1.render_markdown();
        assert!(md.contains("Paired Statistical Checks (Full ADR, `n = 20`"));
        assert!(md.contains("`REGRESSED`"));

        // Candidate B clears max(abs, rel * |base|) on all three disagreeing bounds -> IMPROVED!
        let cand_b = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &[94_000_000; 20],
            &[9_750_000_000; 20],
            &[[99, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &[Some(2_000_000_000); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("cand_b");
        let cmp_b =
            compare_scorecards(&base20, &cand_b, &thresholds, CompareOptions::default()).unwrap();
        assert!(cmp_b.passed);
        assert_eq!(
            find_row(&cmp_b, "direct", "ttfp_p50_ms").classification,
            StatisticalClassification::Improved
        );
        assert_eq!(
            find_row(&cmp_b, "tor", "ttfp_p50_ms").classification,
            StatisticalClassification::Improved
        );
        assert_eq!(
            find_row(&cmp_b, "direct", "read_success_rate").classification,
            StatisticalClassification::Improved
        );
    }

    #[test]
    fn exact_raw_wilcoxon_preserves_ties_without_ulp_drift_and_enforces_directionality() {
        let thresholds =
            ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
        let seeds20: Vec<u64> = (10_000..10_020).collect();

        // 1. Exact integer/rational tie preservation against IEEE-754 1-ULP drift:
        //    - edit_propagation_time_p50_s: base = 2.2s, cand = 14x 2.1s + 6x 2.3s
        //      (all 20 exact deltas have |delta| = 100_000_000 ns; true p = 0.115318 -> NOISE,
        //      whereas float subtraction 2.1 - 2.2 vs 2.3 - 2.2 would split the tie to p = 0.00071!).
        //    - read_success_rate: base = 87/89, cand = 14x 88/89 + 6x 86/89
        //      (all 20 exact rational deltas have |delta| = 1/89; true p = 0.115318 -> NOISE!).
        let base_tie = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &[100_000_000; 20],
            &[10_000_000_000; 20],
            &[[87, 89]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &[Some(2_200_000_000); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("base_tie");

        let mut cand_rsr = [[88, 89]; 20];
        for slot in &mut cand_rsr[14..20] {
            *slot = [86, 89];
        }
        let mut cand_prop = [Some(2_100_000_000); 20];
        for slot in &mut cand_prop[14..20] {
            *slot = Some(2_300_000_000);
        }
        let cand_tie = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &[100_000_000; 20],
            &[10_000_000_000; 20],
            &cand_rsr,
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &cand_prop,
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("cand_tie");

        let tie_cmp =
            compare_scorecards(&base_tie, &cand_tie, &thresholds, CompareOptions::default())
                .expect("tie compare");
        let expected_p_14_6 = 120_920.0 / 1_048_576.0; // 2 * sum_{k=0..=6} C(20,k) / 2^20

        let prop_row = tie_cmp
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "edit_propagation_time_p50_s")
            .unwrap();
        let prop_w = prop_row.statistical_checks.unwrap().wilcoxon;
        assert!(prop_w.has_ties);
        assert_eq!(prop_w.w_plus, 63.0);
        assert_eq!(prop_w.w_minus, 147.0);
        assert!((prop_w.p_value - expected_p_14_6).abs() < 1e-12);
        assert!(!prop_w.significant);
        assert_eq!(prop_row.classification, StatisticalClassification::Noise);

        let rsr_row = tie_cmp
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "read_success_rate")
            .unwrap();
        let rsr_w = rsr_row.statistical_checks.unwrap().wilcoxon;
        assert!(rsr_w.has_ties);
        assert_eq!(rsr_w.w_plus, 147.0);
        assert_eq!(rsr_w.w_minus, 63.0);
        assert!((rsr_w.p_value - expected_p_14_6).abs() < 1e-12);
        assert!(!rsr_w.significant);
        assert_eq!(rsr_row.classification, StatisticalClassification::Noise);

        // 2. Exact u128 (256/512-bit) byte-ns ratio tie preservation.
        let den: u128 = 89_000_000_000_000_000_000_000;
        let base_u128 = RawPerSeedValues::RatioU128(vec![
            RatioPairU128::new(
                87_000_000_000_000_000_000_000,
                den
            );
            20
        ]);
        let mut cand_u128_vec = vec![RatioPairU128::new(88_000_000_000_000_000_000_000, den); 14];
        cand_u128_vec.extend(vec![
            RatioPairU128::new(86_000_000_000_000_000_000_000, den);
            6
        ]);
        let exact_u128 =
            build_exact_paired_deltas(&base_u128, &RawPerSeedValues::RatioU128(cand_u128_vec))
                .expect("u128 exact deltas");
        let u128_w = compute_wilcoxon_from_exact(&exact_u128);
        assert!(u128_w.has_ties);
        assert!((u128_w.p_value - expected_p_14_6).abs() < 1e-12);

        // 3. Directional disagreement: skewed n=74 distribution where 45 seeds
        //    improve by -10 ms (so 95% median bootstrap CI is [-10, -10] < 0)
        //    while 29 seeds regress by +1000 ms (so Wilcoxon is statistically
        //    significant in the REGRESSING direction: W+ > W-, p < 0.05).
        //    Must classify as NOISE, never IMPROVED!
        let base_skew = ParsedMetricData {
            unit: Some(MetricUnit::Milliseconds),
            raw_kind: RawMetricKind::DurationNsMs,
            raw_per_seed: RawPerSeedValues::U64(vec![Some(100_000_000); 74]),
            median: Some(100.0),
            p25: Some(100.0),
            p75: Some(100.0),
            worst: Some(100.0),
            censored: false,
            unmeasurable: false,
            per_seed: vec![Some(100.0); 74],
            recovery_completed: None,
            per_seed_recovery_completed: None,
            edit_converged: None,
            per_seed_edit_converged: None,
            byte_ns_denominators: None,
            traffic_raw_bytes: None,
        };
        let mut cand_skew_ns = vec![Some(90_000_000u64); 45];
        cand_skew_ns.extend(vec![Some(1_100_000_000u64); 29]);
        let cand_skew_ms: Vec<Option<f64>> =
            cand_skew_ns.iter().map(|v| v.map(nanos_to_ms)).collect();
        let cand_skew = ParsedMetricData {
            unit: Some(MetricUnit::Milliseconds),
            raw_kind: RawMetricKind::DurationNsMs,
            raw_per_seed: RawPerSeedValues::U64(cand_skew_ns),
            median: Some(90.0),
            p25: Some(90.0),
            p75: Some(1100.0),
            worst: Some(1100.0),
            censored: false,
            unmeasurable: false,
            per_seed: cand_skew_ms,
            recovery_completed: None,
            per_seed_recovery_completed: None,
            edit_converged: None,
            per_seed_edit_converged: None,
            byte_ns_denominators: None,
            traffic_raw_bytes: None,
        };
        let skew_threshold = MetricThreshold {
            direction: MetricDirection::LowerIsBetter,
            unit: MetricUnit::Milliseconds,
            definition_id: None,
            amendment: None,
            rebaseline_id: None,
            floor: 2000.0,
            worst_seed_floor: None,
            target: 50.0,
            min_practical_effect_abs: Some(DecimalBound::from_f64(5.0).unwrap()),
            min_practical_effect_rel: Some(DecimalBound::from_f64(0.02).unwrap()),
            notes: None,
        };
        let (_delta, stats_opt, cls) = compute_paired_statistics(
            &base_skew,
            &cand_skew,
            &skew_threshold,
            DEFAULT_BOOTSTRAP_RESAMPLES,
            DEFAULT_BOOTSTRAP_SEED,
            "skew",
            "direct",
            "opening_speed",
            "ttfp_p50_ms",
        );
        let st = stats_opt.expect("stats");
        assert!(st.ci_excludes_zero_improving);
        assert!(st.clears_practical_effect);
        assert!(st.wilcoxon.significant);
        assert!(st.wilcoxon.w_plus > st.wilcoxon.w_minus);
        assert_eq!(
            cls,
            StatisticalClassification::Noise,
            "opposite-sign Wilcoxon regression must never classify as IMPROVED"
        );
    }

    #[test]
    fn exact_paired_deltas_govern_practical_bound_equality_and_preserve_large_integer_or_ratio_changes()
     {
        // 1. Exact practical-bound equality: 20 identical propagation changes
        //    from 2.3 s to 1.8 s have exact delta -0.5 s. Floating-point
        //    subtraction `1.8 - 2.3` yields `-0.4999999999999998`, which would
        //    incorrectly fail an inclusive 0.5 s bound.
        let base_prop = ParsedMetricData {
            unit: Some(MetricUnit::Seconds),
            raw_kind: RawMetricKind::DurationNsSecs,
            raw_per_seed: RawPerSeedValues::U64(vec![Some(2_300_000_000); 20]),
            median: Some(2.3),
            p25: Some(2.3),
            p75: Some(2.3),
            worst: Some(2.3),
            censored: false,
            unmeasurable: false,
            per_seed: vec![Some(2.3); 20],
            recovery_completed: None,
            per_seed_recovery_completed: None,
            edit_converged: Some(true),
            per_seed_edit_converged: Some(vec![true; 20]),
            byte_ns_denominators: None,
            traffic_raw_bytes: None,
        };
        let cand_prop = ParsedMetricData {
            raw_per_seed: RawPerSeedValues::U64(vec![Some(1_800_000_000); 20]),
            median: Some(1.8),
            p25: Some(1.8),
            p75: Some(1.8),
            worst: Some(1.8),
            per_seed: vec![Some(1.8); 20],
            ..base_prop.clone()
        };
        let prop_threshold = MetricThreshold {
            direction: MetricDirection::LowerIsBetter,
            unit: MetricUnit::Seconds,
            definition_id: None,
            amendment: None,
            rebaseline_id: None,
            floor: 10.0,
            worst_seed_floor: None,
            target: 2.0,
            min_practical_effect_abs: Some(DecimalBound::from_f64(0.5).unwrap()),
            min_practical_effect_rel: Some(DecimalBound::from_f64(0.05).unwrap()),
            notes: None,
        };
        let (delta_prop, stats_prop, cls_prop) = compute_paired_statistics(
            &base_prop,
            &cand_prop,
            &prop_threshold,
            DEFAULT_BOOTSTRAP_RESAMPLES,
            DEFAULT_BOOTSTRAP_SEED,
            "exact-bound",
            "direct",
            "edit_cost",
            "edit_propagation_time_p50_s",
        );
        let d_prop = delta_prop.expect("delta");
        let s_prop = stats_prop.expect("stats");
        assert_eq!(d_prop.median_delta, -0.5);
        assert_eq!(d_prop.ci95_low, -0.5);
        assert_eq!(d_prop.ci95_high, -0.5);
        assert_eq!(s_prop.median_delta_raw, -0.5);
        assert!(s_prop.clears_practical_effect);
        assert!(s_prop.ci_excludes_zero_improving);
        assert_eq!(cls_prop, StatisticalClassification::Improved);

        // 2. Large integer u64 change lost by subtracting rounded f64 operands:
        //    `2^53` and `2^53 + 1` both round to the same f64 (`9007199254740992.0`),
        //    yet their exact paired delta is `+1`.
        let two_53: u64 = 1u64 << 53;
        let base_big = ParsedMetricData {
            unit: Some(MetricUnit::Bytes),
            raw_kind: RawMetricKind::ScalarBytes,
            raw_per_seed: RawPerSeedValues::U64(vec![Some(two_53); 20]),
            median: Some(two_53 as f64),
            p25: Some(two_53 as f64),
            p75: Some(two_53 as f64),
            worst: Some(two_53 as f64),
            censored: false,
            unmeasurable: false,
            per_seed: vec![Some(two_53 as f64); 20],
            recovery_completed: None,
            per_seed_recovery_completed: None,
            edit_converged: Some(true),
            per_seed_edit_converged: Some(vec![true; 20]),
            byte_ns_denominators: None,
            traffic_raw_bytes: None,
        };
        let cand_big = ParsedMetricData {
            raw_per_seed: RawPerSeedValues::U64(vec![Some(two_53 + 1); 20]),
            median: Some((two_53 + 1) as f64),
            p25: Some((two_53 + 1) as f64),
            p75: Some((two_53 + 1) as f64),
            worst: Some((two_53 + 1) as f64),
            per_seed: vec![Some((two_53 + 1) as f64); 20],
            ..base_big.clone()
        };
        assert_eq!(
            cand_big.per_seed[0].unwrap() - base_big.per_seed[0].unwrap(),
            0.0,
            "confirm f64 subtraction loses +1 at 2^53"
        );
        let big_threshold = MetricThreshold {
            direction: MetricDirection::LowerIsBetter,
            unit: MetricUnit::Bytes,
            definition_id: None,
            amendment: None,
            rebaseline_id: None,
            floor: 1e18,
            worst_seed_floor: None,
            target: 1.0,
            min_practical_effect_abs: Some(DecimalBound::from_f64(1.0).unwrap()),
            min_practical_effect_rel: None,
            notes: None,
        };
        let (delta_big, stats_big, cls_big) = compute_paired_statistics(
            &base_big,
            &cand_big,
            &big_threshold,
            DEFAULT_BOOTSTRAP_RESAMPLES,
            DEFAULT_BOOTSTRAP_SEED,
            "big-u64",
            "direct",
            "edit_cost",
            "bytes_sent_per_edit_p50",
        );
        let d_big = delta_big.expect("delta");
        let s_big = stats_big.expect("stats");
        assert_eq!(d_big.median_delta, 1.0);
        assert_eq!(s_big.median_delta_raw, 1.0);
        assert!(s_big.clears_practical_effect);
        assert!(s_big.ci_excludes_zero_regressing);
        assert_eq!(cls_big, StatisticalClassification::Regressed);

        // 3. Large u128 byte-ns ratio change lost by subtracting rounded f64:
        //    `10^20 / 10^20` and `(10^20 + 1000) / 10^20` both round to `1.0`,
        //    yet their exact paired delta is `+1e-17`.
        let den: u128 = 100_000_000_000_000_000_000;
        let base_rat = ParsedMetricData {
            unit: Some(MetricUnit::GbPerUsefulGb),
            raw_kind: RawMetricKind::WideRatioByteNs,
            raw_per_seed: RawPerSeedValues::RatioU128(vec![RatioPairU128::new(den, den); 20]),
            median: Some(1.0),
            p25: Some(1.0),
            p75: Some(1.0),
            worst: Some(1.0),
            censored: false,
            unmeasurable: false,
            per_seed: vec![Some(1.0); 20],
            recovery_completed: None,
            per_seed_recovery_completed: None,
            edit_converged: None,
            per_seed_edit_converged: None,
            byte_ns_denominators: Some(vec![den; 20]),
            traffic_raw_bytes: None,
        };
        let cand_rat = ParsedMetricData {
            raw_per_seed: RawPerSeedValues::RatioU128(vec![
                RatioPairU128::new(den + 1_000, den);
                20
            ]),
            ..base_rat.clone()
        };
        assert_eq!(
            RatioPairU128::new(den + 1_000, den).as_f64().unwrap()
                - RatioPairU128::new(den, den).as_f64().unwrap(),
            0.0,
            "confirm f64 subtraction loses 1e-17 on u128 ratios"
        );
        let rat_threshold = MetricThreshold {
            direction: MetricDirection::LowerIsBetter,
            unit: MetricUnit::GbPerUsefulGb,
            definition_id: None,
            amendment: None,
            rebaseline_id: None,
            floor: 4.0,
            worst_seed_floor: None,
            target: 3.0,
            min_practical_effect_abs: None,
            min_practical_effect_rel: None,
            notes: None,
        };
        let (delta_rat, stats_rat, cls_rat) = compute_paired_statistics(
            &base_rat,
            &cand_rat,
            &rat_threshold,
            DEFAULT_BOOTSTRAP_RESAMPLES,
            DEFAULT_BOOTSTRAP_SEED,
            "big-u128-ratio",
            "direct",
            "hosting_cost",
            "storage_gb_per_useful_gb",
        );
        let d_rat = delta_rat.expect("delta");
        let s_rat = stats_rat.expect("stats");
        assert!(d_rat.median_delta > 0.0);
        assert!((s_rat.median_delta_raw - 1e-17).abs() < 1e-30);
        assert!(s_rat.clears_practical_effect);
        assert!(s_rat.ci_excludes_zero_regressing);
        assert_eq!(cls_rat, StatisticalClassification::Regressed);

        // 4. Relative-bound exact equality vs. 1-ns just-below-bound regression:
        //    20 identical propagation changes from 12.0 s to 11.4 s with
        //    abs = 0.5 s and rel = 0.05 have exact delta -0.6 s == -(0.05 * 12.0 s).
        //    In IEEE-754 f64, `0.05_f64 * 12.0_f64 == 0.6000000000000001 > 0.6`,
        //    which would falsely classify exact equality as NOISE.
        //    Conversely, 12.0 s to 11.400000001 s (-0.599999999 s, 1 ns shy)
        //    must still fail the relative bound (proving no permissive tolerance).
        let thresholds =
            ThresholdsConfig::parse_str(stage2_focused_thresholds_json()).expect("thresholds");
        let seeds20: Vec<u64> = (20_000..20_020).collect();
        let base_rel = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &[100_000_000; 20],
            &[4_000_000_000; 20],
            &[[100, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &[Some(12_000_000_000); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("base_rel");
        let cand_rel_exact = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &[100_000_000; 20],
            &[4_000_000_000; 20],
            &[[100, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &[Some(11_400_000_000); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("cand_rel_exact");
        let cand_rel_below = ParsedScorecardReport::parse_str(&build_stage2_suite_report_json(
            &seeds20,
            &[100_000_000; 20],
            &[4_000_000_000; 20],
            &[[100, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(8_000); 20],
            &[Some(11_400_000_001); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        ))
        .expect("cand_rel_below");

        let cmp_exact = compare_scorecards(
            &base_rel,
            &cand_rel_exact,
            &thresholds,
            CompareOptions::default(),
        )
        .expect("cmp_exact");
        let exact_row = cmp_exact
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "edit_propagation_time_p50_s")
            .expect("direct edit_propagation_time_p50_s");
        let exact_stats = exact_row.statistical_checks.expect("exact stats");
        assert!(
            exact_stats.min_practical_effect_rel.unwrap() * exact_row.baseline_median.unwrap()
                > exact_stats.median_delta_raw.abs(),
            "confirm naive f64 relative product overshoots exact 0.6"
        );
        assert_eq!(exact_stats.median_delta_raw, -0.6);
        assert_eq!(exact_stats.practical_effect_threshold_raw, 0.6);
        assert!(exact_stats.ci_excludes_zero_improving);
        assert!(exact_stats.wilcoxon.significant);
        assert!(exact_stats.clears_practical_effect);
        assert_eq!(
            exact_row.classification,
            StatisticalClassification::Improved
        );

        let cmp_below = compare_scorecards(
            &base_rel,
            &cand_rel_below,
            &thresholds,
            CompareOptions::default(),
        )
        .expect("cmp_below");
        let below_row = cmp_below
            .metric_rows
            .iter()
            .find(|r| r.profile == "direct" && r.metric == "edit_propagation_time_p50_s")
            .expect("direct edit_propagation_time_p50_s");
        let below_stats = below_row.statistical_checks.expect("below stats");
        assert_eq!(below_stats.practical_effect_threshold_raw, 0.6);
        assert!(below_stats.ci_excludes_zero_improving);
        assert!(below_stats.wilcoxon.significant);
        assert!(!below_stats.clears_practical_effect);
        assert_eq!(below_row.classification, StatisticalClassification::Noise);

        // 5. Exact relative-bound equality & just-below-bound on u128 ratios:
        //    3.0 -> 2.94 with abs = 0.05, rel = 0.02 (0.02 * 3.0 = 0.06 exact).
        let base_rat_rel = ParsedMetricData {
            raw_per_seed: RawPerSeedValues::RatioU128(vec![RatioPairU128::new(3 * den, den); 20]),
            median: Some(3.0),
            p25: Some(3.0),
            p75: Some(3.0),
            worst: Some(3.0),
            per_seed: vec![Some(3.0); 20],
            ..base_rat.clone()
        };
        let cand_rat_exact = ParsedMetricData {
            raw_per_seed: RawPerSeedValues::RatioU128(vec![
                RatioPairU128::new(
                    294 * (den / 100),
                    den
                );
                20
            ]),
            median: Some(2.94),
            p25: Some(2.94),
            p75: Some(2.94),
            worst: Some(2.94),
            per_seed: vec![Some(2.94); 20],
            ..base_rat.clone()
        };
        let cand_rat_below = ParsedMetricData {
            raw_per_seed: RawPerSeedValues::RatioU128(vec![
                RatioPairU128::new(
                    294 * (den / 100) + 1,
                    den
                );
                20
            ]),
            ..cand_rat_exact.clone()
        };
        let rat_rel_threshold = MetricThreshold {
            direction: MetricDirection::LowerIsBetter,
            unit: MetricUnit::GbPerUsefulGb,
            definition_id: None,
            amendment: None,
            rebaseline_id: None,
            floor: 4.0,
            worst_seed_floor: None,
            target: 2.5,
            min_practical_effect_abs: Some(DecimalBound::from_f64(0.05).unwrap()),
            min_practical_effect_rel: Some(DecimalBound::from_f64(0.02).unwrap()),
            notes: None,
        };
        let (_, stats_re, cls_re) = compute_paired_statistics(
            &base_rat_rel,
            &cand_rat_exact,
            &rat_rel_threshold,
            DEFAULT_BOOTSTRAP_RESAMPLES,
            DEFAULT_BOOTSTRAP_SEED,
            "rat-rel-exact",
            "direct",
            "hosting_cost",
            "storage_gb_per_useful_gb",
        );
        assert!(stats_re.unwrap().clears_practical_effect);
        assert_eq!(cls_re, StatisticalClassification::Improved);

        let (_, stats_rb, cls_rb) = compute_paired_statistics(
            &base_rat_rel,
            &cand_rat_below,
            &rat_rel_threshold,
            DEFAULT_BOOTSTRAP_RESAMPLES,
            DEFAULT_BOOTSTRAP_SEED,
            "rat-rel-below",
            "direct",
            "hosting_cost",
            "storage_gb_per_useful_gb",
        );
        assert!(!stats_rb.unwrap().clears_practical_effect);
        assert_eq!(cls_rb, StatisticalClassification::Noise);
    }

    #[test]
    fn rejects_contradictory_edit_cost_hosting_cost_durability_and_read_success_rate_reports() {
        let seeds: Vec<u64> = (1000..=1004).collect();
        let valid_json = build_stage2_suite_report_json(
            &seeds,
            &[110_000_000; 5],
            &[4_000_000_000; 5],
            &[[100, 100]; 5],
            &[[0, 10_000]; 5],
            &[Some(5_000_000_000); 5],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(6_000); 5],
            &[Some(1_000_000_000); 5],
            PRE_SHARDING_OBJECTS_UNIT,
        );
        // Sanity check baseline parses cleanly.
        ParsedScorecardReport::parse_str(&valid_json).expect("valid report");

        let mutate_json = |f: &dyn Fn(&mut BTreeMap<String, JsonValue>)| -> String {
            let JsonValue::Object(mut root) = JsonValue::parse(&valid_json).unwrap() else {
                unreachable!()
            };
            f(&mut root);
            JsonValue::Object(root).to_canonical_pretty().unwrap()
        };

        // 1a. Hidden failed (unconverged) raw edit behind successful summary percentiles/flags.
        let hidden_failed_edit = mutate_json(&|root| {
            let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(s_edit) = scenarios.get_mut("stage2-edits").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(direct) = s_edit.get_mut("direct").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(ec) = dims.get_mut("edit_cost").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(diag) = ec.get_mut("diagnostics").unwrap() else {
                unreachable!()
            };
            let JsonValue::Array(per_seed) = diag.get_mut("per_seed_edits").unwrap() else {
                unreachable!()
            };
            let JsonValue::Array(seed0_edits) = &mut per_seed[0] else {
                unreachable!()
            };
            let JsonValue::Object(edit1) = &mut seed0_edits[1] else {
                unreachable!()
            };
            edit1.insert("converged".to_owned(), JsonValue::Bool(false));
            edit1.insert("bytes_sent_per_edit".to_owned(), JsonValue::Null);
            edit1.insert("propagation_duration_ns".to_owned(), JsonValue::Null);
            let JsonValue::Array(conv_counts) = diag.get_mut("converged_edits_per_seed").unwrap()
            else {
                unreachable!()
            };
            conv_counts[0] = JsonValue::uint(1);
        });
        let err = ParsedScorecardReport::parse_str(&hidden_failed_edit)
            .expect_err("failed raw edit hidden behind successful summaries must be rejected");
        assert!(
            err.to_string().contains("per_seed_edits"),
            "unexpected error: {err}"
        );

        // 1b. Mismatched nearest-rank percentile vs recorded per_seed_edits.
        let mismatched_edit_pct = mutate_json(&|root| {
            let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(s_edit) = scenarios.get_mut("stage2-edits").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(direct) = s_edit.get_mut("direct").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(ec) = dims.get_mut("edit_cost").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(diag) = ec.get_mut("diagnostics").unwrap() else {
                unreachable!()
            };
            let JsonValue::Array(per_seed) = diag.get_mut("per_seed_edits").unwrap() else {
                unreachable!()
            };
            let JsonValue::Array(seed0_edits) = &mut per_seed[0] else {
                unreachable!()
            };
            let JsonValue::Object(edit0) = &mut seed0_edits[0] else {
                unreachable!()
            };
            edit0.insert("objects_changed".to_owned(), JsonValue::uint(99));
        });
        let err = ParsedScorecardReport::parse_str(&mismatched_edit_pct)
            .expect_err("mismatched nearest-rank edit percentile must be rejected");
        assert!(
            err.to_string().contains("nearest-rank recomputation"),
            "unexpected error: {err}"
        );

        // 1c. Duplicate edit_index (two copies of successful edit 0, missing edit 1)
        //     with internally consistent counts, flags, and recomputed percentiles.
        let build_dup_edit = |second_edit_index: u64| {
            mutate_json(&|root| {
                let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
                    unreachable!()
                };
                let JsonValue::Object(s_edit) = scenarios.get_mut("stage2-edits").unwrap() else {
                    unreachable!()
                };
                let JsonValue::Object(direct) = s_edit.get_mut("direct").unwrap() else {
                    unreachable!()
                };
                let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
                    unreachable!()
                };
                let JsonValue::Object(ec) = dims.get_mut("edit_cost").unwrap() else {
                    unreachable!()
                };
                let JsonValue::Object(diag) = ec.get_mut("diagnostics").unwrap() else {
                    unreachable!()
                };
                let JsonValue::Array(per_seed) = diag.get_mut("per_seed_edits").unwrap() else {
                    unreachable!()
                };
                let JsonValue::Array(seed0_edits) = &mut per_seed[0] else {
                    unreachable!()
                };
                let mut dup = seed0_edits[0].clone();
                let JsonValue::Object(dup_obj) = &mut dup else {
                    unreachable!()
                };
                dup_obj.insert("edit_index".to_owned(), JsonValue::uint(second_edit_index));
                seed0_edits[1] = dup;

                // Keep all p95 raw arrays internally consistent with the duplicated edit 0
                // values (for 5 seeds [3, 4, 4, 4, 4], p25/median/p75/worst remain 4).
                let JsonValue::Object(metrics) = ec.get_mut("metrics").unwrap() else {
                    unreachable!()
                };
                for (m_name, field, val) in [
                    ("shards_changed_per_edit_p95", "per_seed_counts", 3u64),
                    ("bytes_sent_per_edit_p95", "per_seed_bytes", 6_000u64),
                    (
                        "edit_propagation_time_p95_s",
                        "per_seed_ns",
                        1_000_000_000u64,
                    ),
                ] {
                    let JsonValue::Object(mobj) = metrics.get_mut(m_name).unwrap() else {
                        unreachable!()
                    };
                    let JsonValue::Array(raw_arr) = mobj.get_mut(field).unwrap() else {
                        unreachable!()
                    };
                    raw_arr[0] = JsonValue::uint(val);
                }
            })
        };
        // Control: with consecutive edit_index = 1, counts/flags/percentiles are all consistent.
        ParsedScorecardReport::parse_str(&build_dup_edit(1))
            .expect("control report with canonical edit_index 0..2 must parse");
        // Duplicating edit_index = 0 must be rejected despite consistent counts/flags/percentiles.
        let err = ParsedScorecardReport::parse_str(&build_dup_edit(0))
            .expect_err("duplicate edit_index hiding a missing scheduled edit must be rejected");
        assert!(
            err.to_string().contains("edit_index"),
            "unexpected error: {err}"
        );

        // 2a. Contradictory Hosting Cost: nonzero ordinary traffic vs internally
        //     consistent zero daily traffic.
        let zero_daily_traffic = mutate_json(&|root| {
            let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(s_dep) = scenarios.get_mut("stage2-departures").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(direct) = s_dep.get_mut("direct").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(hc) = dims.get_mut("hosting_cost").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(metrics) = hc.get_mut("metrics").unwrap() else {
                unreachable!()
            };
            let u_den: u128 = 1_000_000u128 * u128::from(MIN_STEADY_STATE_WINDOW_NS);
            let zero_pairs = vec![RatioPairU128::new(0, u_den); 5];
            let mut eg_m = WideRatioMetricSummary::lower_is_better(zero_pairs.clone())
                .to_json_map("per_seed_byte_ns");
            eg_m.insert(
                "per_seed_bytes".to_owned(),
                JsonValue::Array(vec![JsonValue::uint(0); 5]),
            );
            let mut in_m = WideRatioMetricSummary::lower_is_better(zero_pairs.clone())
                .to_json_map("per_seed_byte_ns");
            in_m.insert(
                "per_seed_bytes".to_owned(),
                JsonValue::Array(vec![JsonValue::uint(0); 5]),
            );
            let mut tot_m =
                WideRatioMetricSummary::lower_is_better(zero_pairs).to_json_map("per_seed_byte_ns");
            tot_m.insert("egress".to_owned(), JsonValue::Object(eg_m));
            tot_m.insert("ingress".to_owned(), JsonValue::Object(in_m));
            tot_m.insert(
                "per_seed_wire_bytes".to_owned(),
                JsonValue::Array(vec![JsonValue::uint(0); 5]),
            );
            metrics.insert(
                "traffic_gb_per_useful_gb_per_day".to_owned(),
                JsonValue::Object(tot_m),
            );
        });
        let err = ParsedScorecardReport::parse_str(&zero_daily_traffic).expect_err(
            "zero daily traffic contradicting nonzero ordinary traffic must be rejected",
        );
        assert!(
            err.to_string().contains("traffic_gb_per_useful_gb_per_day")
                && err.to_string().contains("disagrees"),
            "unexpected error: {err}"
        );

        // 2b. Omitted daily traffic on a 6-hour window with optional flag omitted.
        let omitted_daily = mutate_json(&|root| {
            let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(s_dep) = scenarios.get_mut("stage2-departures").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(direct) = s_dep.get_mut("direct").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(hc) = dims.get_mut("hosting_cost").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(diag) = hc.get_mut("diagnostics").unwrap() else {
                unreachable!()
            };
            diag.remove("steady_state_daily_rate_applicable");
            let JsonValue::Object(metrics) = hc.get_mut("metrics").unwrap() else {
                unreachable!()
            };
            metrics.remove("traffic_gb_per_useful_gb_per_day");
        });
        let err = ParsedScorecardReport::parse_str(&omitted_daily)
            .expect_err("omitted daily traffic on 6h window must be rejected even without flag");
        assert!(
            err.to_string().contains("window_duration_ns"),
            "unexpected error: {err}"
        );

        // 3a. Contradictory Durability loss pair ([0, 10000] vs surviving=9900).
        let contradictory_loss = mutate_json(&|root| {
            let JsonValue::Object(scenarios) = root.get_mut("scenarios").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(s_dep) = scenarios.get_mut("stage2-departures").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(direct) = s_dep.get_mut("direct").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(dims) = direct.get_mut("dimensions").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(dur) = dims.get_mut("durability").unwrap() else {
                unreachable!()
            };
            let JsonValue::Object(diag) = dur.get_mut("diagnostics").unwrap() else {
                unreachable!()
            };
            let JsonValue::Array(surv) =
                diag.get_mut("verifiable_surviving_bytes_per_seed").unwrap()
            else {
                unreachable!()
            };
            surv[0] = JsonValue::uint(9_900);
        });
        let err = ParsedScorecardReport::parse_str(&contradictory_loss)
            .expect_err("zero loss pair contradicting surviving bytes must be rejected");
        assert!(
            err.to_string().contains("canonical departure bytes"),
            "unexpected error: {err}"
        );

        // 3b. Impossible read_success_rate count [101, 100] (numerator > denominator).
        let impossible_rsr = build_stage2_suite_report_json(
            &seeds,
            &[110_000_000; 5],
            &[4_000_000_000; 5],
            &[[101, 100], [100, 100], [100, 100], [100, 100], [100, 100]],
            &[[0, 10_000]; 5],
            &[Some(5_000_000_000); 5],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(6_000); 5],
            &[Some(1_000_000_000); 5],
            PRE_SHARDING_OBJECTS_UNIT,
        );
        let err = ParsedScorecardReport::parse_str(&impossible_rsr)
            .expect_err("read_success_rate [101, 100] must be rejected");
        assert!(
            err.to_string()
                .contains("rate numerator (101) exceeds denominator (100)"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn full_adr_rejects_non_10000_bootstrap_resamples_and_sign_test_stays_exact_above_100() {
        // 1. Full ADR (n = 20) rejects bootstrap_resamples != 10_000 so a
        //    different resample count cannot silently alter classifications.
        let seeds: Vec<u64> = (3000..3020).collect();
        let report_json = build_stage2_suite_report_json(
            &seeds,
            &[110_000_000; 20],
            &[4_000_000_000; 20],
            &[[100, 100]; 20],
            &[[0, 10_000]; 20],
            &[Some(5_000_000_000); 20],
            &[Some(1_000_000_000); 20],
            &[Some(3); 20],
            &[Some(6_000); 20],
            &[Some(1_000_000_000); 20],
            PRE_SHARDING_OBJECTS_UNIT,
        );
        let base = ParsedScorecardReport::parse_str(&report_json).unwrap();
        let cand = ParsedScorecardReport::parse_str(&report_json).unwrap();

        let bad_thresholds_json = stage2_focused_thresholds_json().replace(
            r#""bootstrap_resamples": 10000"#,
            r#""bootstrap_resamples": 1000"#,
        );
        let bad_thresholds =
            ThresholdsConfig::parse_str(&bad_thresholds_json).expect("thresholds parse");
        let err = compare_scorecards(&base, &cand, &bad_thresholds, CompareOptions::default())
            .expect_err("Full ADR n>=20 comparison with bootstrap_resamples != 10000 must fail");
        assert!(
            err.to_string().contains("bootstrap_resamples == 10000"),
            "unexpected error: {err}"
        );

        // 2. Exact two-sided paired sign test above the m = 100 cutoff:
        //    m = 101, k = 0 -> exact 2^-100 (not a normal approximation).
        let sign_101_0 = compute_exact_sign_test(&vec![1.0; 101]);
        assert_eq!(sign_101_0.nonzero_count, 101);
        let expected_2_neg100 = 2.0_f64.powi(-100);
        assert_eq!(
            sign_101_0.p_value, expected_2_neg100,
            "m=101, k=0 must equal exact 2^-100"
        );

        //    m = 101, k = 1 -> exact 2 * (1 + 101) * 2^-101 = 102 * 2^-100.
        let mut d_101_1 = vec![1.0; 100];
        d_101_1.push(-1.0);
        let sign_101_1 = compute_exact_sign_test(&d_101_1);
        let expected_101_1 = 102.0 * 2.0_f64.powi(-100);
        assert!(
            ((sign_101_1.p_value - expected_101_1) / expected_101_1).abs() < 1e-14,
            "m=101, k=1 expected {expected_101_1:e}, got {:e}",
            sign_101_1.p_value
        );

        //    m = 102, k = 2 -> exact 2 * (1 + 102 + 5151) * 2^-102 = 5254 * 2^-101.
        let mut d_102_2 = vec![1.0; 100];
        d_102_2.extend_from_slice(&[-1.0, -1.0]);
        let sign_102_2 = compute_exact_sign_test(&d_102_2);
        let expected_102_2 = 5254.0 * 2.0_f64.powi(-101);
        assert!(
            ((sign_102_2.p_value - expected_102_2) / expected_102_2).abs() < 1e-14,
            "m=102, k=2 expected {expected_102_2:e}, got {:e}",
            sign_102_2.p_value
        );

        //    Verify recurrence matches exact u128 formula at m = 100, k = 30
        //    and stays finite/in-range for m = 1000, k = 450 (C(1000,450) > 10^299).
        let mut d_100_30 = vec![1.0; 70];
        d_100_30.extend(vec![-1.0; 30]);
        let exact_100_30 = compute_exact_sign_test(&d_100_30).p_value;
        let recur_100_30 = exact_two_sided_binomial_tail_f64(100, 30);
        assert!(
            ((recur_100_30 - exact_100_30) / exact_100_30).abs() < 1e-13,
            "recurrence ({recur_100_30:e}) disagreed with exact u128 ({exact_100_30:e})"
        );
        let big_p = exact_two_sided_binomial_tail_f64(1000, 450);
        assert!(big_p.is_finite() && big_p > 0.0 && big_p < 1.0);
    }

    #[test]
    fn rejects_decimal_bound_minimum_signed_exponent_without_overflow() {
        let base = stage2_focused_thresholds_json();

        // Direct i64::MIN exponent (`total_exp == i64::MIN`).
        let min_exp_abs = base.replacen(
            r#""min_practical_effect_abs": 5.0,"#,
            r#""min_practical_effect_abs": 1e-9223372036854775808,"#,
            1,
        );
        assert_ne!(min_exp_abs, base);
        let err = ThresholdsConfig::parse_str(&min_exp_abs)
            .expect_err("i64::MIN decimal exponent must be rejected");
        assert!(
            err.to_string().contains("exceeds supported range"),
            "unexpected error for i64::MIN exponent: {err}"
        );

        // Fractional literal whose adjusted exponent reaches i64::MIN.
        let min_exp_rel = base.replacen(
            r#""min_practical_effect_rel": 0.02,"#,
            r#""min_practical_effect_rel": 0.1e-9223372036854775807,"#,
            1,
        );
        assert_ne!(min_exp_rel, base);
        let err_rel = ThresholdsConfig::parse_str(&min_exp_rel)
            .expect_err("adjusted i64::MIN decimal exponent must be rejected");
        assert!(
            err_rel.to_string().contains("exceeds supported range"),
            "unexpected error for adjusted i64::MIN exponent: {err_rel}"
        );

        // Exact inclusive boundary (-1024 accepted, -1025 rejected).
        let boundary_ok = base.replacen(
            r#""min_practical_effect_abs": 5.0,"#,
            r#""min_practical_effect_abs": 1e-1024,"#,
            1,
        );
        assert_ne!(boundary_ok, base);
        ThresholdsConfig::parse_str(&boundary_ok)
            .expect("exponent -1024 should be accepted at inclusive bound");

        let boundary_bad = base.replacen(
            r#""min_practical_effect_abs": 5.0,"#,
            r#""min_practical_effect_abs": 1e-1025,"#,
            1,
        );
        assert_ne!(boundary_bad, base);
        let err_bad = ThresholdsConfig::parse_str(&boundary_bad)
            .expect_err("exponent -1025 must be rejected");
        assert!(
            err_bad.to_string().contains("exceeds supported range"),
            "unexpected error for -1025 exponent: {err_bad}"
        );
    }

    #[test]
    fn multi_suite_thresholds_validates_partitions_per_suite_coverage_and_profiles() {
        // Parse the existing Stage 2 focused thresholds fixture and build a
        // valid multi-suite thresholds document covering pr_smoke (direct+tor),
        // full_adr (direct+tor+dual), and holdout (direct+tor+dual).
        let base_cfg = JsonValue::parse(stage2_focused_thresholds_json()).expect("valid fixture");
        let base_scenarios = base_cfg.as_object().unwrap()["scenarios"]
            .as_object()
            .unwrap();
        let open_direct = base_scenarios["stage1-opening-speed"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["opening_speed"]
            .clone();
        let dur_direct = base_scenarios["stage2-departures"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["durability"]
            .clone();
        let hc_direct = base_scenarios["stage2-departures"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["hosting_cost"]
            .clone();
        let edit_direct = base_scenarios["stage2-edits"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["edit_cost"]
            .clone();

        let make_all4_profile = || {
            let mut m = BTreeMap::new();
            m.insert("opening_speed".to_owned(), open_direct.clone());
            m.insert("durability".to_owned(), dur_direct.clone());
            m.insert("hosting_cost".to_owned(), hc_direct.clone());
            m.insert("edit_cost".to_owned(), edit_direct.clone());
            JsonValue::Object(m)
        };
        let make_open_profile = || {
            let mut m = BTreeMap::new();
            m.insert("opening_speed".to_owned(), open_direct.clone());
            JsonValue::Object(m)
        };
        let make_scenario = |include_dual: bool, all4: bool| {
            let prof = || {
                if all4 {
                    make_all4_profile()
                } else {
                    make_open_profile()
                }
            };
            let mut s = BTreeMap::new();
            s.insert("direct".to_owned(), prof());
            s.insert("tor".to_owned(), prof());
            if include_dual {
                s.insert("dual".to_owned(), prof());
            }
            JsonValue::Object(s)
        };

        let make_multi_doc =
            |suites_map: BTreeMap<String, JsonValue>,
             scenarios_map: BTreeMap<String, JsonValue>| {
                let mut root = base_cfg.as_object().unwrap().clone();
                root.insert("suites".to_owned(), JsonValue::Object(suites_map));
                root.insert("scenarios".to_owned(), JsonValue::Object(scenarios_map));
                JsonValue::Object(root).to_canonical_pretty().unwrap()
            };

        let mut valid_suites = BTreeMap::new();
        valid_suites.insert(
            "pr_smoke".to_owned(),
            JsonValue::Array(vec![
                JsonValue::string("smoke-open"),
                JsonValue::string("smoke-stage2"),
            ]),
        );
        valid_suites.insert(
            "full_adr".to_owned(),
            JsonValue::Array(vec![JsonValue::string("full-main")]),
        );
        valid_suites.insert(
            "holdout".to_owned(),
            JsonValue::Array(vec![JsonValue::string("holdout-main")]),
        );

        let mut valid_scenarios = BTreeMap::new();
        valid_scenarios.insert("smoke-open".to_owned(), make_scenario(false, false));
        valid_scenarios.insert("smoke-stage2".to_owned(), make_scenario(false, true));
        valid_scenarios.insert("full-main".to_owned(), make_scenario(true, true));
        valid_scenarios.insert("holdout-main".to_owned(), make_scenario(true, true));

        let valid_json = make_multi_doc(valid_suites.clone(), valid_scenarios.clone());
        let parsed = ThresholdsConfig::parse_str(&valid_json)
            .expect("valid multi-suite thresholds must parse");
        assert_eq!(
            parsed
                .expected_scenarios_for_suite("pr_smoke")
                .expect("pr_smoke suite"),
            BTreeSet::from(["smoke-open", "smoke-stage2"])
        );
        assert_eq!(
            parsed
                .expected_scenarios_for_suite("full_adr")
                .expect("full_adr suite"),
            BTreeSet::from(["full-main"])
        );
        assert_eq!(
            parsed
                .expected_scenarios_for_suite("holdout")
                .expect("holdout suite"),
            BTreeSet::from(["holdout-main"])
        );

        // 1. Unknown suite key rejected.
        let mut bad_suite_key = valid_suites.clone();
        bad_suite_key.insert(
            "custom".to_owned(),
            JsonValue::Array(vec![JsonValue::string("smoke-open")]),
        );
        let err =
            ThresholdsConfig::parse_str(&make_multi_doc(bad_suite_key, valid_scenarios.clone()))
                .expect_err("unknown suite key must fail");
        assert!(err.to_string().contains("unsupported suite 'custom'"));

        // 2. Empty suites object rejected.
        let err =
            ThresholdsConfig::parse_str(&make_multi_doc(BTreeMap::new(), valid_scenarios.clone()))
                .expect_err("empty suites map must fail");
        assert!(err.to_string().contains("must declare at least one suite"));

        // 3. Duplicate scenario within same suite rejected.
        let mut dup_same = valid_suites.clone();
        dup_same.insert(
            "full_adr".to_owned(),
            JsonValue::Array(vec![
                JsonValue::string("full-main"),
                JsonValue::string("full-main"),
            ]),
        );
        let err = ThresholdsConfig::parse_str(&make_multi_doc(dup_same, valid_scenarios.clone()))
            .expect_err("duplicate scenario inside suite must fail");
        assert!(err.to_string().contains("duplicate scenario 'full-main'"));

        // 4. Duplicate scenario across two suites rejected.
        let mut dup_cross = valid_suites.clone();
        dup_cross.insert(
            "holdout".to_owned(),
            JsonValue::Array(vec![
                JsonValue::string("holdout-main"),
                JsonValue::string("full-main"),
            ]),
        );
        let err = ThresholdsConfig::parse_str(&make_multi_doc(dup_cross, valid_scenarios.clone()))
            .expect_err("scenario assigned to two suites must fail");
        assert!(err.to_string().contains("already assigned to suite"));

        // 5. Unknown scenario referenced in suites rejected.
        let mut unknown_ref = valid_suites.clone();
        unknown_ref.insert(
            "pr_smoke".to_owned(),
            JsonValue::Array(vec![
                JsonValue::string("smoke-open"),
                JsonValue::string("smoke-stage2"),
                JsonValue::string("ghost-scenario"),
            ]),
        );
        let err =
            ThresholdsConfig::parse_str(&make_multi_doc(unknown_ref, valid_scenarios.clone()))
                .expect_err("unknown scenario in suites must fail");
        assert!(
            err.to_string()
                .contains("unknown scenario 'ghost-scenario'")
        );

        // 6. Unassigned scenario in thresholds.scenarios rejected.
        let mut extra_scen = valid_scenarios.clone();
        extra_scen.insert("orphan-scenario".to_owned(), make_scenario(false, true));
        let err = ThresholdsConfig::parse_str(&make_multi_doc(valid_suites.clone(), extra_scen))
            .expect_err("unassigned scenario in thresholds.scenarios must fail");
        assert!(
            err.to_string()
                .contains("orphan-scenario: scenario is not assigned to any suite")
        );

        // 7. Per-suite active dimension coverage enforced independently:
        //    removing edit_cost from holdout fails even though pr_smoke & full_adr cover it.
        let mut missing_dim_scens = valid_scenarios.clone();
        missing_dim_scens.insert("holdout-main".to_owned(), make_scenario(true, false));
        let err =
            ThresholdsConfig::parse_str(&make_multi_doc(valid_suites.clone(), missing_dim_scens))
                .expect_err("holdout missing active Stage 2 dimensions must fail");
        assert!(
            err.to_string()
                .contains("suites.holdout: suite is missing active dimension")
        );

        // 8. full_adr and holdout scenarios must include dual profile.
        let mut missing_dual_full = valid_scenarios.clone();
        missing_dual_full.insert("full-main".to_owned(), make_scenario(false, true));
        let err =
            ThresholdsConfig::parse_str(&make_multi_doc(valid_suites.clone(), missing_dual_full))
                .expect_err("full_adr scenario missing dual profile must fail");
        assert!(
            err.to_string()
                .contains("missing required link profile 'dual' for suite 'full_adr'")
        );

        let mut missing_dual_holdout = valid_scenarios.clone();
        missing_dual_holdout.insert("holdout-main".to_owned(), make_scenario(false, true));
        let err = ThresholdsConfig::parse_str(&make_multi_doc(valid_suites, missing_dual_holdout))
            .expect_err("holdout scenario missing dual profile must fail");
        assert!(
            err.to_string()
                .contains("missing required link profile 'dual' for suite 'holdout'")
        );
    }

    #[test]
    fn multi_suite_compare_scopes_scenarios_by_suite_and_enforces_exact_parity() {
        // Reuse the Stage 2 suite report builder to construct two suites
        // (`pr_smoke` with 2 profiles, `full_adr` with 3 profiles) inside a
        // single thresholds document declaring `"suites"`.
        let seeds_smoke: Vec<u64> = (1000..=1004).collect();
        let raw_report = build_stage2_suite_report_json(
            &seeds_smoke,
            &[200_000_000; 5],
            &[10_000_000_000; 5],
            &[[100, 100]; 5],
            &[[0, 10_000]; 5],
            &[Some(5_000_000_000); 5],
            &[Some(1_000_000_000); 5],
            &[Some(3); 5],
            &[Some(8_000); 5],
            &[Some(2_000_000_000); 5],
            "objects_pre_sharding",
        );
        let parsed_raw = JsonValue::parse(&raw_report).expect("valid synthetic stage2 report");
        let raw_scens = parsed_raw.as_object().unwrap()["scenarios"]
            .as_object()
            .unwrap();
        let open_direct_rep = raw_scens["stage1-opening-speed"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["dimensions"]
            .as_object()
            .unwrap()["opening_speed"]
            .clone();
        let dur_direct_rep = raw_scens["stage2-departures"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["dimensions"]
            .as_object()
            .unwrap()["durability"]
            .clone();
        let hc_direct_rep = raw_scens["stage2-departures"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["dimensions"]
            .as_object()
            .unwrap()["hosting_cost"]
            .clone();
        let edit_direct_rep = raw_scens["stage2-edits"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["dimensions"]
            .as_object()
            .unwrap()["edit_cost"]
            .clone();
        let safety_template = raw_scens["stage1-opening-speed"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["safety_invariants"]
            .clone();
        let fps_template = raw_scens["stage1-opening-speed"].as_object().unwrap()["direct"]
            .as_object()
            .unwrap()["trace_fingerprints"]
            .clone();

        let make_rep_profile = || {
            let nya = || {
                let mut m = BTreeMap::new();
                m.insert("status".to_owned(), JsonValue::string("not_yet_active"));
                JsonValue::Object(m)
            };
            let mut dims = BTreeMap::new();
            dims.insert("attack_survival".to_owned(), nya());
            dims.insert("durability".to_owned(), dur_direct_rep.clone());
            dims.insert("ease_of_use".to_owned(), nya());
            dims.insert("edit_cost".to_owned(), edit_direct_rep.clone());
            dims.insert("fairness".to_owned(), nya());
            dims.insert("hosting_cost".to_owned(), hc_direct_rep.clone());
            dims.insert("opening_speed".to_owned(), open_direct_rep.clone());
            dims.insert("privacy".to_owned(), nya());
            let mut entry = BTreeMap::new();
            entry.insert("dimensions".to_owned(), JsonValue::Object(dims));
            entry.insert("safety_invariants".to_owned(), safety_template.clone());
            entry.insert("trace_fingerprints".to_owned(), fps_template.clone());
            JsonValue::Object(entry)
        };
        let make_rep_suite = |suite_name: &str, scenario_names: &[&str], profiles: &[&str]| {
            let mut scens = BTreeMap::new();
            for &sname in scenario_names {
                let mut pmap = BTreeMap::new();
                for &pname in profiles {
                    pmap.insert(pname.to_owned(), make_rep_profile());
                }
                scens.insert(sname.to_owned(), JsonValue::Object(pmap));
            }
            let mut prov = parsed_raw.as_object().unwrap()["provenance"]
                .as_object()
                .unwrap()
                .clone();
            prov.insert("suite".to_owned(), JsonValue::string(suite_name));
            let mut root = BTreeMap::new();
            root.insert("non_simulated_refs".to_owned(), JsonValue::Array(vec![]));
            root.insert("provenance".to_owned(), JsonValue::Object(prov));
            root.insert("scenarios".to_owned(), JsonValue::Object(scens));
            root.insert(
                "schema_version".to_owned(),
                JsonValue::uint(SCORECARD_SCHEMA_VERSION),
            );
            let txt = JsonValue::Object(root).to_canonical_pretty().unwrap();
            ParsedScorecardReport::parse_str(&txt).expect("synthetic suite report parses")
        };

        // Build matching multi-suite thresholds JSON (`pr_smoke` + `full_adr`).
        let base_cfg = JsonValue::parse(stage2_focused_thresholds_json()).expect("valid fixture");
        let base_scenarios = base_cfg.as_object().unwrap()["scenarios"]
            .as_object()
            .unwrap();
        let make_thr_profile = || {
            let mut m = BTreeMap::new();
            m.insert(
                "opening_speed".to_owned(),
                base_scenarios["stage1-opening-speed"].as_object().unwrap()["direct"]
                    .as_object()
                    .unwrap()["opening_speed"]
                    .clone(),
            );
            m.insert(
                "durability".to_owned(),
                base_scenarios["stage2-departures"].as_object().unwrap()["direct"]
                    .as_object()
                    .unwrap()["durability"]
                    .clone(),
            );
            m.insert(
                "hosting_cost".to_owned(),
                base_scenarios["stage2-departures"].as_object().unwrap()["direct"]
                    .as_object()
                    .unwrap()["hosting_cost"]
                    .clone(),
            );
            m.insert(
                "edit_cost".to_owned(),
                base_scenarios["stage2-edits"].as_object().unwrap()["direct"]
                    .as_object()
                    .unwrap()["edit_cost"]
                    .clone(),
            );
            JsonValue::Object(m)
        };
        let make_thr_scen = |profiles: &[&str]| {
            let mut p = BTreeMap::new();
            for &pname in profiles {
                p.insert(pname.to_owned(), make_thr_profile());
            }
            JsonValue::Object(p)
        };
        let mut suites = BTreeMap::new();
        suites.insert(
            "pr_smoke".to_owned(),
            JsonValue::Array(vec![JsonValue::string("smoke-s")]),
        );
        suites.insert(
            "full_adr".to_owned(),
            JsonValue::Array(vec![JsonValue::string("full-s")]),
        );
        let mut scens = BTreeMap::new();
        scens.insert("smoke-s".to_owned(), make_thr_scen(&["direct", "tor"]));
        scens.insert(
            "full-s".to_owned(),
            make_thr_scen(&["direct", "tor", "dual"]),
        );
        let mut root = base_cfg.as_object().unwrap().clone();
        root.insert("suites".to_owned(), JsonValue::Object(suites));
        root.insert("scenarios".to_owned(), JsonValue::Object(scens));
        let thresholds =
            ThresholdsConfig::parse_str(&JsonValue::Object(root).to_canonical_pretty().unwrap())
                .expect("multi-suite thresholds parse");

        // 1. Comparing pr_smoke evaluates only smoke-s across direct & tor.
        let smoke_rep = make_rep_suite("pr_smoke", &["smoke-s"], &["direct", "tor"]);
        let smoke_cmp = compare_scorecards(
            &smoke_rep,
            &smoke_rep,
            &thresholds,
            CompareOptions::default(),
        )
        .expect("pr_smoke compare must succeed");
        assert!(smoke_cmp.passed);
        assert!(
            smoke_cmp
                .metric_rows
                .iter()
                .all(|r| r.scenario == "smoke-s")
        );
        assert_eq!(smoke_cmp.invariant_checks.len(), 2);

        // 2. Comparing full_adr evaluates only full-s across direct, tor, and dual.
        let full_rep = make_rep_suite("full_adr", &["full-s"], &["direct", "tor", "dual"]);
        let full_cmp =
            compare_scorecards(&full_rep, &full_rep, &thresholds, CompareOptions::default())
                .expect("full_adr compare must succeed");
        assert!(full_cmp.passed);
        assert!(full_cmp.metric_rows.iter().all(|r| r.scenario == "full-s"));
        assert_eq!(full_cmp.invariant_checks.len(), 3);

        // 3. Undeclared suite in candidate is rejected.
        let holdout_rep = make_rep_suite("holdout", &["full-s"], &["direct", "tor", "dual"]);
        let err = compare_scorecards(
            &holdout_rep,
            &holdout_rep,
            &thresholds,
            CompareOptions::default(),
        )
        .expect_err("undeclared suite must be rejected");
        assert!(err.to_string().contains("does not declare suite 'holdout'"));

        // 4. Cross-suite scenario leakage in candidate is rejected.
        let leaked_smoke = make_rep_suite("pr_smoke", &["smoke-s", "full-s"], &["direct", "tor"]);
        let err = compare_scorecards(
            &smoke_rep,
            &leaked_smoke,
            &thresholds,
            CompareOptions::default(),
        )
        .expect_err("scenario from another suite must be rejected");
        assert!(
            err.to_string()
                .contains("does not belong to suite 'pr_smoke'")
        );

        // 5. Missing required dual profile in full_adr candidate is rejected.
        let missing_dual = make_rep_suite("full_adr", &["full-s"], &["direct", "tor"]);
        let err = compare_scorecards(
            &full_rep,
            &missing_dual,
            &thresholds,
            CompareOptions::default(),
        )
        .expect_err("full_adr candidate missing dual profile must be rejected");
        assert!(
            err.to_string()
                .contains("missing required ADR 0008 link profile 'dual'")
        );
    }
}
