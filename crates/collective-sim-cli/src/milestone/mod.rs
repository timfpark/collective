//! ADR 0008 milestone snapshot recording (`record`) and deterministic
//! `scorecard/HISTORY.md` progression ledger generation (`history`).
//!
//! Submodules:
//! - `schema`: canonical sorted-key JSON serialization/parsing for milestone
//!   records and forward-compatible threshold loading for `history`.
//! - `record`: `collective-sim-cli record` snapshot creation, raw-summary
//!   validation, safety-invariant checks, and compatible delta calculation.
//! - `history`: `collective-sim-cli history` series segmentation, transition
//!   detection, `markdownlint-cli2`-clean Markdown rendering, and `--check`
//!   drift verification.

mod history;
mod record;
mod schema;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

use sha2::{Digest, Sha256};

use crate::compare::{
    ALL_DIMENSIONS, ALLOWED_PROFILES, DimensionRolloutSpec, DimensionStatus, MetricDirection,
    MetricStatus, MetricUnit,
};

pub use self::history::{HistoryOptions, run_history_command};
pub use self::record::{MetricSelector, RecordOptions, record_milestone};
#[allow(unused_imports)]
pub use self::schema::{HistoryMetricThreshold, HistoryThresholds};

/// Canonical `record_kind` marker identifying a scorecard milestone record.
pub const MILESTONE_RECORD_KIND: &str = "scorecard_milestone";

/// Explicit `record_kind` marker for non-simulated companion reports stored
/// alongside milestone records in `scorecard/records/` (skipped by `history`).
pub const NON_SIMULATED_RECORD_KIND: &str = "non_simulated_report";

/// Current canonical milestone record schema version.
pub const MILESTONE_SCHEMA_VERSION: u64 = 1;

/// Error returned by `collective-sim-cli record` or `collective-sim-cli history`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MilestoneError {
    Io(String),
    InvalidInput(String),
    HistoryDrift(String),
}

impl MilestoneError {
    #[must_use]
    pub fn io(msg: impl Into<String>) -> Self {
        Self::Io(msg.into())
    }

    #[must_use]
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidInput(msg.into())
    }

    #[must_use]
    pub fn drift(msg: impl Into<String>) -> Self {
        Self::HistoryDrift(msg.into())
    }
}

impl fmt::Display for MilestoneError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(msg) | Self::InvalidInput(msg) | Self::HistoryDrift(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for MilestoneError {}

/// Normalize CLI `--suite` names (`smoke`, `full`, `holdout`, or canonical
/// JSON suite names `pr_smoke`, `full_adr`, `holdout`) to the canonical
/// ADR 0008 suite key.
pub fn normalize_suite_name(raw: &str) -> Result<&'static str, MilestoneError> {
    match raw {
        "smoke" | "pr_smoke" => Ok("pr_smoke"),
        "full" | "full_adr" => Ok("full_adr"),
        "holdout" => Ok("holdout"),
        other => Err(MilestoneError::invalid(format!(
            "unsupported suite '{other}' (expected 'smoke', 'full', or 'holdout')"
        ))),
    }
}

/// Canonical suite display order in `scorecard/HISTORY.md`.
#[must_use]
pub fn canonical_suite_order(suite: &str) -> usize {
    match suite {
        "pr_smoke" => 0,
        "full_adr" => 1,
        "holdout" => 2,
        _ => 3,
    }
}

/// Canonical profile display order (`direct`, `tor`, `dual`).
#[must_use]
pub fn canonical_profile_order(profile: &str) -> usize {
    ALLOWED_PROFILES
        .iter()
        .position(|&p| p == profile)
        .unwrap_or(ALLOWED_PROFILES.len())
}

/// Canonical ADR 0008 dimension display order.
#[must_use]
pub fn canonical_dimension_order(dim: &str) -> usize {
    ALL_DIMENSIONS
        .iter()
        .position(|(name, _)| *name == dim)
        .unwrap_or(ALL_DIMENSIONS.len())
}

/// Human-readable short dimension label for Markdown tables.
#[must_use]
pub fn dimension_display_label(dim: &str) -> &'static str {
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

/// Validate a milestone ID (`--id` / `milestone_id`).
pub fn validate_milestone_id(id: &str) -> Result<(), MilestoneError> {
    if id.is_empty() || id.len() > 128 {
        return Err(MilestoneError::invalid(format!(
            "milestone id '{id}' must be 1..=128 characters"
        )));
    }
    if id.starts_with('.') || id.contains("..") {
        return Err(MilestoneError::invalid(format!(
            "milestone id '{id}' must not start with '.' or contain '..'"
        )));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(MilestoneError::invalid(format!(
            "milestone id '{id}' may contain only ASCII letters, digits, '-', '_', and '.'"
        )));
    }
    Ok(())
}

/// Forward-compatible metric unit wrapper preserving exact formatting for all
/// Stage 1–2 [`MetricUnit`] variants while allowing future Stage 3–4 units in
/// milestone records and `HISTORY.md`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MilestoneUnit {
    Known(MetricUnit),
    Other(String),
}

impl MilestoneUnit {
    /// Parse any non-empty unit string into a known [`MetricUnit`] or a
    /// forward-compatible [`MilestoneUnit::Other`].
    pub fn parse_lossless(raw: &str, ctx: &str) -> Result<Self, MilestoneError> {
        if raw.trim().is_empty() {
            return Err(MilestoneError::invalid(format!(
                "{ctx}: unit must not be empty"
            )));
        }
        let known = match raw {
            "ms" => Some(MetricUnit::Milliseconds),
            "s" => Some(MetricUnit::Seconds),
            "rate" => Some(MetricUnit::Rate),
            "ratio" => Some(MetricUnit::Ratio),
            "GB/GB" => Some(MetricUnit::GbPerUsefulGb),
            "GB/GB/day" => Some(MetricUnit::GbPerUsefulGbPerDay),
            "bytes" => Some(MetricUnit::Bytes),
            "objects_pre_sharding" => Some(MetricUnit::ObjectsPreSharding),
            "shards" => Some(MetricUnit::Shards),
            "count" => Some(MetricUnit::Count),
            _ => None,
        };
        Ok(match known {
            Some(u) => Self::Known(u),
            None => Self::Other(raw.to_owned()),
        })
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Known(u) => u.as_str(),
            Self::Other(s) => s.as_str(),
        }
    }

    #[must_use]
    pub fn delta_unit_str(&self) -> &str {
        match self {
            Self::Known(MetricUnit::Rate) => "pp",
            _ => self.as_str(),
        }
    }

    /// Compute the display-scale delta from `previous` to `current` matching
    /// `compare.rs` (`pp` for `rate`, native unit delta otherwise).
    #[must_use]
    pub fn compute_delta(&self, previous: f64, current: f64) -> f64 {
        let diff = match self {
            Self::Known(MetricUnit::Rate) => (current - previous) * 100.0,
            _ => current - previous,
        };
        if diff == 0.0 { 0.0 } else { diff }
    }

    #[must_use]
    pub fn format_value(&self, value: f64) -> String {
        let clean = if value == 0.0 { 0.0 } else { value };
        match self {
            Self::Known(u) => u.format_value(clean),
            Self::Other(raw) => match raw.as_str() {
                "multiplier" => format!("{clean:.3}x"),
                "pp" => format!("{clean:.2} pp"),
                _ => format!("{clean:.3} {raw}"),
            },
        }
    }

    #[must_use]
    pub fn format_delta(&self, delta: f64) -> String {
        let clean = if delta == 0.0 { 0.0 } else { delta };
        match self {
            Self::Known(u) => u.format_delta(clean),
            Self::Other(raw) => match raw.as_str() {
                "multiplier" => format!("{clean:+.3}x"),
                "pp" => format!("{clean:+.2} pp"),
                _ => format!("{clean:+.3} {raw}"),
            },
        }
    }
}

/// Active metric measurement state distinguishing genuinely measured values
/// (including measured `0`) from active unmeasurable and failed runs.
///
/// Inactive metrics live under `status = "not_yet_active"` (or absent
/// scenarios/metrics) and are never encoded as `MeasurementState::Measured`
/// with a synthetic zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MeasurementState {
    Measured,
    Unmeasurable,
    Failed,
}

impl MeasurementState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Measured => "measured",
            Self::Unmeasurable => "unmeasurable",
            Self::Failed => "failed",
        }
    }

    pub fn parse(raw: &str, ctx: &str) -> Result<Self, MilestoneError> {
        match raw {
            "measured" => Ok(Self::Measured),
            "unmeasurable" => Ok(Self::Unmeasurable),
            "failed" => Ok(Self::Failed),
            other => Err(MilestoneError::invalid(format!(
                "{ctx}: invalid measurement_state '{other}' (expected 'measured', 'unmeasurable', or 'failed')"
            ))),
        }
    }
}

/// Kind of recorded delta against `--previous`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeltaKind {
    PairedMedian,
    MedianDiff,
    NotComparable,
}

impl DeltaKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PairedMedian => "paired_median",
            Self::MedianDiff => "median_diff",
            Self::NotComparable => "not_comparable",
        }
    }

    pub fn parse(raw: &str, ctx: &str) -> Result<Self, MilestoneError> {
        match raw {
            "paired_median" => Ok(Self::PairedMedian),
            "median_diff" => Ok(Self::MedianDiff),
            "not_comparable" => Ok(Self::NotComparable),
            other => Err(MilestoneError::invalid(format!(
                "{ctx}: invalid delta kind '{other}' (expected 'paired_median', 'median_diff', or 'not_comparable')"
            ))),
        }
    }
}

/// Recorded comparison delta against `--previous` (or explicit non-comparability
/// reason across series boundaries, activations, or unmeasurable runs).
#[derive(Clone, Debug, PartialEq)]
pub struct DeltaVsPrevious {
    pub comparable: bool,
    pub kind: DeltaKind,
    pub delta_unit: Option<String>,
    pub median_delta: Option<f64>,
    pub ci95_low: Option<f64>,
    pub ci95_high: Option<f64>,
    pub reason: Option<String>,
}

impl DeltaVsPrevious {
    #[must_use]
    pub fn not_comparable(reason: impl Into<String>) -> Self {
        Self {
            comparable: false,
            kind: DeltaKind::NotComparable,
            delta_unit: None,
            median_delta: None,
            ci95_low: None,
            ci95_high: None,
            reason: Some(reason.into()),
        }
    }
}

/// Optional ADR, PR, and amendment references attached to a milestone record.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MilestoneReferences {
    pub adr: Option<String>,
    pub pr: Option<String>,
    pub amendment: Option<String>,
}

/// Provenance recorded in a milestone snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MilestoneProvenance {
    pub simulator_version: String,
    pub suite: String,
    pub scenario_manifest_sha256: String,
    pub scenario_manifests_sha256: BTreeMap<String, String>,
    pub link_profile_sha256: String,
    pub link_profiles_sha256: BTreeMap<String, String>,
    pub seed_set_id: String,
    pub seeds: Vec<u64>,
    pub baseline_sha256: String,
    pub thresholds_sha256: String,
    pub rebaseline_id: Option<String>,
}

/// Per-`(scenario, profile)` zero-tolerance safety invariant summary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MilestoneProfileSafety {
    pub all_passed: bool,
    pub corrupt_accepted_total: u64,
    pub storage_budget_violations_total: u64,
    pub pinned_eviction_total: u64,
    pub duplicate_seed_trace_check_passed: Option<bool>,
}

/// Milestone-wide zero-tolerance safety invariant summary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MilestoneSafetySummary {
    pub all_passed: bool,
    pub profiles: BTreeMap<String, BTreeMap<String, MilestoneProfileSafety>>,
}

/// Persisted measurement for one active metric inside a milestone record.
#[derive(Clone, Debug, PartialEq)]
pub struct MilestoneMetricRecord {
    pub direction: MetricDirection,
    pub unit: MilestoneUnit,
    pub definition_id: String,
    pub rebaseline_id: String,
    pub amendment: Option<String>,
    pub measurement_state: MeasurementState,
    pub median: Option<f64>,
    pub p25: Option<f64>,
    pub p75: Option<f64>,
    pub worst: Option<f64>,
    pub censored: bool,
    pub floor: f64,
    pub worst_seed_floor: Option<f64>,
    pub target: f64,
    pub status: MetricStatus,
    pub delta_vs_previous: Option<DeltaVsPrevious>,
}

/// Persisted dimension block inside a `(scenario, profile)` entry.
#[derive(Clone, Debug, PartialEq)]
pub struct MilestoneDimensionRecord {
    pub status: DimensionStatus,
    pub recovery_completed: Option<bool>,
    pub edit_converged: Option<bool>,
    pub metrics: BTreeMap<String, MilestoneMetricRecord>,
}

/// Persisted `(scenario, profile)` entry inside a milestone record.
#[derive(Clone, Debug, PartialEq)]
pub struct MilestoneProfileRecord {
    pub scenario_manifest_sha256: String,
    pub link_profile_sha256: String,
    pub dimensions: BTreeMap<String, MilestoneDimensionRecord>,
}

/// Complete canonical ADR 0008 milestone record stored under `scorecard/records/`.
#[derive(Clone, Debug, PartialEq)]
pub struct MilestoneRecord {
    pub schema_version: u64,
    pub record_kind: String,
    pub milestone_id: String,
    pub title: String,
    pub active_stage: u64,
    pub previous_milestone_id: Option<String>,
    pub notes: Option<String>,
    pub references: MilestoneReferences,
    pub dimensions: BTreeMap<String, DimensionRolloutSpec>,
    pub provenance: MilestoneProvenance,
    pub safety_invariants: MilestoneSafetySummary,
    pub scenarios: BTreeMap<String, BTreeMap<String, MilestoneProfileRecord>>,
}

/// Exact compatibility key defining a continuous progression series for one
/// `(suite, scenario, profile, dimension, metric)`.
///
/// Any difference in any field starts a new series and forbids deltas or
/// retrospective Floor/Target comparisons across the boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeriesIdentity {
    pub unit: MilestoneUnit,
    pub definition_id: String,
    pub amendment: Option<String>,
    pub rebaseline_id: String,
    pub scenario_manifest_sha256: String,
    pub link_profile_sha256: String,
    pub simulator_version: String,
    pub seed_set_id: String,
    pub seeds: Vec<u64>,
}

/// Classification of a series boundary transition between consecutive active
/// measurements of the same `(suite, scenario, profile, dimension, metric)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransitionKind {
    MetricActivated,
    UnitChanged,
    FormulaAmended,
    RebaselineChanged,
    ProvenanceChanged,
    Reactivated,
}

impl TransitionKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MetricActivated => "ACTIVATED",
            Self::UnitChanged => "UNIT_CHANGED",
            Self::FormulaAmended => "FORMULA_AMENDED",
            Self::RebaselineChanged => "REBASELINE",
            Self::ProvenanceChanged => "PROVENANCE_CHANGED",
            Self::Reactivated => "REACTIVATED",
        }
    }

    #[must_use]
    pub const fn delta_reason(self) -> &'static str {
        match self {
            Self::MetricActivated => "metric_activated",
            Self::UnitChanged => "unit_changed",
            Self::FormulaAmended => "formula_amended",
            Self::RebaselineChanged => "rebaseline_changed",
            Self::ProvenanceChanged => "provenance_changed",
            Self::Reactivated => "metric_reactivated",
        }
    }
}

/// Classified series break with human-readable change details.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeriesBreak {
    pub kind: TransitionKind,
    pub details: String,
}

impl SeriesIdentity {
    /// Build the series identity for an active metric measurement in `record`.
    #[must_use]
    pub fn from_measurement(
        record: &MilestoneRecord,
        profile_entry: &MilestoneProfileRecord,
        metric: &MilestoneMetricRecord,
    ) -> Self {
        Self {
            unit: metric.unit.clone(),
            definition_id: metric.definition_id.clone(),
            amendment: metric.amendment.clone(),
            rebaseline_id: metric.rebaseline_id.clone(),
            scenario_manifest_sha256: profile_entry.scenario_manifest_sha256.clone(),
            link_profile_sha256: profile_entry.link_profile_sha256.clone(),
            simulator_version: record.provenance.simulator_version.clone(),
            seed_set_id: record.provenance.seed_set_id.clone(),
            seeds: record.provenance.seeds.clone(),
        }
    }

    /// Compare `self` (previous series) against `next` (candidate next point).
    /// Returns `None` iff the two measurements belong to the exact same
    /// comparable series; otherwise returns the classified [`SeriesBreak`].
    #[must_use]
    pub fn classify_break(&self, next: &Self) -> Option<SeriesBreak> {
        if self == next {
            return None;
        }

        let mut parts = Vec::new();
        let unit_changed = self.unit != next.unit;
        if unit_changed {
            parts.push(format!(
                "unit `{}` -> `{}`",
                self.unit.as_str(),
                next.unit.as_str()
            ));
        }

        let def_changed = self.definition_id != next.definition_id;
        if def_changed {
            parts.push(format!(
                "definition `{}` -> `{}`",
                self.definition_id, next.definition_id
            ));
        }

        let amend_changed = self.amendment != next.amendment;
        if amend_changed {
            parts.push(format!(
                "amendment {} -> {}",
                fmt_opt_code(self.amendment.as_deref()),
                fmt_opt_code(next.amendment.as_deref())
            ));
        }

        let mut prov_changes = Vec::new();
        if self.scenario_manifest_sha256 != next.scenario_manifest_sha256 {
            prov_changes.push(format!(
                "scenario_manifest `{}` -> `{}`",
                short_sha(&self.scenario_manifest_sha256),
                short_sha(&next.scenario_manifest_sha256)
            ));
        }
        if self.link_profile_sha256 != next.link_profile_sha256 {
            prov_changes.push(format!(
                "link_profile `{}` -> `{}`",
                short_sha(&self.link_profile_sha256),
                short_sha(&next.link_profile_sha256)
            ));
        }
        if self.simulator_version != next.simulator_version {
            prov_changes.push(format!(
                "simulator `{}` -> `{}`",
                self.simulator_version, next.simulator_version
            ));
        }
        if self.seed_set_id != next.seed_set_id {
            prov_changes.push(format!(
                "seed_set `{}` -> `{}`",
                self.seed_set_id, next.seed_set_id
            ));
        }
        if self.seeds != next.seeds {
            prov_changes.push(format!(
                "seeds `n={}` -> `n={}`",
                self.seeds.len(),
                next.seeds.len()
            ));
        }

        let rebaseline_changed = self.rebaseline_id != next.rebaseline_id;
        if rebaseline_changed && prov_changes.is_empty() {
            parts.push(format!(
                "rebaseline `{}` -> `{}`",
                self.rebaseline_id, next.rebaseline_id
            ));
        } else if !prov_changes.is_empty() {
            parts.push(prov_changes.join(", "));
            if rebaseline_changed
                && (!self.rebaseline_id.starts_with("prov:")
                    || !next.rebaseline_id.starts_with("prov:"))
            {
                parts.push(format!(
                    "rebaseline `{}` -> `{}`",
                    self.rebaseline_id, next.rebaseline_id
                ));
            }
        }

        let kind = if unit_changed {
            TransitionKind::UnitChanged
        } else if def_changed || amend_changed {
            TransitionKind::FormulaAmended
        } else if !prov_changes.is_empty() {
            TransitionKind::ProvenanceChanged
        } else {
            TransitionKind::RebaselineChanged
        };

        let details = format!("{}; no delta across boundary", parts.join("; "));
        Some(SeriesBreak { kind, details })
    }
}

/// Canonical default formula/definition identifier for a `(dimension, metric, unit)`
/// when no explicit `--definition-override` or threshold `definition_id` is set.
#[must_use]
pub fn default_definition_id(dimension: &str, metric: &str, unit: &MilestoneUnit) -> String {
    match (dimension, metric) {
        (
            "opening_speed",
            "ttfp_p50_ms"
            | "ttfp_p95_ms"
            | "ttfp_p99_ms"
            | "read_success_rate"
            | "read_bandwidth_amplification",
        ) => format!("opening_speed.{metric}.v1"),
        ("durability", "data_loss_fraction" | "recovery_time_s" | "time_below_k2_s") => {
            format!("durability.{metric}.full_copy.v1")
        }
        (
            "hosting_cost",
            "storage_gb_per_useful_gb"
            | "traffic_gb_per_useful_gb"
            | "traffic_gb_per_useful_gb_per_day",
        ) => format!("hosting_cost.{metric}.v1"),
        ("edit_cost", "shards_changed_per_edit_p50" | "shards_changed_per_edit_p95") => {
            format!("edit_cost.{metric}.{}.v1", unit.as_str())
        }
        (
            "edit_cost",
            "bytes_sent_per_edit_p50"
            | "bytes_sent_per_edit_p95"
            | "edit_propagation_time_p50_s"
            | "edit_propagation_time_p95_s",
        ) => format!("edit_cost.{metric}.v1"),
        _ => format!("{dimension}.{metric}.{}.v1", unit.as_str()),
    }
}

/// Derive a deterministic provenance-anchored `rebaseline_id` (`"prov:<16-hex>"`)
/// for a `(scenario, profile)` measurement when no explicit `--rebaseline-id`
/// override was provided.
#[must_use]
pub fn derive_default_rebaseline_id(
    simulator_version: &str,
    scenario_manifest_sha256: &str,
    link_profile_sha256: &str,
    seed_set_id: &str,
    seeds: &[u64],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"collective-sim-cli:milestone-rebaseline:v1\0");
    hasher.update(simulator_version.as_bytes());
    hasher.update(b"\0");
    hasher.update(scenario_manifest_sha256.as_bytes());
    hasher.update(b"\0");
    hasher.update(link_profile_sha256.as_bytes());
    hasher.update(b"\0");
    hasher.update(seed_set_id.as_bytes());
    hasher.update(b"\0");
    hasher.update((seeds.len() as u64).to_le_bytes());
    for &seed in seeds {
        hasher.update(seed.to_le_bytes());
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(21);
    hex.push_str("prov:");
    for b in &digest[..8] {
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

/// Compute lowercase hex SHA-256 over arbitrary bytes.
#[must_use]
pub fn sha256_hex_bytes(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Short 12-character display prefix of a hex SHA-256 digest.
#[must_use]
pub fn short_sha(sha: &str) -> &str {
    if sha.len() > 12 { &sha[..12] } else { sha }
}

fn fmt_opt_code(val: Option<&str>) -> String {
    match val {
        Some(v) => format!("`{v}`"),
        None => "`none`".to_owned(),
    }
}
