//! Canonical JSON scorecard report data models and raw per-seed metric parsing.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use crate::json::JsonValue;
use crate::scorecard::{
    MIN_STEADY_STATE_WINDOW_NS, PRE_SHARDING_OBJECTS_UNIT, RatioMetricSummary, RatioPair,
    RatioPairU128, SCORECARD_SCHEMA_VERSION, ScalarU64MetricSummary, WideRatioMetricSummary,
    nanos_to_ms, nanos_to_secs, nearest_rank_index,
};

use super::json_helpers::{
    assert_optional_float_close, is_sha256_hex, optional_bool, optional_bool_array,
    optional_finite_f64, optional_sha256_map, optional_str, optional_u64, parse_u64_pairs,
    parse_u128_pairs, reject_unknown_keys, require_array, require_bool, require_field,
    require_non_empty_str, require_object, require_sha256_hex, require_str, require_u64,
};
use super::report_validators::{
    validate_durability_flags, validate_edit_cost_flags, validate_hosting_cost_consistency,
    validate_traffic_subfields,
};
use super::thresholds::{is_stage1_to_2_dimension, known_metric_spec};
use super::{CompareError, DimensionStatus, MetricDirection, MetricUnit, RawMetricKind};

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
