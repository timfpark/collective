//! `scorecard/thresholds.json` schema keys, canonical metric specifications,
//! threshold parsing, and per-suite/per-profile coverage validation.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use crate::json::JsonValue;
use crate::scorecard::SCORECARD_SCHEMA_VERSION;

use super::exact::DecimalBound;
use super::json_helpers::{
    optional_bool, optional_finite_f64, optional_non_empty_str,
    optional_non_negative_decimal_bound, optional_str, optional_u64, reject_unknown_keys,
    require_array, require_field, require_finite_f64, require_object, require_str, require_u64,
};
use super::{
    ALL_DIMENSIONS, ALLOWED_PROFILES, ALLOWED_SUITES, CompareError, DEFAULT_BOOTSTRAP_RESAMPLES,
    DEFAULT_BOOTSTRAP_SEED, DimensionRolloutSpec, DimensionStatus, MetricDirection, MetricUnit,
    REQUIRED_PROFILES, REQUIRED_STAGE1_OPENING_SPEED_METRICS, REQUIRED_STAGE2_DURABILITY_METRICS,
    REQUIRED_STAGE2_EDIT_COST_METRICS, REQUIRED_STAGE2_HOSTING_COST_METRICS, RawMetricKind,
    SafetyInvariantThresholds, required_profiles_for_suite,
};

#[derive(Clone, Copy, Debug)]
pub(super) struct KnownMetricSpec {
    pub(super) direction: MetricDirection,
    pub(super) allowed_units: &'static [MetricUnit],
    pub(super) raw_kind: RawMetricKind,
    pub(super) requires_worst_seed_floor: bool,
    pub(super) requires_explicit_unit: bool,
    pub(super) forbids_zero_raw_value: bool,
}

pub(super) fn known_metric_spec(dim_name: &str, metric_name: &str) -> Option<KnownMetricSpec> {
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

pub(super) fn is_stage1_to_2_dimension(dim_name: &str) -> bool {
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
