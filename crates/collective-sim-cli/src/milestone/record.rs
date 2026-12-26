//! Implementation of `collective-sim-cli record`: validates a baseline
//! scorecard against `thresholds.json`, persists exact raw-recomputed
//! summaries, units, formula/re-baseline identities, amendment references,
//! safety invariants, and compatible deltas against an optional `--previous`
//! milestone record or raw baseline.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use collective_runtime::{ChaCha20Rng, DeterministicRng};
use sha2::{Digest, Sha256};

use crate::compare::{
    ALL_DIMENSIONS, ALLOWED_PROFILES, DimensionStatus, MetricDirection, MetricStatus,
    MetricThreshold, MetricUnit, PairedDeltaSummary, ParsedDimension, ParsedMetricData,
    ParsedProfileEntry, ParsedScorecardReport, RawMetricKind, SafetyInvariantThresholds,
    ThresholdsConfig,
};
use crate::json::JsonValue;
use crate::scorecard::nearest_rank_index;

use super::{
    DeltaKind, DeltaVsPrevious, MILESTONE_RECORD_KIND, MILESTONE_SCHEMA_VERSION, MeasurementState,
    MilestoneDimensionRecord, MilestoneError, MilestoneMetricRecord, MilestoneProfileRecord,
    MilestoneProfileSafety, MilestoneProvenance, MilestoneRecord, MilestoneReferences,
    MilestoneSafetySummary, MilestoneUnit, SeriesIdentity, default_definition_id,
    derive_default_rebaseline_id, normalize_suite_name, sha256_hex_bytes, validate_milestone_id,
};

/// Selector matching either an entire dimension (`durability`) or one metric
/// (`durability.data_loss_fraction`) for `--definition-override` and
/// `--amendment`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum MetricSelector {
    Dimension(String),
    DimensionMetric(String, String),
}

impl std::fmt::Display for MetricSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dimension(d) => f.write_str(d),
            Self::DimensionMetric(d, m) => write!(f, "{d}.{m}"),
        }
    }
}

impl MetricSelector {
    /// Parse `<dimension>` or `<dimension>.<metric>`.
    pub fn parse(raw: &str) -> Result<Self, MilestoneError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(MilestoneError::invalid("metric selector must not be empty"));
        }
        if let Some((dim, metric)) = trimmed.split_once('.') {
            if !ALL_DIMENSIONS.iter().any(|(d, _)| *d == dim) {
                return Err(MilestoneError::invalid(format!(
                    "unknown dimension '{dim}' in selector '{trimmed}'"
                )));
            }
            if metric.is_empty() || metric.contains('.') || metric.trim() != metric {
                return Err(MilestoneError::invalid(format!(
                    "invalid metric name '{metric}' in selector '{trimmed}'"
                )));
            }
            Ok(Self::DimensionMetric(dim.to_owned(), metric.to_owned()))
        } else {
            if !ALL_DIMENSIONS.iter().any(|(d, _)| *d == trimmed) {
                return Err(MilestoneError::invalid(format!(
                    "unknown dimension '{trimmed}' in selector '{trimmed}'"
                )));
            }
            Ok(Self::Dimension(trimmed.to_owned()))
        }
    }

    fn matches(&self, dim: &str, metric: &str) -> bool {
        match self {
            Self::Dimension(d) => d == dim,
            Self::DimensionMetric(d, m) => d == dim && m == metric,
        }
    }
}

/// Inputs for `collective-sim-cli record`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordOptions {
    pub id: String,
    pub title: String,
    pub suite: String,
    pub baseline: PathBuf,
    pub previous: Option<PathBuf>,
    pub thresholds: PathBuf,
    pub out: PathBuf,
    pub adr: Option<String>,
    pub pr: Option<String>,
    pub rebaseline_id: Option<String>,
    pub definition_overrides: BTreeMap<MetricSelector, String>,
    pub amendment_overrides: BTreeMap<MetricSelector, String>,
    pub milestone_amendment: Option<String>,
    pub notes: Option<String>,
}

/// Concise terminal summary returned by [`record_milestone`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordSummary {
    pub milestone_id: String,
    pub suite: String,
    pub active_stage: u64,
    pub scenarios_recorded: usize,
    pub active_metrics_recorded: usize,
    pub safety_all_passed: bool,
    pub target_met_count: usize,
    pub pass_count: usize,
    pub floor_fail_count: usize,
    pub out_path: PathBuf,
}

enum PreviousSource {
    Milestone(Box<MilestoneRecord>),
    RawBaseline {
        label: String,
        report: Box<ParsedScorecardReport>,
    },
}

/// Record a canonical sorted-key JSON milestone snapshot from `--baseline`
/// and `--thresholds` (with optional `--previous` deltas) and write it to
/// `options.out`.
///
/// `--definition-override` and `--amendment` prefer a `dimension.metric`
/// selector over a `dimension` selector. An unscoped amendment is the CLI
/// fallback. CLI values (including `--rebaseline-id`) take precedence over
/// threshold metadata, then canonical defaults. Unmatched selectors are errors.
///
/// A previous milestone supplies a difference of medians (`median_diff`).
/// A raw baseline supplies per-seed pairs for a `paired_median` and bootstrap
/// interval. Activation, incompatible series identities, and failed or
/// unmeasurable measurements produce a `not_comparable` reason instead.
/// Success means the snapshot was written, not that every floor passed.
pub fn record_milestone(options: &RecordOptions) -> Result<RecordSummary, MilestoneError> {
    validate_milestone_id(&options.id)?;
    if options.title.trim().is_empty() {
        return Err(MilestoneError::invalid("--title must not be empty"));
    }
    let expected_suite = normalize_suite_name(&options.suite)?;

    let baseline_bytes = fs::read(&options.baseline).map_err(|err| {
        MilestoneError::io(format!(
            "failed to read baseline '{}': {err}",
            options.baseline.display()
        ))
    })?;
    let baseline_text = std::str::from_utf8(&baseline_bytes).map_err(|err| {
        MilestoneError::invalid(format!(
            "baseline '{}' is not valid UTF-8: {err}",
            options.baseline.display()
        ))
    })?;
    let baseline_sha256 = sha256_hex_bytes(&baseline_bytes);
    let baseline = ParsedScorecardReport::parse_str(baseline_text).map_err(|err| {
        MilestoneError::invalid(format!(
            "invalid baseline '{}': {err}",
            options.baseline.display()
        ))
    })?;

    if baseline.provenance.suite != expected_suite {
        return Err(MilestoneError::invalid(format!(
            "--suite '{}' (canonical '{expected_suite}') does not match baseline provenance.suite '{}'",
            options.suite, baseline.provenance.suite
        )));
    }

    let thresholds_bytes = fs::read(&options.thresholds).map_err(|err| {
        MilestoneError::io(format!(
            "failed to read thresholds '{}': {err}",
            options.thresholds.display()
        ))
    })?;
    let thresholds_text = std::str::from_utf8(&thresholds_bytes).map_err(|err| {
        MilestoneError::invalid(format!(
            "thresholds '{}' is not valid UTF-8: {err}",
            options.thresholds.display()
        ))
    })?;
    let thresholds_sha256 = sha256_hex_bytes(&thresholds_bytes);
    let thresholds = ThresholdsConfig::parse_str(thresholds_text).map_err(|err| {
        MilestoneError::invalid(format!(
            "invalid thresholds '{}': {err}",
            options.thresholds.display()
        ))
    })?;

    let previous = match &options.previous {
        Some(path) => Some(load_previous_source(path, expected_suite)?),
        None => None,
    };

    let record = build_milestone_record(
        options,
        expected_suite,
        &baseline,
        &baseline_sha256,
        &thresholds,
        &thresholds_sha256,
        previous.as_ref(),
    )?;

    let canonical = record.to_canonical_json()?;
    fs::write(&options.out, canonical.as_bytes()).map_err(|err| {
        MilestoneError::io(format!(
            "failed to write milestone record '{}': {err}",
            options.out.display()
        ))
    })?;

    let mut active_metrics_recorded = 0usize;
    let mut target_met_count = 0usize;
    let mut pass_count = 0usize;
    let mut floor_fail_count = 0usize;
    for profiles in record.scenarios.values() {
        for profile_rec in profiles.values() {
            for dim_rec in profile_rec.dimensions.values() {
                if dim_rec.status == DimensionStatus::Active {
                    for m in dim_rec.metrics.values() {
                        active_metrics_recorded += 1;
                        match m.status {
                            MetricStatus::TargetMet => target_met_count += 1,
                            MetricStatus::Pass => pass_count += 1,
                            MetricStatus::FloorFail | MetricStatus::InvariantFail => {
                                floor_fail_count += 1;
                            }
                            MetricStatus::NotYetActive => {}
                        }
                    }
                }
            }
        }
    }

    Ok(RecordSummary {
        milestone_id: record.milestone_id,
        suite: record.provenance.suite,
        active_stage: record.active_stage,
        scenarios_recorded: record.scenarios.len(),
        active_metrics_recorded,
        safety_all_passed: record.safety_invariants.all_passed,
        target_met_count,
        pass_count,
        floor_fail_count,
        out_path: options.out.clone(),
    })
}

fn load_previous_source(
    path: &Path,
    expected_suite: &str,
) -> Result<PreviousSource, MilestoneError> {
    let bytes = fs::read(path).map_err(|err| {
        MilestoneError::io(format!(
            "failed to read --previous '{}': {err}",
            path.display()
        ))
    })?;
    let text = std::str::from_utf8(&bytes).map_err(|err| {
        MilestoneError::invalid(format!(
            "--previous '{}' is not valid UTF-8: {err}",
            path.display()
        ))
    })?;
    let root = JsonValue::parse(text).map_err(|err| {
        MilestoneError::invalid(format!(
            "invalid JSON in --previous '{}': {err}",
            path.display()
        ))
    })?;
    let is_milestone = root
        .as_object()
        .and_then(|o| o.get("record_kind"))
        .and_then(JsonValue::as_str)
        == Some(MILESTONE_RECORD_KIND);

    if is_milestone {
        let rec = MilestoneRecord::from_json(&root).map_err(|err| {
            MilestoneError::invalid(format!(
                "invalid --previous milestone record '{}': {err}",
                path.display()
            ))
        })?;
        if rec.provenance.suite != expected_suite {
            return Err(MilestoneError::invalid(format!(
                "--previous milestone '{}' has suite '{}', which does not match --suite '{expected_suite}'",
                rec.milestone_id, rec.provenance.suite
            )));
        }
        Ok(PreviousSource::Milestone(Box::new(rec)))
    } else {
        let report = ParsedScorecardReport::parse_str(text).map_err(|err| {
            MilestoneError::invalid(format!(
                "invalid --previous baseline scorecard '{}': {err}",
                path.display()
            ))
        })?;
        if report.provenance.suite != expected_suite {
            return Err(MilestoneError::invalid(format!(
                "--previous baseline '{}' has suite '{}', which does not match --suite '{expected_suite}'",
                path.display(),
                report.provenance.suite
            )));
        }
        let sha = sha256_hex_bytes(&bytes);
        let label = format!("baseline:{sha}");
        Ok(PreviousSource::RawBaseline {
            label,
            report: Box::new(report),
        })
    }
}

fn build_milestone_record(
    options: &RecordOptions,
    suite: &str,
    baseline: &ParsedScorecardReport,
    baseline_sha256: &str,
    thresholds: &ThresholdsConfig,
    thresholds_sha256: &str,
    previous: Option<&PreviousSource>,
) -> Result<MilestoneRecord, MilestoneError> {
    let expected_scenarios = thresholds
        .expected_scenarios_for_suite(suite)
        .map_err(|err| MilestoneError::invalid(err.to_string()))?;

    validate_baseline_coverage(baseline, thresholds, &expected_scenarios)?;

    let mut matched_def_selectors: BTreeSet<MetricSelector> = BTreeSet::new();
    let mut matched_amend_selectors: BTreeSet<MetricSelector> = BTreeSet::new();

    let mut scenario_manifests_sha256 = BTreeMap::new();
    let mut link_profiles_sha256 = BTreeMap::new();
    let mut safety_profiles = BTreeMap::new();
    let mut safety_all_passed = true;
    let mut scenarios_out = BTreeMap::new();

    let previous_milestone_id = previous.map(|p| match p {
        PreviousSource::Milestone(m) => m.milestone_id.clone(),
        PreviousSource::RawBaseline { label, .. } => label.clone(),
    });

    for &scenario_name in &expected_scenarios {
        let threshold_profiles = &thresholds.scenarios[scenario_name];
        let base_profiles = baseline.scenarios.get(scenario_name).ok_or_else(|| {
            MilestoneError::invalid(format!(
                "baseline scorecard is missing scenario '{scenario_name}' declared in thresholds"
            ))
        })?;

        let scenario_sha = baseline
            .provenance
            .scenario_manifests_sha256
            .as_ref()
            .and_then(|m| m.get(scenario_name))
            .cloned()
            .unwrap_or_else(|| baseline.provenance.scenario_manifest_sha256.clone());
        scenario_manifests_sha256.insert(scenario_name.to_owned(), scenario_sha.clone());

        let mut profile_safety_map = BTreeMap::new();
        let mut profile_records = BTreeMap::new();

        for (profile_name, threshold_dims) in threshold_profiles {
            let base_entry = base_profiles.get(profile_name).ok_or_else(|| {
                MilestoneError::invalid(format!(
                    "baseline scenario '{scenario_name}' is missing profile '{profile_name}' declared in thresholds"
                ))
            })?;

            let profile_sha = baseline
                .provenance
                .link_profiles_sha256
                .as_ref()
                .and_then(|m| m.get(profile_name))
                .cloned()
                .unwrap_or_else(|| baseline.provenance.link_profile_sha256.clone());
            link_profiles_sha256.insert(profile_name.clone(), profile_sha.clone());

            let prof_safety = evaluate_profile_safety(
                base_entry,
                &baseline.provenance.seeds,
                thresholds.safety_invariants,
            );
            if !prof_safety.all_passed {
                safety_all_passed = false;
            }
            profile_safety_map.insert(profile_name.clone(), prof_safety);

            let profile_default_rebaseline_id = derive_default_rebaseline_id(
                &baseline.provenance.simulator_version,
                &scenario_sha,
                &profile_sha,
                &baseline.provenance.seed_set_id,
                &baseline.provenance.seeds,
            );

            let mut dimensions_out = BTreeMap::new();
            for (dim_name, _) in ALL_DIMENSIONS {
                let base_dim = base_entry.dimensions.get(dim_name).ok_or_else(|| {
                    MilestoneError::invalid(format!(
                        "baseline '{scenario_name}/{profile_name}' is missing canonical dimension '{dim_name}'"
                    ))
                })?;

                if let Some(threshold_metrics) = threshold_dims.get(dim_name) {
                    if base_dim.status != DimensionStatus::Active {
                        return Err(MilestoneError::invalid(format!(
                            "baseline '{scenario_name}/{profile_name}' dimension '{dim_name}' must be 'active' (required by thresholds)"
                        )));
                    }

                    for extra in base_dim.metrics.keys() {
                        if !threshold_metrics.contains_key(extra) {
                            return Err(MilestoneError::invalid(format!(
                                "thresholds '{scenario_name}/{profile_name}/{dim_name}' is missing active metric '{extra}' present in baseline"
                            )));
                        }
                    }

                    let mut metrics_out = BTreeMap::new();
                    for (metric_name, threshold) in threshold_metrics {
                        let base_metric = base_dim.metrics.get(metric_name).ok_or_else(|| {
                            MilestoneError::invalid(format!(
                                "baseline '{scenario_name}/{profile_name}/{dim_name}' is missing metric '{metric_name}'"
                            ))
                        })?;

                        if let Some(declared) = base_metric.unit
                            && declared != threshold.unit
                        {
                            return Err(MilestoneError::invalid(format!(
                                "'{scenario_name}/{profile_name}/{dim_name}.{metric_name}': baseline unit '{}' disagrees with threshold unit '{}'",
                                declared.as_str(),
                                threshold.unit.as_str()
                            )));
                        }

                        let unit = MilestoneUnit::Known(base_metric.unit.unwrap_or(threshold.unit));
                        let definition_id = resolve_override(
                            &options.definition_overrides,
                            dim_name,
                            metric_name,
                            &mut matched_def_selectors,
                        )
                        .or_else(|| threshold.definition_id.clone())
                        .unwrap_or_else(|| default_definition_id(dim_name, metric_name, &unit));

                        let amendment = resolve_override(
                            &options.amendment_overrides,
                            dim_name,
                            metric_name,
                            &mut matched_amend_selectors,
                        )
                        .or_else(|| options.milestone_amendment.clone())
                        .or_else(|| threshold.amendment.clone());

                        let metric_rebaseline_id = options
                            .rebaseline_id
                            .clone()
                            .or_else(|| threshold.rebaseline_id.clone())
                            .unwrap_or_else(|| profile_default_rebaseline_id.clone());

                        let (measurement_state, status) = evaluate_metric_state_and_status(
                            dim_name,
                            metric_name,
                            base_dim,
                            base_metric,
                            threshold,
                        );

                        let curr_identity = SeriesIdentity {
                            unit: unit.clone(),
                            definition_id: definition_id.clone(),
                            amendment: amendment.clone(),
                            rebaseline_id: metric_rebaseline_id.clone(),
                            scenario_manifest_sha256: scenario_sha.clone(),
                            link_profile_sha256: profile_sha.clone(),
                            simulator_version: baseline.provenance.simulator_version.clone(),
                            seed_set_id: baseline.provenance.seed_set_id.clone(),
                            seeds: baseline.provenance.seeds.clone(),
                        };

                        let delta_vs_previous = previous.map(|prev| {
                            compute_delta_against_previous(
                                prev,
                                scenario_name,
                                profile_name,
                                dim_name,
                                metric_name,
                                base_metric,
                                measurement_state,
                                &curr_identity,
                                thresholds.bootstrap_resamples,
                                thresholds.bootstrap_seed,
                            )
                        });

                        metrics_out.insert(
                            metric_name.clone(),
                            MilestoneMetricRecord {
                                direction: threshold.direction,
                                unit,
                                definition_id,
                                rebaseline_id: metric_rebaseline_id,
                                amendment,
                                measurement_state,
                                median: base_metric.median,
                                p25: base_metric.p25,
                                p75: base_metric.p75,
                                worst: base_metric.worst,
                                censored: base_metric.censored,
                                floor: threshold.floor,
                                worst_seed_floor: threshold.worst_seed_floor,
                                target: threshold.target,
                                status,
                                delta_vs_previous,
                            },
                        );
                    }

                    dimensions_out.insert(
                        dim_name.to_owned(),
                        MilestoneDimensionRecord {
                            status: DimensionStatus::Active,
                            recovery_completed: base_dim.recovery_completed,
                            edit_converged: base_dim.edit_converged,
                            metrics: metrics_out,
                        },
                    );
                } else {
                    if base_dim.status != DimensionStatus::NotYetActive {
                        return Err(MilestoneError::invalid(format!(
                            "thresholds '{scenario_name}/{profile_name}' is missing active dimension '{dim_name}' present in baseline"
                        )));
                    }
                    dimensions_out.insert(
                        dim_name.to_owned(),
                        MilestoneDimensionRecord {
                            status: DimensionStatus::NotYetActive,
                            recovery_completed: None,
                            edit_converged: None,
                            metrics: BTreeMap::new(),
                        },
                    );
                }
            }

            profile_records.insert(
                profile_name.clone(),
                MilestoneProfileRecord {
                    scenario_manifest_sha256: scenario_sha.clone(),
                    link_profile_sha256: profile_sha,
                    dimensions: dimensions_out,
                },
            );
        }

        safety_profiles.insert(scenario_name.to_owned(), profile_safety_map);
        scenarios_out.insert(scenario_name.to_owned(), profile_records);
    }

    for sel in options.definition_overrides.keys() {
        if !matched_def_selectors.contains(sel) {
            return Err(MilestoneError::invalid(format!(
                "--definition-override selector '{sel}' did not match any active metric in baseline"
            )));
        }
    }
    for sel in options.amendment_overrides.keys() {
        if !matched_amend_selectors.contains(sel) {
            return Err(MilestoneError::invalid(format!(
                "--amendment selector '{sel}' did not match any active metric in baseline"
            )));
        }
    }

    // Aggregate milestone-level amendment reference from explicit global flag
    // or unique scoped amendment override(s).
    let aggregate_amendment = options.milestone_amendment.clone().or_else(|| {
        let distinct: BTreeSet<&str> = options
            .amendment_overrides
            .values()
            .map(String::as_str)
            .collect();
        if distinct.is_empty() {
            None
        } else {
            Some(distinct.into_iter().collect::<Vec<_>>().join(", "))
        }
    });

    Ok(MilestoneRecord {
        schema_version: MILESTONE_SCHEMA_VERSION,
        record_kind: MILESTONE_RECORD_KIND.to_owned(),
        milestone_id: options.id.clone(),
        title: options.title.clone(),
        active_stage: thresholds.active_stage,
        previous_milestone_id,
        notes: options.notes.clone(),
        references: MilestoneReferences {
            adr: options.adr.clone(),
            pr: options.pr.clone(),
            amendment: aggregate_amendment,
        },
        dimensions: thresholds.dimensions.clone(),
        provenance: MilestoneProvenance {
            simulator_version: baseline.provenance.simulator_version.clone(),
            suite: baseline.provenance.suite.clone(),
            scenario_manifest_sha256: baseline.provenance.scenario_manifest_sha256.clone(),
            scenario_manifests_sha256,
            link_profile_sha256: baseline.provenance.link_profile_sha256.clone(),
            link_profiles_sha256,
            seed_set_id: baseline.provenance.seed_set_id.clone(),
            seeds: baseline.provenance.seeds.clone(),
            baseline_sha256: baseline_sha256.to_owned(),
            thresholds_sha256: thresholds_sha256.to_owned(),
            rebaseline_id: options.rebaseline_id.clone(),
        },
        safety_invariants: MilestoneSafetySummary {
            all_passed: safety_all_passed,
            profiles: safety_profiles,
        },
        scenarios: scenarios_out,
    })
}

fn validate_baseline_coverage(
    baseline: &ParsedScorecardReport,
    thresholds: &ThresholdsConfig,
    expected_scenarios: &BTreeSet<&str>,
) -> Result<(), MilestoneError> {
    if baseline.scenarios.is_empty() {
        return Err(MilestoneError::invalid(
            "baseline scorecard contains no scenarios",
        ));
    }
    for scenario_name in baseline.scenarios.keys() {
        if !expected_scenarios.contains(scenario_name.as_str()) {
            return Err(MilestoneError::invalid(format!(
                "baseline scenario '{scenario_name}' does not belong to suite '{}' declared in thresholds",
                baseline.provenance.suite
            )));
        }
    }
    for &scenario_name in expected_scenarios {
        let Some(base_profiles) = baseline.scenarios.get(scenario_name) else {
            return Err(MilestoneError::invalid(format!(
                "baseline scorecard is missing scenario '{scenario_name}' declared in thresholds"
            )));
        };
        let threshold_profiles = &thresholds.scenarios[scenario_name];
        for profile_name in base_profiles.keys() {
            if !ALLOWED_PROFILES.contains(&profile_name.as_str()) {
                return Err(MilestoneError::invalid(format!(
                    "baseline scenario '{scenario_name}' has unsupported profile '{profile_name}'"
                )));
            }
            if !threshold_profiles.contains_key(profile_name) {
                return Err(MilestoneError::invalid(format!(
                    "thresholds scenario '{scenario_name}' is missing profile '{profile_name}' present in baseline"
                )));
            }
        }
        for profile_name in threshold_profiles.keys() {
            if !base_profiles.contains_key(profile_name) {
                return Err(MilestoneError::invalid(format!(
                    "baseline scenario '{scenario_name}' is missing profile '{profile_name}' declared in thresholds"
                )));
            }
        }
    }
    Ok(())
}

fn evaluate_profile_safety(
    entry: &ParsedProfileEntry,
    seeds: &[u64],
    rules: SafetyInvariantThresholds,
) -> MilestoneProfileSafety {
    let safety = &entry.safety_invariants;
    let corrupt_total = safety.corrupt_accepted_count.effective_total();
    let corrupt_max = safety.corrupt_accepted_count.effective_max();
    let budget_total = safety.storage_budget_violations.effective_total();
    let budget_max = safety.storage_budget_violations.effective_max();
    let pin_total = safety.pinned_eviction_count.effective_total();
    let pin_max = safety.pinned_eviction_count.effective_max();

    let dup_passed = safety.duplicate_seed_trace_check.as_ref().map(|chk| {
        chk.all_passed
            && chk.per_seed.len() == seeds.len()
            && seeds.iter().all(|s| chk.per_seed.get(s) == Some(&true))
    });

    let all_passed = safety.all_passed
        && corrupt_total == 0
        && corrupt_max <= rules.corrupt_accepted_count_max
        && budget_total == 0
        && budget_max <= rules.storage_budget_violations_max
        && pin_total == 0
        && pin_max <= rules.pinned_eviction_count_max
        && (!rules.require_trace_determinism || dup_passed == Some(true));

    MilestoneProfileSafety {
        all_passed,
        corrupt_accepted_total: corrupt_total,
        storage_budget_violations_total: budget_total,
        pinned_eviction_total: pin_total,
        duplicate_seed_trace_check_passed: dup_passed,
    }
}

fn evaluate_metric_state_and_status(
    dim_name: &str,
    metric_name: &str,
    dim: &ParsedDimension,
    metric: &ParsedMetricData,
    threshold: &MetricThreshold,
) -> (MeasurementState, MetricStatus) {
    let null_seed_count = metric.per_seed.iter().filter(|v| v.is_none()).count();
    let recovery_failed = dim_name == "durability"
        && metric_name == "recovery_time_s"
        && dim.recovery_completed == Some(false);
    let edit_failed = dim_name == "edit_cost" && dim.edit_converged == Some(false);

    let state = if metric.unmeasurable || metric.median.is_none() {
        MeasurementState::Unmeasurable
    } else if recovery_failed || edit_failed || null_seed_count > 0 {
        MeasurementState::Failed
    } else {
        MeasurementState::Measured
    };

    let mut floor_failed = false;
    match metric.median {
        None => {
            floor_failed = true;
        }
        Some(med) => {
            if !threshold.direction.meets_threshold(med, threshold.floor) {
                floor_failed = true;
            }
            if null_seed_count > 0 && threshold.worst_seed_floor.is_none() {
                floor_failed = true;
            }
        }
    }
    if recovery_failed || edit_failed {
        floor_failed = true;
    }
    if let Some(ws_floor) = threshold.worst_seed_floor {
        match metric.worst {
            None => floor_failed = true,
            Some(worst) if !threshold.direction.meets_threshold(worst, ws_floor) => {
                floor_failed = true;
            }
            Some(_) => {}
        }
    }

    let status = if floor_failed {
        MetricStatus::FloorFail
    } else if !metric.censored
        && metric
            .median
            .is_some_and(|m| threshold.direction.meets_threshold(m, threshold.target))
    {
        MetricStatus::TargetMet
    } else {
        MetricStatus::Pass
    };

    (state, status)
}

fn resolve_override(
    overrides: &BTreeMap<MetricSelector, String>,
    dim_name: &str,
    metric_name: &str,
    matched: &mut BTreeSet<MetricSelector>,
) -> Option<String> {
    let exact = MetricSelector::DimensionMetric(dim_name.to_owned(), metric_name.to_owned());
    if let Some(val) = overrides.get(&exact) {
        matched.insert(exact);
        return Some(val.clone());
    }
    let broad = MetricSelector::Dimension(dim_name.to_owned());
    if let Some(val) = overrides.get(&broad) {
        matched.insert(broad);
        return Some(val.clone());
    }
    for sel in overrides.keys() {
        if sel.matches(dim_name, metric_name) {
            matched.insert(sel.clone());
            return overrides.get(sel).cloned();
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn compute_delta_against_previous(
    previous: &PreviousSource,
    scenario: &str,
    profile: &str,
    dim_name: &str,
    metric_name: &str,
    curr_metric: &ParsedMetricData,
    curr_state: MeasurementState,
    curr_identity: &SeriesIdentity,
    bootstrap_resamples: usize,
    bootstrap_seed: u64,
) -> DeltaVsPrevious {
    match previous {
        PreviousSource::Milestone(prev_rec) => {
            let Some(prev_prof) = prev_rec
                .scenarios
                .get(scenario)
                .and_then(|ps| ps.get(profile))
            else {
                return DeltaVsPrevious::not_comparable("metric_activated");
            };
            let Some(prev_dim) = prev_prof
                .dimensions
                .get(dim_name)
                .filter(|d| d.status == DimensionStatus::Active)
            else {
                return DeltaVsPrevious::not_comparable("metric_activated");
            };
            let Some(prev_metric) = prev_dim.metrics.get(metric_name) else {
                return DeltaVsPrevious::not_comparable("metric_activated");
            };

            let prev_identity = SeriesIdentity::from_measurement(prev_rec, prev_prof, prev_metric);
            if let Some(brk) = prev_identity.classify_break(curr_identity) {
                return DeltaVsPrevious::not_comparable(brk.kind.delta_reason());
            }

            if curr_state != MeasurementState::Measured
                || prev_metric.measurement_state != MeasurementState::Measured
            {
                let reason = if curr_state == MeasurementState::Unmeasurable
                    || prev_metric.measurement_state == MeasurementState::Unmeasurable
                {
                    "unmeasurable"
                } else {
                    "failed_measurement"
                };
                return DeltaVsPrevious::not_comparable(reason);
            }

            let (Some(prev_med), Some(curr_med)) = (prev_metric.median, curr_metric.median) else {
                return DeltaVsPrevious::not_comparable("unmeasurable");
            };

            let delta = curr_identity.unit.compute_delta(prev_med, curr_med);
            DeltaVsPrevious {
                comparable: true,
                kind: DeltaKind::MedianDiff,
                delta_unit: Some(curr_identity.unit.delta_unit_str().to_owned()),
                median_delta: Some(delta),
                ci95_low: None,
                ci95_high: None,
                reason: None,
            }
        }
        PreviousSource::RawBaseline {
            report: prev_rep, ..
        } => {
            let Some(prev_prof) = prev_rep
                .scenarios
                .get(scenario)
                .and_then(|ps| ps.get(profile))
            else {
                return DeltaVsPrevious::not_comparable("metric_activated");
            };
            let Some(prev_dim) = prev_prof
                .dimensions
                .get(dim_name)
                .filter(|d| d.status == DimensionStatus::Active)
            else {
                return DeltaVsPrevious::not_comparable("metric_activated");
            };
            let Some(prev_metric) = prev_dim.metrics.get(metric_name) else {
                return DeltaVsPrevious::not_comparable("metric_activated");
            };

            let Some(prev_unit) = infer_raw_metric_unit(dim_name, metric_name, prev_metric) else {
                return DeltaVsPrevious::not_comparable("unit_changed");
            };
            let prev_sc_sha = prev_rep
                .provenance
                .scenario_manifests_sha256
                .as_ref()
                .and_then(|m| m.get(scenario))
                .cloned()
                .unwrap_or_else(|| prev_rep.provenance.scenario_manifest_sha256.clone());
            let prev_lp_sha = prev_rep
                .provenance
                .link_profiles_sha256
                .as_ref()
                .and_then(|m| m.get(profile))
                .cloned()
                .unwrap_or_else(|| prev_rep.provenance.link_profile_sha256.clone());
            let prev_rebaseline_id = derive_default_rebaseline_id(
                &prev_rep.provenance.simulator_version,
                &prev_sc_sha,
                &prev_lp_sha,
                &prev_rep.provenance.seed_set_id,
                &prev_rep.provenance.seeds,
            );
            let prev_identity = SeriesIdentity {
                unit: prev_unit.clone(),
                definition_id: default_definition_id(dim_name, metric_name, &prev_unit),
                amendment: None,
                rebaseline_id: prev_rebaseline_id,
                scenario_manifest_sha256: prev_sc_sha,
                link_profile_sha256: prev_lp_sha,
                simulator_version: prev_rep.provenance.simulator_version.clone(),
                seed_set_id: prev_rep.provenance.seed_set_id.clone(),
                seeds: prev_rep.provenance.seeds.clone(),
            };
            if let Some(brk) = prev_identity.classify_break(curr_identity) {
                return DeltaVsPrevious::not_comparable(brk.kind.delta_reason());
            }

            let prev_recovery_failed = dim_name == "durability"
                && metric_name == "recovery_time_s"
                && prev_dim.recovery_completed == Some(false);
            let prev_edit_failed =
                dim_name == "edit_cost" && prev_dim.edit_converged == Some(false);
            let prev_unmeasurable = prev_metric.unmeasurable || prev_metric.median.is_none();

            if curr_state == MeasurementState::Unmeasurable || prev_unmeasurable {
                return DeltaVsPrevious::not_comparable("unmeasurable");
            }
            if curr_state == MeasurementState::Failed || prev_recovery_failed || prev_edit_failed {
                return DeltaVsPrevious::not_comparable("failed_measurement");
            }

            if let Some(paired) = compute_paired_bootstrap_delta(
                &prev_metric.per_seed,
                &curr_metric.per_seed,
                &curr_identity.unit,
                bootstrap_resamples,
                bootstrap_seed,
                scenario,
                profile,
                dim_name,
                metric_name,
            ) {
                DeltaVsPrevious {
                    comparable: true,
                    kind: DeltaKind::PairedMedian,
                    delta_unit: Some(curr_identity.unit.delta_unit_str().to_owned()),
                    median_delta: Some(paired.median_delta),
                    ci95_low: Some(paired.ci95_low),
                    ci95_high: Some(paired.ci95_high),
                    reason: None,
                }
            } else {
                DeltaVsPrevious::not_comparable("unmeasurable")
            }
        }
    }
}

fn infer_raw_metric_unit(
    dim_name: &str,
    metric_name: &str,
    metric: &ParsedMetricData,
) -> Option<MilestoneUnit> {
    if let Some(u) = metric.unit {
        return Some(MilestoneUnit::Known(u));
    }
    let known = match (dim_name, metric_name) {
        ("opening_speed", "ttfp_p50_ms" | "ttfp_p95_ms" | "ttfp_p99_ms") => {
            Some(MetricUnit::Milliseconds)
        }
        ("opening_speed", "read_success_rate") => Some(MetricUnit::Rate),
        ("opening_speed", "read_bandwidth_amplification") => Some(MetricUnit::Ratio),
        ("durability", "data_loss_fraction") => Some(MetricUnit::Rate),
        ("durability", "recovery_time_s" | "time_below_k2_s") => Some(MetricUnit::Seconds),
        ("hosting_cost", "storage_gb_per_useful_gb" | "traffic_gb_per_useful_gb") => {
            Some(MetricUnit::GbPerUsefulGb)
        }
        ("hosting_cost", "traffic_gb_per_useful_gb_per_day") => {
            Some(MetricUnit::GbPerUsefulGbPerDay)
        }
        ("edit_cost", "bytes_sent_per_edit_p50" | "bytes_sent_per_edit_p95") => {
            Some(MetricUnit::Bytes)
        }
        ("edit_cost", "edit_propagation_time_p50_s" | "edit_propagation_time_p95_s") => {
            Some(MetricUnit::Seconds)
        }
        _ => match metric.raw_kind {
            RawMetricKind::DurationNsMs => Some(MetricUnit::Milliseconds),
            RawMetricKind::DurationNsSecs => Some(MetricUnit::Seconds),
            RawMetricKind::ScalarBytes => Some(MetricUnit::Bytes),
            _ => None,
        },
    };
    known.map(MilestoneUnit::Known)
}

#[allow(clippy::too_many_arguments)]
fn compute_paired_bootstrap_delta(
    prev_per_seed: &[Option<f64>],
    curr_per_seed: &[Option<f64>],
    unit: &MilestoneUnit,
    resamples: usize,
    bootstrap_seed: u64,
    scenario: &str,
    profile: &str,
    dimension: &str,
    metric: &str,
) -> Option<PairedDeltaSummary> {
    if prev_per_seed.is_empty() || prev_per_seed.len() != curr_per_seed.len() {
        return None;
    }
    let mut deltas = Vec::with_capacity(prev_per_seed.len());
    for (&p, &c) in prev_per_seed.iter().zip(curr_per_seed.iter()) {
        let (Some(pv), Some(cv)) = (p, c) else {
            return None;
        };
        deltas.push(unit.compute_delta(pv, cv));
    }

    let n = deltas.len();
    let median_idx = nearest_rank_index(n, 50);
    let mut sorted = deltas.clone();
    sorted.sort_by(f64::total_cmp);
    let median_delta = sorted[median_idx];

    if sorted[0].total_cmp(&sorted[n - 1]).is_eq() {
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
    let mut sample = vec![0.0_f64; n];
    for _ in 0..resamples {
        for slot in &mut sample {
            let pick = rng.gen_range_usize(0, n);
            *slot = deltas[pick];
        }
        sample.sort_by(f64::total_cmp);
        boot_medians.push(sample[median_idx]);
    }
    boot_medians.sort_by(f64::total_cmp);

    let low_idx = ((25u128 * (resamples as u128)).div_ceil(1000) as usize).clamp(1, resamples) - 1;
    let high_idx =
        ((975u128 * (resamples as u128)).div_ceil(1000) as usize).clamp(1, resamples) - 1;

    Some(PairedDeltaSummary {
        median_delta,
        ci95_low: boot_medians[low_idx],
        ci95_high: boot_medians[high_idx],
    })
}

/// Evaluate the status of one milestone metric against a current
/// [`HistoryMetricThreshold`](super::HistoryMetricThreshold), honoring profile safety invariants,
/// unmeasurability, convergence failure, censoring, floor, worst-seed floor,
/// and target.
#[must_use]
pub fn evaluate_against_current_threshold(
    metric: &MilestoneMetricRecord,
    profile_safety_passed: bool,
    direction: MetricDirection,
    floor: f64,
    worst_seed_floor: Option<f64>,
    target: f64,
) -> MetricStatus {
    if !profile_safety_passed {
        return MetricStatus::InvariantFail;
    }
    if metric.measurement_state != MeasurementState::Measured {
        return MetricStatus::FloorFail;
    }
    let Some(med) = metric.median else {
        return MetricStatus::FloorFail;
    };
    if !direction.meets_threshold(med, floor) {
        return MetricStatus::FloorFail;
    }
    if let Some(ws_floor) = worst_seed_floor {
        match metric.worst {
            None => return MetricStatus::FloorFail,
            Some(worst) if !direction.meets_threshold(worst, ws_floor) => {
                return MetricStatus::FloorFail;
            }
            Some(_) => {}
        }
    }
    if !metric.censored && direction.meets_threshold(med, target) {
        MetricStatus::TargetMet
    } else {
        MetricStatus::Pass
    }
}
