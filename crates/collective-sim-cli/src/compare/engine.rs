//! Core ADR 0008 scorecard comparison orchestration, scenario/profile coverage
//! enforcement, provenance mismatch detection, and zero-tolerance
//! safety-invariant evaluation.

use std::collections::{BTreeMap, BTreeSet};

use super::render::format_breach_value;
use super::report_parser::{ParsedProfileEntry, ParsedProvenance, ParsedScorecardReport};
use super::stats::{
    PairedDeltaSummary, PairedStatisticalChecks, StatisticalClassification,
    compute_paired_statistics,
};
use super::thresholds::ThresholdsConfig;
use super::{
    ALL_DIMENSIONS, CompareError, DEFAULT_BOOTSTRAP_RESAMPLES, DimensionStatus, FULL_ADR_MIN_SEEDS,
    MetricDirection, MetricStatus, MetricUnit, REQUIRED_PROFILES, SafetyInvariantThresholds,
    canonical_dimension_order, canonical_profile_order, required_profiles_for_suite,
};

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
///
/// Match simulator version, suite, manifest and profile hashes, seed-set ID,
/// and ordered seeds. `--allow-rebaseline-audit` reports drift instead of
/// rejecting it; different seed lists disable pairing. Coverage still has to
/// match the candidate suite's thresholds, including active dimensions, raw
/// representations, and units. A change from `objects_pre_sharding` to
/// `shards`, for example, cannot be compared across the boundary.
///
/// A failed candidate replay is fatal; a different fingerprint from the
/// baseline is diagnostic. Active nulls fail floors, incomplete recovery fails
/// `recovery_time_s`, and failed convergence fails all Edit Cost floors.
/// `read_success_rate` and `data_loss_fraction` require worst-seed bounds.
/// Without such a bound, more than 10% of seeds breaching the median floor
/// triggers a warning. Neither warnings nor paired classifications determine
/// `passed`: only candidate invariants and floors do.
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

pub(super) fn evaluate_safety_invariants(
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
