//! Implementation of `collective-sim-cli history`: deterministic loading of
//! committed milestone records under `scorecard/records/`, strict series
//! segmentation across unit/definition/amendment/re-baseline/provenance
//! boundaries, `markdownlint-cli2`-clean `scorecard/HISTORY.md` generation,
//! and `--check` drift verification.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::{Component, Path, PathBuf};

use crate::compare::{ALL_DIMENSIONS, ALLOWED_SUITES, DimensionStatus};
use crate::json::JsonValue;
use crate::scorecard::SCORECARD_SCHEMA_VERSION;

use super::record::evaluate_against_current_threshold;
use super::schema::{HistoryMetricThreshold, HistoryThresholds};
use super::{
    DeltaKind, MILESTONE_RECORD_KIND, MeasurementState, MilestoneError, MilestoneMetricRecord,
    MilestoneRecord, NON_SIMULATED_RECORD_KIND, SeriesIdentity, TransitionKind,
    canonical_dimension_order, canonical_profile_order, canonical_suite_order,
    dimension_display_label,
};

/// Options for `collective-sim-cli history`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryOptions {
    pub records_dir: PathBuf,
    pub thresholds: PathBuf,
    pub out: PathBuf,
    pub check: bool,
}

/// Outcome returned by [`run_history_command`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryOutcome {
    pub records_loaded: usize,
    pub suites_rendered: usize,
    pub out_path: PathBuf,
    pub check_only: bool,
}

/// Loaded milestone record paired with its source filename inside
/// `--records-dir`.
#[derive(Clone, Debug, PartialEq)]
pub struct LoadedMilestoneRecord {
    pub file_name: String,
    pub record: MilestoneRecord,
}

/// Execute `collective-sim-cli history` (either writing `--out` or checking
/// bit-for-bit sync when `options.check == true`).
pub fn run_history_command(options: &HistoryOptions) -> Result<HistoryOutcome, MilestoneError> {
    let records = load_milestone_records(&options.records_dir)?;
    let thresholds = HistoryThresholds::from_path(&options.thresholds)?;

    let suites: BTreeSet<&str> = records
        .iter()
        .map(|r| r.record.provenance.suite.as_str())
        .collect();
    let rendered = render_history_markdown(
        &records,
        &thresholds,
        &options.records_dir,
        &options.thresholds,
        &options.out,
    );

    if options.check {
        check_history_in_sync(&rendered, options)?;
    } else {
        fs::write(&options.out, rendered.as_bytes()).map_err(|err| {
            MilestoneError::io(format!(
                "failed to write history ledger '{}': {err}",
                options.out.display()
            ))
        })?;
    }

    Ok(HistoryOutcome {
        records_loaded: records.len(),
        suites_rendered: suites.len(),
        out_path: options.out.clone(),
        check_only: options.check,
    })
}

/// Deterministically discover, parse, validate, and order all milestone JSON
/// records directly inside `records_dir`.
///
/// Skip canonical `compare --json-out` reports and `non_simulated_report`
/// companions. Sort milestones by unique `milestone_id`, not filesystem time.
/// Check stored median differences against resolved predecessors without
/// treating a paired median as a difference of medians.
pub fn load_milestone_records(
    records_dir: &Path,
) -> Result<Vec<LoadedMilestoneRecord>, MilestoneError> {
    let entries = fs::read_dir(records_dir).map_err(|err| {
        MilestoneError::io(format!(
            "failed to read records directory '{}': {err}",
            records_dir.display()
        ))
    })?;

    let mut json_files: Vec<(String, PathBuf)> = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|err| {
            MilestoneError::io(format!(
                "failed to inspect entry in '{}': {err}",
                records_dir.display()
            ))
        })?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name_os) = path.file_name() else {
            continue;
        };
        let Some(file_name) = name_os.to_str() else {
            continue;
        };
        if !file_name.ends_with(".json") || file_name.starts_with('.') {
            continue;
        }
        json_files.push((file_name.to_owned(), path));
    }

    // Sort filenames deterministically before parsing so error order is
    // independent of filesystem directory iteration.
    json_files.sort_by(|a, b| a.0.cmp(&b.0));

    let mut loaded = Vec::new();
    let mut seen_ids: BTreeMap<String, String> = BTreeMap::new();

    for (file_name, path) in json_files {
        let text = fs::read_to_string(&path).map_err(|err| {
            MilestoneError::io(format!("failed to read record '{}': {err}", path.display()))
        })?;
        let root = JsonValue::parse(&text).map_err(|err| {
            MilestoneError::invalid(format!(
                "invalid JSON in record '{}': {err}",
                path.display()
            ))
        })?;

        if let Some(kind) = root
            .as_object()
            .and_then(|o| o.get("record_kind"))
            .and_then(JsonValue::as_str)
            && kind == NON_SIMULATED_RECORD_KIND
        {
            continue;
        }

        if is_canonical_comparison_report(&root) {
            continue;
        }

        let record = MilestoneRecord::from_json(&root).map_err(|err| {
            MilestoneError::invalid(format!(
                "invalid milestone record '{}' (expected record_kind '{MILESTONE_RECORD_KIND}'): {err}",
                path.display()
            ))
        })?;

        if let Some(prev_file) = seen_ids.insert(record.milestone_id.clone(), file_name.clone()) {
            return Err(MilestoneError::invalid(format!(
                "duplicate milestone_id '{}' found in both '{}' and '{}'",
                record.milestone_id, prev_file, file_name
            )));
        }

        loaded.push(LoadedMilestoneRecord { file_name, record });
    }

    if loaded.is_empty() {
        return Err(MilestoneError::invalid(format!(
            "no milestone record JSON files found in '{}'",
            records_dir.display()
        )));
    }

    // Chronological/ordered milestone sequence sorted strictly by
    // `(milestone_id, file_name)`.
    loaded.sort_by(|a, b| {
        a.record
            .milestone_id
            .cmp(&b.record.milestone_id)
            .then_with(|| a.file_name.cmp(&b.file_name))
    });

    validate_recorded_deltas(&loaded)?;

    Ok(loaded)
}

/// Top-level keys emitted by `collective-sim-cli compare --json-out`
/// (`ComparisonReport::to_json`).
const COMPARISON_REPORT_KEYS: &[&str] = &[
    "active_stage",
    "inactive_dimensions",
    "invariant_checks",
    "metric_rows",
    "passed",
    "rebaseline_audit_mode",
    "schema_version",
    "seed_set_id",
    "seeds",
    "simulator_version",
    "suite",
];

/// Return `true` iff `root` is a valid canonical ADR 0008 comparison report
/// produced by `collective-sim-cli compare --json-out` (for example
/// `scorecard/records/adr-NNNN-*.json`). Malformed milestone records (which
/// carry `record_kind` or `milestone_id`, or fail key/type checks) always
/// return `false` so `load_milestone_records` rejects them.
fn is_canonical_comparison_report(root: &JsonValue) -> bool {
    let Some(obj) = root.as_object() else {
        return false;
    };
    if obj.len() != COMPARISON_REPORT_KEYS.len() {
        return false;
    }
    for &key in COMPARISON_REPORT_KEYS {
        if !obj.contains_key(key) {
            return false;
        }
    }

    if obj.get("schema_version").and_then(JsonValue::as_u64) != Some(SCORECARD_SCHEMA_VERSION) {
        return false;
    }
    if !obj
        .get("active_stage")
        .and_then(JsonValue::as_u64)
        .is_some_and(|s| (1..=4).contains(&s))
    {
        return false;
    }
    if !obj
        .get("suite")
        .and_then(JsonValue::as_str)
        .is_some_and(|s| ALLOWED_SUITES.contains(&s))
    {
        return false;
    }
    for str_key in ["simulator_version", "seed_set_id"] {
        if !obj
            .get(str_key)
            .and_then(JsonValue::as_str)
            .is_some_and(|s| !s.trim().is_empty())
        {
            return false;
        }
    }
    if obj.get("passed").and_then(JsonValue::as_bool).is_none()
        || obj
            .get("rebaseline_audit_mode")
            .and_then(JsonValue::as_bool)
            .is_none()
    {
        return false;
    }
    let Some(seeds) = obj.get("seeds").and_then(JsonValue::as_array) else {
        return false;
    };
    if seeds.is_empty() || !seeds.iter().all(|v| v.as_u64().is_some()) {
        return false;
    }
    let Some(inactive) = obj.get("inactive_dimensions").and_then(JsonValue::as_array) else {
        return false;
    };
    if !inactive.iter().all(|item| {
        item.as_object().is_some_and(|m| {
            m.get("dimension").and_then(JsonValue::as_str).is_some()
                && m.get("stage").and_then(JsonValue::as_u64).is_some()
                && m.get("status").and_then(JsonValue::as_str).is_some()
        })
    }) {
        return false;
    }
    let Some(invariants) = obj.get("invariant_checks").and_then(JsonValue::as_array) else {
        return false;
    };
    if !invariants.iter().all(|item| {
        item.as_object().is_some_and(|m| {
            m.get("scenario").and_then(JsonValue::as_str).is_some()
                && m.get("profile").and_then(JsonValue::as_str).is_some()
                && m.get("status").and_then(JsonValue::as_str).is_some()
        })
    }) {
        return false;
    }
    let Some(rows) = obj.get("metric_rows").and_then(JsonValue::as_array) else {
        return false;
    };
    rows.iter().all(|item| {
        item.as_object().is_some_and(|m| {
            m.get("scenario").and_then(JsonValue::as_str).is_some()
                && m.get("profile").and_then(JsonValue::as_str).is_some()
                && m.get("dimension").and_then(JsonValue::as_str).is_some()
                && m.get("metric").and_then(JsonValue::as_str).is_some()
                && m.get("status").and_then(JsonValue::as_str).is_some()
        })
    })
}

/// Return `true` iff `previous_ref` (either a milestone ID or a raw-baseline
/// `baseline:<sha256>` reference) identifies `prev_record`.
fn previous_matches_record(previous_ref: &str, prev_record: &MilestoneRecord) -> bool {
    if previous_ref == prev_record.milestone_id {
        return true;
    }
    if let Some(hash) = previous_ref.strip_prefix("baseline:") {
        return (12..=64).contains(&hash.len())
            && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            && prev_record.provenance.baseline_sha256.starts_with(hash);
    }
    false
}

/// Verify that stored `delta_vs_previous` entries on any milestone whose
/// `previous_milestone_id` resolves to another loaded milestone in the same
/// suite are consistent with the referenced milestone's recorded medians and
/// series identities.
fn validate_recorded_deltas(records: &[LoadedMilestoneRecord]) -> Result<(), MilestoneError> {
    for (curr_idx, loaded) in records.iter().enumerate() {
        let curr = &loaded.record;
        let Some(prev_ref) = curr.previous_milestone_id.as_deref() else {
            continue;
        };

        // Resolve exact milestone ID anywhere in the suite, or the most recent
        // prior milestone in the same suite matching `baseline:<sha256>`.
        let prev_match = if prev_ref.starts_with("baseline:") {
            records[..curr_idx]
                .iter()
                .rev()
                .find(|cand| {
                    cand.record.provenance.suite == curr.provenance.suite
                        && previous_matches_record(prev_ref, &cand.record)
                })
                .map(|c| &c.record)
        } else {
            records
                .iter()
                .find(|cand| {
                    cand.record.provenance.suite == curr.provenance.suite
                        && cand.record.milestone_id == prev_ref
                })
                .map(|c| &c.record)
        };

        let Some(prev) = prev_match else {
            continue;
        };

        for (sc_name, prof_map) in &curr.scenarios {
            for (prof_name, curr_prof) in prof_map {
                for (dim_name, curr_dim) in &curr_prof.dimensions {
                    if curr_dim.status != DimensionStatus::Active {
                        continue;
                    }
                    for (m_name, curr_metric) in &curr_dim.metrics {
                        let Some(recorded) = &curr_metric.delta_vs_previous else {
                            continue;
                        };
                        if !recorded.comparable {
                            continue;
                        }

                        let ctx = format!(
                            "milestone '{}' ({sc_name}/{prof_name}/{dim_name}.{m_name}) delta_vs_previous against '{}'",
                            curr.milestone_id, prev.milestone_id
                        );

                        let Some((prev_prof, prev_metric)) = prev
                            .scenarios
                            .get(sc_name)
                            .and_then(|ps| ps.get(prof_name))
                            .and_then(|p| {
                                let d = p
                                    .dimensions
                                    .get(dim_name)
                                    .filter(|d| d.status == DimensionStatus::Active)?;
                                Some((p, d.metrics.get(m_name)?))
                            })
                        else {
                            return Err(MilestoneError::invalid(format!(
                                "{ctx}: stored comparable delta but metric was not active in previous milestone"
                            )));
                        };

                        let prev_id =
                            SeriesIdentity::from_measurement(prev, prev_prof, prev_metric);
                        let curr_id =
                            SeriesIdentity::from_measurement(curr, curr_prof, curr_metric);
                        if let Some(brk) = prev_id.classify_break(&curr_id) {
                            return Err(MilestoneError::invalid(format!(
                                "{ctx}: stored comparable delta across incompatible series ({}: {})",
                                brk.kind.as_str(),
                                brk.details
                            )));
                        }

                        if curr_metric.measurement_state != MeasurementState::Measured
                            || prev_metric.measurement_state != MeasurementState::Measured
                        {
                            return Err(MilestoneError::invalid(format!(
                                "{ctx}: stored comparable delta requires both measurements to be 'measured'"
                            )));
                        }

                        if recorded.kind == DeltaKind::MedianDiff {
                            let (Some(prev_med), Some(curr_med), Some(rec_delta)) = (
                                prev_metric.median,
                                curr_metric.median,
                                recorded.median_delta,
                            ) else {
                                return Err(MilestoneError::invalid(format!(
                                    "{ctx}: median_diff requires numeric medians and median_delta"
                                )));
                            };
                            let expected = curr_metric.unit.compute_delta(prev_med, curr_med);
                            let tol = 1e-6 * (1.0 + expected.abs());
                            if (rec_delta - expected).abs() > tol {
                                return Err(MilestoneError::invalid(format!(
                                    "{ctx}: stored median_diff ({rec_delta}) disagrees with recorded medians ({prev_med} -> {curr_med}, expected {expected})"
                                )));
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug)]
struct SeriesPoint<'a> {
    milestone_idx: usize,
    metric: &'a MilestoneMetricRecord,
    profile_safety_passed: bool,
}

#[derive(Clone, Debug)]
struct MetricSeries<'a> {
    identity: SeriesIdentity,
    start_transition: Option<(usize, TransitionKind, String)>,
    superseded_at: Option<usize>,
    points: Vec<SeriesPoint<'a>>,
}

#[derive(Clone, Debug)]
struct TransitionEvent {
    milestone_idx: usize,
    milestone_id: String,
    scenario: String,
    profile: String,
    dimension: String,
    metric: String,
    kind: TransitionKind,
    details: String,
}

/// Segment one `(scenario, profile, dimension, metric)` trajectory across a
/// suite's ordered milestones into strictly compatible series.
fn segment_metric_series<'a>(
    suite_records: &'a [&'a LoadedMilestoneRecord],
    scenario: &str,
    profile: &str,
    dimension: &str,
    metric_name: &str,
) -> (Vec<MetricSeries<'a>>, Vec<TransitionEvent>) {
    let mut series_list: Vec<MetricSeries<'a>> = Vec::new();
    let mut transitions: Vec<TransitionEvent> = Vec::new();
    let mut active_series_idx: Option<usize> = None;
    let mut ever_active = false;

    for (m_idx, loaded) in suite_records.iter().enumerate() {
        let rec = &loaded.record;
        let found = rec
            .scenarios
            .get(scenario)
            .and_then(|ps| ps.get(profile))
            .and_then(|prof_rec| {
                let dim_rec = prof_rec
                    .dimensions
                    .get(dimension)
                    .filter(|d| d.status == DimensionStatus::Active)?;
                let m_rec = dim_rec.metrics.get(metric_name)?;
                Some((prof_rec, m_rec))
            });

        let Some((prof_rec, m_rec)) = found else {
            // Metric is not active in this milestone: close any currently open
            // series so a later reactivation never computes a delta across an
            // inactive gap.
            active_series_idx = None;
            continue;
        };

        let profile_safety_passed = rec
            .safety_invariants
            .profiles
            .get(scenario)
            .and_then(|ps| ps.get(profile))
            .map_or(rec.safety_invariants.all_passed, |s| s.all_passed);

        let identity = SeriesIdentity::from_measurement(rec, prof_rec, m_rec);
        let point = SeriesPoint {
            milestone_idx: m_idx,
            metric: m_rec,
            profile_safety_passed,
        };

        match active_series_idx {
            Some(idx) => {
                if let Some(brk) = series_list[idx].identity.classify_break(&identity) {
                    series_list[idx].superseded_at = Some(m_idx);
                    transitions.push(TransitionEvent {
                        milestone_idx: m_idx,
                        milestone_id: rec.milestone_id.clone(),
                        scenario: scenario.to_owned(),
                        profile: profile.to_owned(),
                        dimension: dimension.to_owned(),
                        metric: metric_name.to_owned(),
                        kind: brk.kind,
                        details: brk.details.clone(),
                    });
                    series_list.push(MetricSeries {
                        identity,
                        start_transition: Some((m_idx, brk.kind, brk.details)),
                        superseded_at: None,
                        points: vec![point],
                    });
                    active_series_idx = Some(series_list.len() - 1);
                } else {
                    series_list[idx].points.push(point);
                }
            }
            None => {
                let start_transition = if ever_active {
                    let details = format!(
                        "metric reactivated (unit `{}`, definition `{}`); no delta across inactive gap",
                        identity.unit.as_str(),
                        identity.definition_id
                    );
                    transitions.push(TransitionEvent {
                        milestone_idx: m_idx,
                        milestone_id: rec.milestone_id.clone(),
                        scenario: scenario.to_owned(),
                        profile: profile.to_owned(),
                        dimension: dimension.to_owned(),
                        metric: metric_name.to_owned(),
                        kind: TransitionKind::Reactivated,
                        details: details.clone(),
                    });
                    Some((m_idx, TransitionKind::Reactivated, details))
                } else if m_idx > 0 {
                    let details = match &identity.amendment {
                        Some(am) => format!(
                            "newly active metric (unit `{}`, definition `{}`, amendment `{am}`); no delta from prior `not yet active` state",
                            identity.unit.as_str(),
                            identity.definition_id
                        ),
                        None => format!(
                            "newly active metric (unit `{}`, definition `{}`); no delta from prior `not yet active` state",
                            identity.unit.as_str(),
                            identity.definition_id
                        ),
                    };
                    transitions.push(TransitionEvent {
                        milestone_idx: m_idx,
                        milestone_id: rec.milestone_id.clone(),
                        scenario: scenario.to_owned(),
                        profile: profile.to_owned(),
                        dimension: dimension.to_owned(),
                        metric: metric_name.to_owned(),
                        kind: TransitionKind::MetricActivated,
                        details: details.clone(),
                    });
                    Some((m_idx, TransitionKind::MetricActivated, details))
                } else {
                    None
                };

                ever_active = true;
                series_list.push(MetricSeries {
                    identity,
                    start_transition,
                    superseded_at: None,
                    points: vec![point],
                });
                active_series_idx = Some(series_list.len() - 1);
            }
        }
    }

    (series_list, transitions)
}

/// Deterministically render the complete `markdownlint-cli2`-compliant
/// `scorecard/HISTORY.md` progression ledger.
#[must_use]
pub fn render_history_markdown(
    records: &[LoadedMilestoneRecord],
    thresholds: &HistoryThresholds,
    records_dir: &Path,
    thresholds_path: &Path,
    out_path: &Path,
) -> String {
    let out_dir = out_path.parent().unwrap_or_else(|| Path::new("."));
    let thresholds_rel = relative_markdown_path(out_dir, thresholds_path);
    let records_rel_dir = relative_markdown_path(out_dir, records_dir);

    let mut out = String::new();
    let _ = writeln!(out, "# Scorecard Progression Ledger");
    let _ = writeln!(out);

    let intro = format!(
        "Generated deterministically by `collective-sim-cli history` from `{records_rel_dir}` and [`thresholds.json`]({thresholds_rel}). Do not edit manually; regenerate with `collective-sim-cli history` and verify with `collective-sim-cli history --check` (ADR 0008)."
    );
    write_wrapped_lines(&mut out, "> ", "> ", &intro, 79);
    let _ = writeln!(out);

    // 1. Milestones overview table
    let _ = writeln!(out, "## Milestones");
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "| Milestone | Title | Suite | Stage | Seeds | Safety | References | Record |"
    );
    let _ = writeln!(out, "| --- | --- | --- | --- | --- | --- | --- | --- |");

    for loaded in records {
        let rec = &loaded.record;
        let safety = if rec.safety_invariants.all_passed {
            "`PASS`"
        } else {
            "`INVARIANT_FAIL`"
        };
        let refs = format_references(rec);
        let record_link = join_relative_link(&records_rel_dir, &loaded.file_name);
        let _ = writeln!(
            out,
            "| `{}` | {} | `{}` | Stage {} | `{}` (`n={}`) | {} | {} | [`{}`]({}) |",
            escape_cell(&rec.milestone_id),
            escape_cell(&rec.title),
            escape_cell(&rec.provenance.suite),
            rec.active_stage,
            escape_cell(&rec.provenance.seed_set_id),
            rec.provenance.seeds.len(),
            safety,
            refs,
            escape_cell(&loaded.file_name),
            record_link,
        );
    }

    // 2. Inactive rollout dimensions (keeping all 8 ADR 0008 dimensions visible)
    let inactive_dims: Vec<(&str, u64)> = ALL_DIMENSIONS
        .iter()
        .copied()
        .filter(|(name, _)| {
            thresholds
                .dimensions
                .get(*name)
                .is_some_and(|d| d.status == DimensionStatus::NotYetActive)
        })
        .collect();
    if !inactive_dims.is_empty() {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "## Inactive Rollout Dimensions (Active Stage: {})",
            thresholds.active_stage
        );
        let _ = writeln!(out);
        for (dim_name, stage) in inactive_dims {
            let _ = writeln!(out, "- `{dim_name}` (Stage {stage}): `not_yet_active`");
        }
    }

    // 3. Legend (strictly <= 79 chars per line for MD013)
    let _ = writeln!(out);
    let _ = writeln!(out, "## Legend");
    let _ = writeln!(out);
    let legend_items = [
        "**Eight separate dimensions:** Dimensions stay separate and are never collapsed into a composite score (ADR 0008).",
        "**Separate link profiles:** `direct`, `tor`, and `dual` are rendered in separate tables and never averaged together.",
        "**`not yet active`:** Metric, dimension, or scenario was not active in that milestone (never rendered as an invented `0`).",
        "**`UNMEASURABLE` / `FAILED`:** Metric was active but failed measurability, durability recovery, or edit convergence.",
        "**Measured zero:** Genuine zero observations render with their explicit unit (for example `0.00%`, `0.00 s`, `0 B`).",
        "**Deltas:** Plain deltas (for example `-50.00 ms`) show the difference of medians against the prior milestone in the same series; `paired` deltas (for example `paired +1.00 ms`) show the median of per-seed paired differences recorded against the prior milestone's raw baseline.",
        "**Series boundaries (`NEW SERIES` / `SUPERSEDED`):** Any change in unit, formula definition, amendment, re-baseline identity, scenario manifest SHA-256, link profile SHA-256, simulator version, or seed set starts a new series row with no delta and no retrospective Floor/Target comparison across the boundary.",
    ];
    for item in legend_items {
        write_wrapped_lines(&mut out, "- ", "  ", item, 79);
    }

    // 4. Group records by canonical suite order.
    let mut by_suite: BTreeMap<(usize, String), Vec<&LoadedMilestoneRecord>> = BTreeMap::new();
    for loaded in records {
        let suite = loaded.record.provenance.suite.clone();
        by_suite
            .entry((canonical_suite_order(&suite), suite))
            .or_default()
            .push(loaded);
    }

    for ((_, suite_name), suite_records) in by_suite {
        render_suite_section(&mut out, &suite_name, &suite_records, thresholds);
    }

    out
}

fn render_suite_section(
    out: &mut String,
    suite_name: &str,
    suite_records: &[&LoadedMilestoneRecord],
    thresholds: &HistoryThresholds,
) {
    let _ = writeln!(out);
    let _ = writeln!(out, "## Suite: `{suite_name}`");

    // Collect all profiles present across this suite's milestones in canonical
    // order (`direct`, `tor`, `dual`).
    let mut profile_set: BTreeSet<String> = BTreeSet::new();
    for loaded in suite_records {
        for prof_map in loaded.record.scenarios.values() {
            for prof in prof_map.keys() {
                profile_set.insert(prof.clone());
            }
        }
    }
    let mut profiles: Vec<String> = profile_set.into_iter().collect();
    profiles.sort_by(|a, b| {
        canonical_profile_order(a)
            .cmp(&canonical_profile_order(b))
            .then_with(|| a.cmp(b))
    });

    // Pre-segment every `(profile, scenario, dimension, metric)` so we can
    // render the suite's Series Transitions summary before the profile tables.
    type ProfileMetricKey = (String, usize, String, String);
    let mut segmented_by_profile: BTreeMap<String, Vec<(ProfileMetricKey, Vec<MetricSeries<'_>>)>> =
        BTreeMap::new();
    let mut all_transitions: Vec<TransitionEvent> = Vec::new();

    for profile in &profiles {
        let mut keys: BTreeSet<ProfileMetricKey> = BTreeSet::new();
        for loaded in suite_records {
            for (sc_name, prof_map) in &loaded.record.scenarios {
                if let Some(prof_rec) = prof_map.get(profile) {
                    for (dim_name, dim_rec) in &prof_rec.dimensions {
                        if dim_rec.status == DimensionStatus::Active {
                            for m_name in dim_rec.metrics.keys() {
                                keys.insert((
                                    sc_name.clone(),
                                    canonical_dimension_order(dim_name),
                                    dim_name.clone(),
                                    m_name.clone(),
                                ));
                            }
                        }
                    }
                }
            }
        }

        let mut profile_rows = Vec::with_capacity(keys.len());
        for key in keys {
            let (ref sc_name, _, ref dim_name, ref m_name) = key;
            let (series_list, transitions) =
                segment_metric_series(suite_records, sc_name, profile, dim_name, m_name);
            all_transitions.extend(transitions);
            profile_rows.push((key, series_list));
        }
        segmented_by_profile.insert(profile.clone(), profile_rows);
    }

    // Sort transitions deterministically by milestone order, scenario, profile,
    // canonical dimension order, and metric name.
    all_transitions.sort_by(|a, b| {
        a.milestone_idx
            .cmp(&b.milestone_idx)
            .then_with(|| a.scenario.cmp(&b.scenario))
            .then_with(|| {
                canonical_profile_order(&a.profile).cmp(&canonical_profile_order(&b.profile))
            })
            .then_with(|| a.profile.cmp(&b.profile))
            .then_with(|| {
                canonical_dimension_order(&a.dimension)
                    .cmp(&canonical_dimension_order(&b.dimension))
            })
            .then_with(|| a.dimension.cmp(&b.dimension))
            .then_with(|| a.metric.cmp(&b.metric))
    });

    let _ = writeln!(out);
    let _ = writeln!(out, "### Series Transitions (`{suite_name}`)");
    let _ = writeln!(out);
    if all_transitions.is_empty() {
        let _ = writeln!(
            out,
            "No cross-milestone series transitions recorded in `{suite_name}` yet."
        );
    } else {
        let _ = writeln!(
            out,
            "| Milestone | Scenario | Profile | Dimension & Metric | Transition | Details |"
        );
        let _ = writeln!(out, "| --- | --- | --- | --- | --- | --- |");
        for tr in &all_transitions {
            let dim_label = dimension_display_label(&tr.dimension);
            let _ = writeln!(
                out,
                "| `{}` | `{}` | `{}` | **{dim_label}:** `{}` | `{}` | {} |",
                escape_cell(&tr.milestone_id),
                escape_cell(&tr.scenario),
                escape_cell(&tr.profile),
                escape_cell(&tr.metric),
                tr.kind.as_str(),
                escape_cell(&tr.details),
            );
        }
    }

    // Render one dedicated table per link profile (`direct`, `tor`, `dual`).
    for profile in &profiles {
        let _ = writeln!(out);
        let _ = writeln!(out, "### Profile: `{profile}` (`{suite_name}`)");
        let _ = writeln!(out);

        let mut header =
            String::from("| Scenario | Dimension & Metric | Series (Unit / Definition) |");
        let mut sep = String::from("| --- | --- | --- |");
        for loaded in suite_records {
            let _ = write!(header, " `{}` |", escape_cell(&loaded.record.milestone_id));
            sep.push_str(" --- |");
        }
        header.push_str(" Current Floor | Current Target | Latest Status |");
        sep.push_str(" --- | --- | --- |");
        let _ = writeln!(out, "{header}");
        let _ = writeln!(out, "{sep}");

        if let Some(profile_rows) = segmented_by_profile.get(profile) {
            for ((sc_name, _, dim_name, m_name), series_list) in profile_rows {
                // Build a lookup of which series (if any) owns each milestone index.
                let mut owner_by_milestone: Vec<Option<usize>> = vec![None; suite_records.len()];
                for (s_idx, series) in series_list.iter().enumerate() {
                    for pt in &series.points {
                        owner_by_milestone[pt.milestone_idx] = Some(s_idx);
                    }
                }

                let dim_label = dimension_display_label(dim_name);
                let current_threshold =
                    thresholds.lookup(suite_name, sc_name, profile, dim_name, m_name);

                for (s_idx, series) in series_list.iter().enumerate() {
                    let is_latest_series = s_idx + 1 == series_list.len();
                    let series_label = format_series_label(dim_name, m_name, series, suite_records);

                    let mut row = format!(
                        "| `{}` | **{dim_label}:** `{}` | {} |",
                        escape_cell(sc_name),
                        escape_cell(m_name),
                        series_label,
                    );

                    let first_m_idx = series.points[0].milestone_idx;
                    let mut prev_point_in_series: Option<&SeriesPoint<'_>> = None;

                    for (m_idx, loaded) in suite_records.iter().enumerate() {
                        let cell = if let Some(pt) =
                            series.points.iter().find(|p| p.milestone_idx == m_idx)
                        {
                            let rendered =
                                format_active_cell(pt, prev_point_in_series, loaded, suite_records);
                            prev_point_in_series = Some(pt);
                            rendered
                        } else if m_idx < first_m_idx {
                            if owner_by_milestone[m_idx].is_some() {
                                "— (prior series)".to_owned()
                            } else {
                                "`not yet active`".to_owned()
                            }
                        } else if series.superseded_at.is_some_and(|sup| m_idx >= sup) {
                            "— (superseded)".to_owned()
                        } else {
                            "`not yet active`".to_owned()
                        };
                        let _ = write!(row, " {cell} |");
                    }

                    let (floor_cell, target_cell, status_cell) = format_current_threshold_cells(
                        series,
                        is_latest_series,
                        suite_records.len(),
                        current_threshold,
                    );
                    let _ = write!(row, " {floor_cell} | {target_cell} | {status_cell} |");
                    let _ = writeln!(out, "{row}");
                }
            }
        }
    }
}

fn format_series_label(
    dim_name: &str,
    metric_name: &str,
    series: &MetricSeries<'_>,
    suite_records: &[&LoadedMilestoneRecord],
) -> String {
    let short_def = shorten_definition_id(dim_name, metric_name, &series.identity.definition_id);
    let mut base = match &series.identity.amendment {
        Some(am) => format!(
            "`{}` (`{short_def}`; `{}`)",
            escape_cell(series.identity.unit.as_str()),
            escape_cell(am)
        ),
        None => format!(
            "`{}` (`{short_def}`)",
            escape_cell(series.identity.unit.as_str())
        ),
    };

    let mut tags = Vec::new();
    if let Some((_, kind, _)) = &series.start_transition {
        tags.push(format!("NEW SERIES: {}", kind.as_str()));
    }
    if let Some(sup_idx) = series.superseded_at {
        let sup_id = &suite_records[sup_idx].record.milestone_id;
        tags.push(format!("SUPERSEDED at `{}`", escape_cell(sup_id)));
    }
    if !tags.is_empty() {
        let _ = write!(base, " [{}]", tags.join("; "));
    }
    base
}

fn shorten_definition_id<'a>(dim_name: &str, metric_name: &str, def_id: &'a str) -> &'a str {
    let prefix = format!("{dim_name}.{metric_name}.");
    def_id.strip_prefix(&prefix).unwrap_or(def_id)
}

fn format_active_cell(
    point: &SeriesPoint<'_>,
    prev_in_series: Option<&SeriesPoint<'_>>,
    loaded: &LoadedMilestoneRecord,
    suite_records: &[&LoadedMilestoneRecord],
) -> String {
    let m = point.metric;
    match m.measurement_state {
        MeasurementState::Unmeasurable => "`UNMEASURABLE` (`FLOOR_FAIL`)".to_owned(),
        MeasurementState::Failed => {
            let val = m
                .median
                .map_or_else(|| "UNMEASURABLE".to_owned(), |v| m.unit.format_value(v));
            match m.worst {
                Some(w) => format!("`{val}` (`FAILED`, worst `{}`)", m.unit.format_value(w)),
                None => format!("`{val}` (`FAILED`)"),
            }
        }
        MeasurementState::Measured => {
            let val_raw = m.median.unwrap_or(0.0);
            let val_str = if m.censored {
                format!("{} (censored)", m.unit.format_value(val_raw))
            } else {
                m.unit.format_value(val_raw)
            };

            let delta_part = prev_in_series.and_then(|prev| {
                if prev.metric.measurement_state != MeasurementState::Measured {
                    return None;
                }
                let prev_val = prev.metric.median?;
                let prev_record = &suite_records[prev.milestone_idx].record;
                if loaded
                    .record
                    .previous_milestone_id
                    .as_deref()
                    .is_some_and(|prev_ref| previous_matches_record(prev_ref, prev_record))
                    && let Some(recorded) = &m.delta_vs_previous
                    && recorded.comparable
                    && recorded.kind == DeltaKind::PairedMedian
                    && let Some(d) = recorded.median_delta
                {
                    Some(format!("paired {}", m.unit.format_delta(d)))
                } else {
                    let delta_val = m.unit.compute_delta(prev_val, val_raw);
                    Some(m.unit.format_delta(delta_val))
                }
            });

            match (delta_part, m.worst) {
                (Some(delta), Some(w)) => {
                    format!(
                        "`{val_str}` (`{delta}`, worst `{}`)",
                        m.unit.format_value(w)
                    )
                }
                (Some(delta), None) => format!("`{val_str}` (`{delta}`)"),
                (None, Some(w)) => format!("`{val_str}` (worst `{}`)", m.unit.format_value(w)),
                (None, None) => format!("`{val_str}`"),
            }
        }
    }
}

fn format_current_threshold_cells(
    series: &MetricSeries<'_>,
    is_latest_series: bool,
    suite_milestone_count: usize,
    current_threshold: Option<&HistoryMetricThreshold>,
) -> (String, String, String) {
    if series.superseded_at.is_some() || !is_latest_series {
        return (
            "— (superseded)".to_owned(),
            "— (superseded)".to_owned(),
            "`SUPERSEDED`".to_owned(),
        );
    }

    let Some(last_point) = series.points.last() else {
        return (
            "— (inactive)".to_owned(),
            "— (inactive)".to_owned(),
            "`NOT_YET_ACTIVE`".to_owned(),
        );
    };
    if last_point.milestone_idx + 1 != suite_milestone_count {
        return (
            "— (inactive)".to_owned(),
            "— (inactive)".to_owned(),
            "`NOT_YET_ACTIVE`".to_owned(),
        );
    }

    let Some(th) = current_threshold else {
        return (
            "— (not in thresholds)".to_owned(),
            "— (not in thresholds)".to_owned(),
            "`UNTRACKED`".to_owned(),
        );
    };

    // Never perform retrospective Floor/Target comparisons across incompatible
    // units, definitions, amendments, or explicit re-baseline identities.
    let threshold_compatible = series.identity.unit == th.unit
        && series.identity.definition_id == th.definition_id
        && series.identity.amendment == th.amendment
        && th
            .rebaseline_id
            .as_ref()
            .is_none_or(|tid| series.identity.rebaseline_id == *tid);

    if !threshold_compatible {
        return (
            "— (incompatible threshold)".to_owned(),
            "— (incompatible threshold)".to_owned(),
            "`INCOMPATIBLE_THRESHOLD`".to_owned(),
        );
    }

    let floor_str = match th.worst_seed_floor {
        Some(ws) => format!(
            "`{} {} (worst {} {})`",
            th.direction.operator_symbol(),
            th.unit.format_value(th.floor),
            th.direction.operator_symbol(),
            th.unit.format_value(ws),
        ),
        None => format!(
            "`{} {}`",
            th.direction.operator_symbol(),
            th.unit.format_value(th.floor),
        ),
    };
    let target_str = format!(
        "`{} {}`",
        th.direction.operator_symbol(),
        th.unit.format_value(th.target),
    );
    let status = evaluate_against_current_threshold(
        last_point.metric,
        last_point.profile_safety_passed,
        th.direction,
        th.floor,
        th.worst_seed_floor,
        th.target,
    );

    (floor_str, target_str, format!("`{}`", status.as_str()))
}

fn format_references(rec: &MilestoneRecord) -> String {
    let mut parts = Vec::new();
    if let Some(adr) = &rec.references.adr {
        parts.push(escape_cell(adr));
    }
    if let Some(pr) = &rec.references.pr {
        parts.push(escape_cell(pr));
    }
    if let Some(am) = &rec.references.amendment {
        parts.push(format!("amendment: {}", escape_cell(am)));
    }
    if parts.is_empty() {
        "—".to_owned()
    } else {
        parts.join(", ")
    }
}

fn check_history_in_sync(expected: &str, options: &HistoryOptions) -> Result<(), MilestoneError> {
    let actual = fs::read_to_string(&options.out).map_err(|err| {
        MilestoneError::drift(format!(
            "history ledger '{}' could not be read ({err}); regenerate with:\n  \
             cargo run --locked -p collective-sim-cli -- history --records-dir {} --thresholds {} --out {}",
            options.out.display(),
            options.records_dir.display(),
            options.thresholds.display(),
            options.out.display(),
        ))
    })?;

    if actual == expected {
        return Ok(());
    }

    let diff_hint = first_diff_summary(&actual, expected);
    Err(MilestoneError::drift(format!(
        "scorecard history ledger '{}' is out of sync with '{}' ({diff_hint}); regenerate with:\n  \
         cargo run --locked -p collective-sim-cli -- history --records-dir {} --thresholds {} --out {}",
        options.out.display(),
        options.records_dir.display(),
        options.records_dir.display(),
        options.thresholds.display(),
        options.out.display(),
    )))
}

fn first_diff_summary(actual: &str, expected: &str) -> String {
    let actual_lines: Vec<&str> = actual.lines().collect();
    let expected_lines: Vec<&str> = expected.lines().collect();
    let shared = actual_lines.len().min(expected_lines.len());
    for i in 0..shared {
        if actual_lines[i] != expected_lines[i] {
            return format!(
                "first difference at line {}: actual={:?}, expected={:?}",
                i + 1,
                truncate_excerpt(actual_lines[i], 60),
                truncate_excerpt(expected_lines[i], 60),
            );
        }
    }
    if actual_lines.len() != expected_lines.len() {
        format!(
            "line count differs: actual has {} line(s), expected {}",
            actual_lines.len(),
            expected_lines.len()
        )
    } else {
        "trailing newline differs".to_owned()
    }
}

fn truncate_excerpt(s: &str, max_chars: usize) -> String {
    let mut out: String = s.chars().take(max_chars).collect();
    if s.chars().count() > max_chars {
        out.push_str("...");
    }
    out
}

fn escape_cell(raw: &str) -> String {
    raw.replace('|', "\\|").replace(['\r', '\n'], " ")
}

/// Word-wrap prose text strictly within `max_width` columns so generated
/// Markdown satisfies `markdownlint-cli2` `MD013`.
fn write_wrapped_lines(
    out: &mut String,
    first_prefix: &str,
    cont_prefix: &str,
    text: &str,
    max_width: usize,
) {
    let mut line = String::from(first_prefix);
    let mut line_len = first_prefix.chars().count();
    let mut has_word = false;

    for word in text.split_whitespace() {
        let word_len = word.chars().count();
        let added = if has_word { 1 + word_len } else { word_len };
        if has_word && line_len + added > max_width {
            out.push_str(&line);
            out.push('\n');
            line.clear();
            line.push_str(cont_prefix);
            line.push_str(word);
            line_len = cont_prefix.chars().count() + word_len;
        } else {
            if has_word {
                line.push(' ');
            }
            line.push_str(word);
            line_len += added;
            has_word = true;
        }
    }
    if has_word {
        out.push_str(&line);
        out.push('\n');
    }
}

/// Lexically compute a POSIX relative Markdown link path from `from_dir` to
/// `target`. Resolves relative sides via `current_dir` only when one path is
/// absolute and the other is relative.
fn relative_markdown_path(from_dir: &Path, target: &Path) -> String {
    let (resolved_from, resolved_target) = if from_dir.is_absolute() == target.is_absolute() {
        (from_dir.to_path_buf(), target.to_path_buf())
    } else if let Ok(cwd) = std::env::current_dir() {
        (
            if from_dir.is_absolute() {
                from_dir.to_path_buf()
            } else {
                cwd.join(from_dir)
            },
            if target.is_absolute() {
                target.to_path_buf()
            } else {
                cwd.join(target)
            },
        )
    } else {
        (from_dir.to_path_buf(), target.to_path_buf())
    };

    let from_parts = normalized_components(&resolved_from);
    let target_parts = normalized_components(&resolved_target);

    let mut common = 0usize;
    while common < from_parts.len()
        && common < target_parts.len()
        && from_parts[common] == target_parts[common]
    {
        common += 1;
    }

    let mut rel_parts: Vec<String> = Vec::new();
    for _ in common..from_parts.len() {
        rel_parts.push("..".to_owned());
    }
    for part in &target_parts[common..] {
        rel_parts.push(part.clone());
    }

    if rel_parts.is_empty() {
        ".".to_owned()
    } else if rel_parts[0] == ".." {
        rel_parts.join("/")
    } else {
        format!("./{}", rel_parts.join("/"))
    }
}

fn normalized_components(path: &Path) -> Vec<String> {
    let mut parts: Vec<String> = Vec::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if parts.last().is_some_and(|p| p != "..") {
                    parts.pop();
                } else {
                    parts.push("..".to_owned());
                }
            }
            Component::Normal(os) => {
                parts.push(os.to_string_lossy().into_owned());
            }
            Component::RootDir => {
                parts.clear();
            }
            Component::Prefix(p) => {
                parts.push(p.as_os_str().to_string_lossy().into_owned());
            }
        }
    }
    parts
}

fn join_relative_link(dir_rel: &str, file_name: &str) -> String {
    let trimmed = dir_rel.trim_end_matches('/');
    if trimmed == "." {
        format!("./{file_name}")
    } else {
        format!("{trimmed}/{file_name}")
    }
}
