//! Standardized ADR 0008 Markdown comparison diff rendering, failure message
//! collection, canonical sorted-key JSON serialization, and breach formatting.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::json::{JsonError, JsonValue};
use crate::scorecard::SCORECARD_SCHEMA_VERSION;

use super::engine::ComparisonReport;
use super::{FULL_ADR_MIN_SEEDS, MetricStatus, MetricUnit};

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

pub(super) fn format_breach_value(value: f64, threshold: f64, unit: MetricUnit) -> String {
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
