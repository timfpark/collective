//! Compare only validated rows. Keep the difference of absolute medians
//! distinct from the median of differences used for paired inference.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use super::plan::Metric;
use super::report::{Report, Row, in_units, raw};
use super::{Error, Json, object, personal_web, preview, reader, resilience, roles, sha256_hex};
use crate::compare::exact::build_exact_paired_deltas;
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, DecimalBound, FULL_ADR_MIN_SEEDS,
    MetricUnit, PairedDeltaSummary, PairedStatisticalChecks, PairedTest, paired_raw_statistics,
};
use crate::milestone::MilestoneUnit;
use crate::scorecard::RatioPair;

struct Change {
    absolute: Option<f64>,
    paired: Option<(PairedDeltaSummary, PairedStatisticalChecks)>,
    classification: &'static str,
    reason: Option<String>,
}

impl Change {
    fn unavailable(classification: &'static str, reason: impl Into<String>) -> Self {
        Self {
            absolute: None,
            paired: None,
            classification,
            reason: Some(reason.into()),
        }
    }

    fn json(&self, unit: MetricUnit) -> Json {
        let paired = self.paired.map_or(Json::Null, |(delta, checks)| {
            object([
                ("n", Json::uint(checks.paired_seed_count as u64)),
                ("median", Json::float(delta.median_delta)),
                ("ci95_low", Json::float(delta.ci95_low)),
                ("ci95_high", Json::float(delta.ci95_high)),
                ("wilcoxon_p", Json::float(checks.wilcoxon.p_value)),
                ("w_plus", Json::float(checks.wilcoxon.w_plus)),
                ("w_minus", Json::float(checks.wilcoxon.w_minus)),
            ])
        });
        object([
            ("classification", Json::string(self.classification)),
            (
                "reason",
                self.reason.as_ref().map_or(Json::Null, Json::string),
            ),
            (
                "delta_unit",
                Json::string(MilestoneUnit::Known(unit).delta_unit_str()),
            ),
            ("absolute_change", Json::opt_float(self.absolute)),
            ("paired_delta", paired),
        ])
    }
}

fn changes(
    before: &Report<'_>,
    after: &Report<'_>,
    a: &Row<'_>,
    b: &Row<'_>,
) -> Result<Change, Error> {
    let m = b.metric;
    if let Some(boundary) = before
        .plan
        .series(a.metric)
        .classify_break(&after.plan.series(m))
    {
        return Ok(Change::unavailable("NEW SERIES", boundary.details));
    }
    if before.plan.inputs != after.plan.inputs || a.metric != m {
        return Ok(Change::unavailable(
            "NEW SERIES",
            "inputs, scope or qualification changed",
        ));
    }
    let (Some(base), Some(candidate)) = (&a.summary, &b.summary) else {
        return Ok(Change::unavailable(
            "NOT_APPLICABLE",
            format!("{} / {}", a.outcome.label(), b.outcome.label()),
        ));
    };
    let kind = m.raw_kind()?;
    let medians = build_exact_paired_deltas(
        &raw(m.unit, &[base.median]),
        &raw(m.unit, &[candidate.median]),
    )
    .ok_or("incompatible median values")?;
    let absolute = Some(medians[0].to_f64_display(kind, m.unit));
    if !m.source.simulated() {
        return Ok(Change {
            absolute,
            paired: None,
            classification: "DESCRIPTIVE_ONLY",
            reason: Some("trials are not simulation seeds".into()),
        });
    }

    let min_abs = m.min_abs.map(DecimalBound::from_f64).transpose()?;
    let min_rel = m.min_rel.map(DecimalBound::from_f64).transpose()?;
    let (Some(delta), Some(checks), class) = paired_raw_statistics(
        &raw(m.unit, &base.values),
        &raw(m.unit, &candidate.values),
        PairedTest {
            raw_kind: kind,
            unit: m.unit,
            direction: m.direction,
            min_abs: min_abs.as_ref(),
            min_rel: min_rel.as_ref(),
            resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
            bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
            scenario: after.plan.task,
            profile: m.source.labels().1,
            dimension: m.dimension,
            metric: m.name,
        },
    ) else {
        return Err("cannot pair the complete measurement population".into());
    };
    let classification = if checks.paired_seed_count >= FULL_ADR_MIN_SEEDS
        && min_abs.is_none()
        && (min_rel.is_none() || base.median.numerator == 0)
    {
        "NO_USEFUL_EFFECT_DECLARED"
    } else {
        class.as_str()
    };
    Ok(Change {
        absolute,
        paired: Some((delta, checks)),
        classification,
        reason: None,
    })
}

fn label(m: &Metric) -> String {
    let (source, context) = m.source.labels();
    let mut label = format!("`{}.{}` | {source} `{context}`", m.dimension, m.name);
    for scope in [m.cohort, m.arm].into_iter().flatten() {
        label.push_str(&format!(" `{scope}`"));
    }
    label
}

fn status(row: &Row<'_>) -> String {
    let mut text = row.metric.qualification().to_owned();
    if text != row.outcome.label() {
        text.push_str(&format!(": {}", row.outcome.label()));
    }
    if let Some(reason) = row.outcome.reason() {
        text.push_str(&format!(" ({reason})"));
    }
    text
}

pub(super) fn pr_rows(report: &Report<'_>) -> Result<String, Error> {
    let mut counts = BTreeMap::new();
    for row in &report.rows {
        *counts.entry((row.metric.source, status(row))).or_insert(0) += 1;
    }
    let mut text = String::new();
    for ((source, state), count) in counts {
        let (kind, name) = source.labels();
        let seeds = if source.simulated() {
            format!(" (n={})", report.plan.seeds.len())
        } else {
            String::new()
        };
        writeln!(
            text,
            "| `{}` | {kind} `{name}`{seeds} | {count} | {state} |",
            report.plan.id
        )?;
    }
    Ok(text)
}

fn describe(row: &Row<'_>) -> String {
    let m = row.metric;
    let mut text = status(row);
    if let Some(s) = &row.summary {
        let fmt = |p: RatioPair| match m.unit {
            MetricUnit::Count => p.numerator.to_string(),
            MetricUnit::Bytes => format!("{} B", p.numerator),
            MetricUnit::Rate if resilience::is_shift(m) => {
                m.unit.format_delta(resilience::points(p))
            }
            unit => unit.format_value(in_units(unit, p)),
        };
        text.push_str(&format!(
            " {} [{}, {}], worst {}",
            fmt(s.median),
            fmt(s.p25),
            fmt(s.p75),
            fmt(s.worst)
        ));
        if let Some([low, high]) = s.median_ci95 {
            text.push_str(&format!(
                "; median 95% CI [{}, {}], n={}",
                m.unit.format_value(low),
                m.unit.format_value(high),
                s.values.len()
            ));
        }
    }
    if let Some(verdict) = row.verdict() {
        text.push_str(&format!(" {verdict}"));
    }
    if let Some(c) = &row.sampling {
        if let Some(p) = &c.population {
            text.push_str(&format!(
                "; observed {}/{}, {} abstentions, {} predictions",
                p.counts.observed,
                p.counts.eligible,
                p.abstentions(),
                p.counts.predictions
            ));
        }
        text.push_str(&format!("; calibration: {}/{} false", c.wrong, c.predicted));
    }
    if row.breach_warning() {
        text.push_str(" (over 10% of seeds breached the floor)");
    }
    text
}

fn limitations(id: &str) -> Option<&'static str> {
    match id {
        preview::TWO => Some(
            "NEW SERIES: automated two-collection tasks, not the public-preview-v1 first page. No human completion, time or comprehension measured.",
        ),
        reader::ID => Some(reader::LIMITATIONS),
        roles::HOLDER | roles::PUBLISHER => Some(roles::LIMITATIONS),
        personal_web::ID => Some(personal_web::LIMITATIONS),
        resilience::ID => Some(resilience::LIMITATIONS),
        _ => None,
    }
}

pub(super) fn summary(report: &Report<'_>) -> Result<String, Error> {
    let mut text = format!(
        "## Product evidence: `{}` / `{}` (separate from Stage 2)\n\n",
        report.plan.id,
        report.plan.suite.name()
    );
    writeln!(
        text,
        "| Dimension and metric | Scope | Result: median [p25, p75], worst |"
    )?;
    writeln!(text, "| --- | --- | --- |")?;
    for row in &report.rows {
        writeln!(text, "| {} | {} |", label(row.metric), describe(row))?;
    }
    if let Some(note) = limitations(report.plan.id) {
        writeln!(text, "\n{note}")?;
    }
    Ok(text)
}

pub(super) fn compare(before: &Report<'_>, after: &Report<'_>) -> Result<(String, Json), Error> {
    let plan = after.plan;
    if before.plan.family != plan.family
        || before.plan.task != plan.task
        || before.plan.suite != plan.suite
        || before.rows.len() != after.rows.len()
    {
        return Err("incompatible evidence family, task, suite or coverage".into());
    }
    let mut text = format!(
        "## Product evidence: `{}` to `{}` / `{}` (separate from Stage 2)\n\n",
        before.plan.id,
        plan.id,
        plan.suite.name()
    );
    writeln!(
        text,
        "Values are median [p25, p75], worst. Changes are candidate minus reference.\n"
    )?;
    writeln!(
        text,
        "| Dimension and metric | Scope | Reference | Candidate | Difference of medians | Paired median [95% CI] | Interpretation |"
    )?;
    writeln!(text, "| --- | --- | --- | --- | --- | --- | --- |")?;
    let mut rows = Vec::new();
    for (a, b) in before.rows.iter().zip(&after.rows) {
        if a.metric.key() != b.metric.key() {
            return Err("incompatible evidence rows; refusing partial pairing".into());
        }
        let change = changes(before, after, a, b)?;
        let unit = b.metric.unit;
        let absolute = change
            .absolute
            .map_or_else(|| "-".into(), |d| unit.format_delta(d));
        let paired = change.paired.map_or_else(
            || "-".into(),
            |(delta, checks)| {
                format!(
                    "{} [{}, {}], n={}, Wilcoxon p={:.6}",
                    unit.format_delta(delta.median_delta),
                    unit.format_delta_scalar(delta.ci95_low),
                    unit.format_delta_scalar(delta.ci95_high),
                    checks.paired_seed_count,
                    checks.wilcoxon.p_value
                )
            },
        );
        writeln!(
            text,
            "| {} | {} | {} | {absolute} | {paired} | `{}` {} |",
            label(b.metric),
            describe(a),
            describe(b),
            change.classification,
            change.reason.as_deref().unwrap_or("")
        )?;
        rows.push(object([
            (
                "baseline",
                object([("measure", a.metric.json()), ("result", a.result())]),
            ),
            (
                "candidate",
                object([("measure", b.metric.json()), ("result", b.result())]),
            ),
            ("change", change.json(unit)),
        ]));
    }
    let identity = |r: &Report<'_>| -> Result<Json, Error> {
        Ok(object([
            ("build", r.build.json()),
            ("provenance", r.plan.provenance()?),
            (
                "report_sha256",
                Json::string(sha256_hex(r.canonical()?.as_bytes())),
            ),
        ]))
    };
    if let Some(note) = limitations(plan.id) {
        writeln!(text, "\n{note}")?;
    }
    let json = object([
        ("report_kind", Json::string("product_evidence_comparison")),
        ("schema_version", Json::uint(1)),
        ("baseline", identity(before)?),
        ("candidate", identity(after)?),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        (
            "bootstrap_resamples",
            Json::uint(DEFAULT_BOOTSTRAP_RESAMPLES as u64),
        ),
        ("rows", Json::Array(rows)),
    ]);
    Ok((text, json))
}
