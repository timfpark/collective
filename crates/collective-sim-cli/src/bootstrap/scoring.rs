//! The unit of inference is a seed, not a case, connection, or replay.
//! Each case contributes its first visit, even with no way to start or no
//! valid page. Later visits share state and are diagnostics only.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use collective_runtime::InstantNs;

use super::reader::Outcome;
use super::{Error, Phase, Sample, session};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, DecimalBound, MetricDirection, MetricUnit,
    PairedTest, RawMetricKind, RawPerSeedValues, StatisticalClassification, WILCOXON_ALPHA,
    paired_raw_statistics,
};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::{
    LatencyMetricSummary, RatioMetricSummary, RatioPair, ScalarU64MetricSummary,
    is_percentile_censored, nanos_to_ms, nearest_rank_u64,
};

// One additional verified page per twenty cold attempts, on every profile.
const MIN_GAIN: f64 = 0.05;

pub(super) fn analysis() -> Json {
    object([
        ("eligible", Json::string("first_cold_visit_of_every_case")),
        ("primary", Json::string("verified_page_rate")),
        ("delta", Json::string("bounded_exchange_minus_hints_only")),
        ("min_gain", Json::float(MIN_GAIN)),
        (
            "require_improvement",
            Json::string("each_profile_in_each_batch"),
        ),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        (
            "bootstrap_resamples",
            Json::uint(DEFAULT_BOOTSTRAP_RESAMPLES as u64),
        ),
        ("wilcoxon_alpha", Json::float(WILCOXON_ALPHA)),
    ])
}

#[derive(Default)]
struct Sources(BTreeMap<u64, u64>);

impl Sources {
    fn record(&mut self, sample: &Sample) {
        if let Some(search) = &sample.read.search {
            for (&source, usage) in &search.by_source {
                if usage.accepted > 0 {
                    *self.0.entry(source).or_default() += usage.accepted as u64;
                }
            }
        }
    }

    fn largest(&self) -> RatioPair {
        RatioPair::new(
            self.0.values().copied().max().unwrap_or(0),
            self.0.values().sum(),
        )
    }

    fn to_json(&self) -> Json {
        let largest = self.largest();
        object([
            ("accepted_contacts", Json::uint(largest.denominator)),
            ("distinct_sources", Json::uint(self.0.len() as u64)),
            ("largest_source_contacts", Json::uint(largest.numerator)),
            ("largest_source_share", Json::opt_float(largest.as_f64())),
        ])
    }
}

impl Sample {
    pub(super) fn sources(&self) -> Json {
        let mut sources = Sources::default();
        sources.record(self);
        sources.to_json()
    }

    pub(super) fn peers_tried(&self) -> u64 {
        self.traffic
            .events
            .iter()
            .map(|e| &e.peer)
            .collect::<BTreeSet<_>>()
            .len() as u64
    }

    pub(super) fn reached(&self) -> Option<InstantNs> {
        self.read
            .search
            .as_ref()?
            .neighbors
            .iter()
            .map(|n| n.verified_at)
            .min()
    }

    pub(super) fn page_ns(&self) -> Option<u64> {
        if !matches!(self.read.outcome, Outcome::Verified(_)) {
            return None;
        }
        // Audit requires a complete, correct three-object path on success.
        Some(
            self.read.checked[2]
                .1
                .saturating_duration_since(self.visit.at)
                .as_nanos(),
        )
    }
}

#[derive(Default)]
struct Counts {
    attempts: u64,
    reached: u64,
    roots: u64,
    pages_ns: Vec<u64>,
    completions: BTreeMap<&'static str, u64>,
    failures: BTreeMap<&'static str, u64>,
    peers_tried: u64,
    dials: u64,
    retries: u64,
    wire_bytes: u64,
    control_messages: u64,
    control_bytes: u64,
    sources: Sources,
}

impl Counts {
    fn record(&mut self, case: &'static str, s: &Sample) {
        self.attempts += 1;
        self.reached += u64::from(s.reached().is_some());
        self.roots += u64::from(!s.read.checked.is_empty());
        if let Some(ns) = s.page_ns() {
            self.pages_ns.push(ns);
            *self.completions.entry(case).or_default() += 1;
        } else {
            *self.failures.entry(s.read.label()).or_default() += 1;
        }
        self.peers_tried += s.peers_tried();
        self.dials += s
            .traffic
            .events
            .iter()
            .filter(|e| e.op == session::OPEN)
            .count() as u64;
        self.retries += s.read.search.as_ref().map_or(0, |r| r.retries as u64);
        self.wire_bytes += s.traffic.wire_bytes;
        self.control_messages += s.traffic.control_messages;
        self.control_bytes += s.traffic.control_bytes;
        self.sources.record(s);
    }

    fn pages(&self) -> u64 {
        self.pages_ns.len() as u64
    }

    fn rate(&self, count: u64) -> RatioPair {
        RatioPair::new(count, self.attempts)
    }

    fn percentile(&self, p: u8) -> (Option<u64>, bool) {
        (
            nearest_rank_u64(&self.pages_ns, p),
            is_percentile_censored(self.pages(), self.attempts, p),
        )
    }

    fn to_json(&self) -> Json {
        let (p50, c50) = self.percentile(50);
        let (p95, c95) = self.percentile(95);
        let rate = |count| Json::opt_float(self.rate(count).as_f64());
        let histogram = |counts: &BTreeMap<&str, u64>| {
            Json::Object(
                counts
                    .iter()
                    .map(|(&k, &v)| (k.into(), Json::uint(v)))
                    .collect(),
            )
        };
        object([
            ("eligible_attempts", Json::uint(self.attempts)),
            ("eligible_peers_reached", Json::uint(self.reached)),
            ("eligible_peer_rate", rate(self.reached)),
            ("verified_roots", Json::uint(self.roots)),
            ("verified_root_rate", rate(self.roots)),
            ("verified_pages", Json::uint(self.pages())),
            ("verified_pages_by_case", histogram(&self.completions)),
            ("verified_page_rate", rate(self.pages())),
            ("failed_attempts", Json::uint(self.attempts - self.pages())),
            ("failures", histogram(&self.failures)),
            ("p50_ns", Json::opt_uint(p50)),
            ("p50_censored", Json::Bool(c50)),
            ("p95_ns", Json::opt_uint(p95)),
            ("p95_censored", Json::Bool(c95)),
            ("latency_unmeasurable", Json::Bool(self.pages_ns.is_empty())),
            ("peers_tried", Json::uint(self.peers_tried)),
            ("dials", Json::uint(self.dials)),
            ("search_retries", Json::uint(self.retries)),
            ("wire_bytes", Json::uint(self.wire_bytes)),
            ("control_messages", Json::uint(self.control_messages)),
            ("control_bytes", Json::uint(self.control_bytes)),
            ("sources", self.sources.to_json()),
        ])
    }

    fn render(&self, text: &mut String, arm: &str) -> std::fmt::Result {
        let latency = |p| match self.percentile(p) {
            (Some(ns), c) => format!(
                "{:.3} ms{}",
                nanos_to_ms(ns),
                if c { " (censored)" } else { "" }
            ),
            (None, _) => "unmeasurable (censored)".to_owned(),
        };
        let share = self
            .sources
            .largest()
            .as_f64()
            .map_or_else(|| "n/a".into(), |v| format!("{:.1}%", v * 100.0));
        writeln!(
            text,
            "{arm}: peer {}/{}, root {}/{}, page {}/{}, failed {}; p50 {}, p95 {}\n  \
            peers tried: {}, dials: {}, wire: {} B, control: {} messages / {} B, sources: {}, largest: {share}",
            self.reached,
            self.attempts,
            self.roots,
            self.attempts,
            self.pages(),
            self.attempts,
            self.attempts - self.pages(),
            latency(50),
            latency(95),
            self.peers_tried,
            self.dials,
            self.wire_bytes,
            self.control_messages,
            self.control_bytes,
            self.sources.0.len()
        )
    }
}

pub(super) struct Arm {
    pooled: Counts,
    seeds: Vec<Counts>,
}

impl Arm {
    pub fn new(n: usize) -> Self {
        Self {
            pooled: Counts::default(),
            seeds: (0..n).map(|_| Counts::default()).collect(),
        }
    }

    pub fn record(&mut self, case: &'static str, index: usize, sample: &Sample) {
        if sample.visit.phase == Phase::Cold {
            self.seeds[index].record(case, sample);
            self.pooled.record(case, sample);
        }
    }

    fn rates(&self, count: fn(&Counts) -> u64) -> Vec<RatioPair> {
        self.seeds.iter().map(|s| s.rate(count(s))).collect()
    }

    pub fn across_seeds(&self) -> Json {
        let rate = |count| {
            RatioMetricSummary::higher_is_better(self.rates(count)).to_json("per_seed_counts")
        };
        let latency = |p| {
            let (ns, flags) = self.seeds.iter().map(|s| s.percentile(p)).unzip();
            LatencyMetricSummary::from_per_seed(ns, flags).to_json()
        };
        let cost = |get: fn(&Counts) -> u64, unit| {
            let summary = ScalarU64MetricSummary::from_per_seed(
                self.seeds.iter().map(|s| Some(get(s))).collect(),
            );
            Json::Object(summary.to_json_map("per_seed", unit))
        };
        let distinct = ScalarU64MetricSummary::higher_is_better(
            self.seeds
                .iter()
                .map(|s| Some(s.sources.0.len() as u64))
                .collect(),
        );
        let shares = RatioMetricSummary::lower_is_better(
            self.seeds.iter().map(|s| s.sources.largest()).collect(),
        );
        object([
            ("eligible_peer_rate", rate(|s| s.reached)),
            ("verified_root_rate", rate(|s| s.roots)),
            ("verified_page_rate", rate(Counts::pages)),
            ("failed_attempts", cost(|s| s.attempts - s.pages(), "count")),
            ("ttfp_p50_ms", latency(50)),
            ("ttfp_p95_ms", latency(95)),
            ("ttfp_p99_ms", latency(99)),
            ("peers_tried", cost(|s| s.peers_tried, "count")),
            ("dials", cost(|s| s.dials, "count")),
            ("search_retries", cost(|s| s.retries, "count")),
            ("wire_bytes", cost(|s| s.wire_bytes, "bytes")),
            ("control_bytes", cost(|s| s.control_bytes, "bytes")),
            ("control_messages", cost(|s| s.control_messages, "count")),
            (
                "distinct_sources",
                Json::Object(distinct.to_json_map("per_seed", "count")),
            ),
            ("largest_source_share", shares.to_json("per_seed_counts")),
        ])
    }
}

pub(super) fn compare(
    profile: &str,
    control: &Arm,
    candidate: &Arm,
    text: &mut String,
) -> Result<(Json, StatisticalClassification), Error> {
    let before = control.rates(Counts::pages);
    let after = candidate.rates(Counts::pages);
    if before
        .iter()
        .map(|r| r.denominator)
        .ne(after.iter().map(|r| r.denominator))
    {
        return Err("unpaired cold-start denominators".into());
    }
    let minimum = DecimalBound::from_f64(MIN_GAIN)?;
    let (Some(delta), Some(checks), class) = paired_raw_statistics(
        &RawPerSeedValues::RatioU64(before),
        &RawPerSeedValues::RatioU64(after),
        PairedTest {
            raw_kind: RawMetricKind::RatioCounts,
            unit: MetricUnit::Rate,
            direction: MetricDirection::HigherIsBetter,
            min_abs: Some(&minimum),
            min_rel: None,
            resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
            bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
            scenario: "bootstrap_cold_start",
            profile,
            dimension: "opening_speed",
            metric: "verified_page_rate",
        },
    ) else {
        return Err("missing paired cold-start observations".into());
    };
    let w = checks.wilcoxon;
    writeln!(
        text,
        "\n{profile} cold starts (paired seeds: {})",
        checks.paired_seed_count
    )?;
    control.pooled.render(text, "hints_only")?;
    candidate.pooled.render(text, "bounded_exchange")?;
    writeln!(
        text,
        "Verified page change {:+.2} pp [95% CI {:+.2}, {:+.2}], Wilcoxon p={:.8}: {}",
        delta.median_delta,
        delta.ci95_low,
        delta.ci95_high,
        w.p_value,
        class.as_str()
    )?;
    let paired = object([
        ("seed_count", Json::uint(checks.paired_seed_count as u64)),
        ("median_pp", Json::float(delta.median_delta)),
        ("ci95_low_pp", Json::float(delta.ci95_low)),
        ("ci95_high_pp", Json::float(delta.ci95_high)),
        ("wilcoxon_p_two_sided", Json::float(w.p_value)),
        ("w_plus", Json::float(w.w_plus)),
        ("w_minus", Json::float(w.w_minus)),
        ("zero_pairs", Json::uint(w.zero_count as u64)),
        (
            "clears_practical_effect",
            Json::Bool(checks.clears_practical_effect),
        ),
        ("classification", Json::string(class.as_str())),
    ]);
    Ok((
        object([
            ("hints_only", control.pooled.to_json()),
            ("bounded_exchange", candidate.pooled.to_json()),
            ("paired_verified_page_rate", paired),
        ]),
        class,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_ranks_only_completions_but_censors_against_all_attempts() {
        let mut counts = Counts {
            attempts: 20,
            ..Counts::default()
        };
        assert_eq!(counts.percentile(50), (None, true));
        counts.pages_ns = (1..=10).rev().collect();
        assert_eq!(counts.percentile(50), (Some(5), false));
        assert_eq!(counts.percentile(95), (Some(10), true));
        counts.pages_ns.extend(11..=19);
        assert_eq!(counts.percentile(95), (Some(19), false));
    }

    #[test]
    fn faster_successes_cannot_replace_a_practical_paired_completion_gain() {
        use StatisticalClassification::{Improved, Noise, Regressed};
        let arm = |pages: usize, time| {
            let counts = |n: usize| Counts {
                attempts: 100 * n as u64,
                pages_ns: vec![time; pages * n],
                ..Counts::default()
            };
            Arm {
                pooled: counts(20),
                seeds: (0..20).map(|_| counts(1)).collect(),
            }
        };
        let baseline = arm(50, 100);
        let class = |n| {
            compare("direct", &baseline, &arm(n, 10), &mut String::new())
                .unwrap()
                .1
        };
        assert_eq!(class(45), Regressed);
        assert_eq!(class(54), Noise);
        assert_eq!(class(55), Improved);
        let mut missing = arm(55, 10);
        missing.seeds[15].attempts -= 1;
        assert!(compare("direct", &baseline, &missing, &mut String::new()).is_err());
    }
}
