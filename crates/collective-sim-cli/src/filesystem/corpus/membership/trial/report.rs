//! One observation per seed. Never pair different populations, phases or
//! profiles, include a replay as a sample, or award a failed read a latency.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_fs::draft::membership::Limits;
use collective_sim::HostConfig;
use collective_transport::TransportKind;

use super::driver::{self, Attempt, Run, Sample};
use super::network::STORE_BYTES;
use super::workload::Workload;
use super::{Arm, CONTROL, Error, Json, STRESS, STRESS_CAP, check, object};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, DecimalBound, MetricDirection, MetricUnit,
    PairedTest, RawMetricKind, RawPerSeedValues, paired_raw_statistics,
};
use crate::json::JsonNumber;
use crate::scorecard::{is_percentile_censored, nearest_rank_u64};

const EFFECT: f64 = 0.1;
const LARGE_CATALOG: usize = 1 << 30;

pub(super) fn policy() -> Json {
    let limits = Limits::default();
    object([
        ("id", Json::string("scm-5-v1")),
        ("control", Json::string("modeled_eight_slots")),
        ("candidate", Json::string("collective_fs_catalog")),
        ("catalog_bytes", Json::uint(limits.catalog_bytes as u64)),
        ("cache_bytes", Json::uint(limits.cache_bytes as u64)),
        (
            "bookkeeping_bytes",
            Json::uint(limits.bookkeeping_bytes as u64),
        ),
        ("work_bytes", Json::uint(limits.work_bytes as u64)),
        ("source_bytes", Json::uint(STORE_BYTES)),
        ("read_permits", Json::uint(2)),
        ("join_permits", Json::uint(1)),
        ("slow_ms", Json::uint(driver::SLOW_MS)),
        ("stress_join_cap", Json::uint(STRESS_CAP.into())),
        ("stress_catalog_bytes", Json::uint(LARGE_CATALOG as u64)),
        (
            "bootstrap_resamples",
            Json::uint(DEFAULT_BOOTSTRAP_RESAMPLES as u64),
        ),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        ("min_relative_effect", Json::float(EFFECT)),
        ("thresholds", Json::Null),
        ("baseline_ref", Json::Null),
    ])
}

impl Attempt {
    fn json(&self) -> Json {
        object([
            ("alias", Json::string(&self.reader)),
            ("generation", Json::opt_uint(self.generation)),
            ("cache", Json::string(self.state)),
            ("outcome", Json::string(self.outcome)),
            ("elapsed_ns", Json::uint(self.elapsed)),
            ("held_reply_ns", Json::uint(self.held)),
            ("cancel_to_drain_ns", Json::opt_uint(self.cancel_to_drain)),
            (
                "verified_ns",
                Json::opt_uint((self.outcome == "verified").then_some(self.elapsed)),
            ),
        ])
    }
}

impl Sample {
    fn verified(&self) -> usize {
        self.attempts
            .iter()
            .filter(|a| a.outcome == "verified")
            .count()
    }

    fn p95(&self, state: Option<&str>) -> Option<u64> {
        let mut eligible = 0;
        let mut times = Vec::new();
        for read in &self.attempts {
            if state.is_none_or(|s| s == read.state) {
                eligible += 1;
                if read.outcome == "verified" {
                    times.push(read.elapsed);
                }
            }
        }
        if is_percentile_censored(times.len() as u64, eligible, 95) {
            return None;
        }
        nearest_rank_u64(&times, 95)
    }

    fn json(&self) -> Json {
        let p95 = self.p95(None);
        let reason = if self.attempts.is_empty() {
            Some("no_read_demand")
        } else if p95.is_none() {
            Some("insufficient_completions")
        } else {
            None
        };
        object([
            ("trace_fingerprint", Json::string(&self.trace)),
            (
                "outcome",
                Json::string(if self.stop.is_some() {
                    "truncated"
                } else {
                    "measured"
                }),
            ),
            ("stop_reason", self.stop.map_or(Json::Null, Json::string)),
            ("initially_joined", Json::uint(self.initial as u64)),
            ("verified_joins", Json::uint(self.verified_joins as u64)),
            ("finally_joined", Json::uint(self.final_count as u64)),
            ("setup", self.setup.json()),
            ("admissions", self.admissions.json()),
            ("reads", self.reads.json()),
            ("independent_share", self.shares.json()),
            ("idle", self.idle.json()),
            ("idle_ns", Json::uint(self.idle_ns)),
            ("local_control", self.local.json()),
            ("setup_wait_ns", Json::uint(self.setup_wait_ns)),
            ("peer_wait_ns", Json::uint(self.peer_wait_ns)),
            ("peak_waiting", Json::uint(self.peak_waiting as u64)),
            (
                "outcomes",
                Json::Object(
                    self.outcomes
                        .iter()
                        .map(|(k, &v)| (k.clone(), Json::uint(v)))
                        .collect(),
                ),
            ),
            ("eligible", Json::uint(self.attempts.len() as u64)),
            ("completed", Json::uint(self.verified() as u64)),
            (
                "failed_attempts",
                Json::uint((self.attempts.len() - self.verified()) as u64),
            ),
            ("p95_ns", Json::opt_uint(p95)),
            ("p95_reason", reason.map_or(Json::Null, Json::string)),
            (
                "reader_progress",
                Json::Array(self.attempts.iter().map(Attempt::json).collect()),
            ),
            (
                "drain_ns",
                Json::Array(self.drain_ns.iter().copied().map(Json::uint).collect()),
            ),
            ("hits", Json::uint(self.hits)),
            ("refetches", Json::uint(self.refetches)),
            ("cold_setup_evictions", Json::uint(self.cold_evictions)),
            ("evictions", Json::uint(self.evictions)),
            ("bypasses", Json::uint(self.bypasses)),
            ("peak_reads", Json::uint(self.peak_reads as u64)),
            ("peak_active", Json::uint(self.peak_active as u64)),
            (
                "peak_pins_at_checkpoints",
                Json::uint(self.peak_pins as u64),
            ),
            ("peak_raw_cache_bytes", Json::uint(self.peak_raw as u64)),
            (
                "catalog_high_water",
                self.charges
                    .map_or(Json::Null, |[catalog, bookkeeping, work]| {
                        object([
                            ("catalog_bytes", Json::uint(catalog as u64)),
                            ("bookkeeping_bytes", Json::uint(bookkeeping as u64)),
                            ("reserved_work_bytes", Json::uint(work as u64)),
                        ])
                    }),
            ),
        ])
    }
}

fn measurements(run: &Run) -> Json {
    Json::Object(
        run.iter()
            .map(|(&name, s)| (name.into(), s.json()))
            .collect(),
    )
}

fn summary(values: &[u64]) -> Json {
    object([
        ("p25", Json::opt_uint(nearest_rank_u64(values, 25))),
        ("median", Json::opt_uint(nearest_rank_u64(values, 50))),
        ("p75", Json::opt_uint(nearest_rank_u64(values, 75))),
        ("p95", Json::opt_uint(nearest_rank_u64(values, 95))),
        ("worst", Json::opt_uint(values.iter().max().copied())),
    ])
}

pub(super) fn paired(
    profile: &str,
    phase: &str,
    metric: &str,
    baseline: &[u64],
    candidate: &[u64],
) -> Result<Json, Error> {
    let (raw_kind, unit) = match metric {
        "requests" => (RawMetricKind::ScalarCounts, MetricUnit::Count),
        "wire_bytes" => (RawMetricKind::ScalarBytes, MetricUnit::Bytes),
        _ => (RawMetricKind::DurationNsMs, MetricUnit::Milliseconds),
    };
    let raw = |values: &[u64]| RawPerSeedValues::U64(values.iter().copied().map(Some).collect());
    let effect = DecimalBound::from_f64(EFFECT)?;
    let (Some(delta), Some(checks), _) = paired_raw_statistics(
        &raw(baseline),
        &raw(candidate),
        PairedTest {
            raw_kind,
            unit,
            direction: MetricDirection::LowerIsBetter,
            min_abs: None,
            min_rel: Some(&effect),
            resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
            bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
            scenario: phase,
            profile,
            dimension: "opening_speed",
            metric,
        },
    ) else {
        return Err("incomplete SCM pairs".into());
    };
    let deltas = baseline
        .iter()
        .zip(candidate)
        .map(|(&a, &b)| {
            let signed = i64::try_from(i128::from(b) - i128::from(a))?;
            Ok::<_, Error>(Json::Number(JsonNumber::Int(signed)))
        })
        .collect::<Result<_, _>>()?;
    Ok(object([
        ("n", Json::uint(checks.paired_seed_count as u64)),
        ("per_seed_raw", Json::Array(deltas)),
        (
            "raw_unit",
            Json::string(if unit == MetricUnit::Milliseconds {
                "ns"
            } else {
                unit.as_str()
            }),
        ),
        ("unit", Json::string(unit.as_str())),
        ("median", Json::float(delta.median_delta)),
        ("ci95_low", Json::float(delta.ci95_low)),
        ("ci95_high", Json::float(delta.ci95_high)),
        ("wilcoxon_p", Json::float(checks.wilcoxon.p_value)),
    ]))
}

struct Pair {
    seed: u64,
    control: Option<Run>,
    catalog: Run,
}

fn analyze(pairs: &[Pair], profile: &str) -> Result<Json, Error> {
    let mut phases = BTreeMap::new();
    for &phase in pairs[0].catalog.keys() {
        if pairs[0].catalog[phase].attempts.is_empty() {
            continue;
        }
        let mut rows = BTreeMap::new();
        for metric in [
            "requests",
            "wire_bytes",
            "p95_ns",
            "cold_page_p95_ns",
            "warm_page_p95_ns",
        ] {
            let value = |run: &Run| {
                let sample = run.get(phase)?;
                match metric {
                    "requests" => Some(sample.reads.requests),
                    "wire_bytes" => Some(sample.reads.sent + sample.reads.received),
                    "cold_page_p95_ns" => sample.p95(Some("cold")),
                    "warm_page_p95_ns" => sample.p95(Some("warm")),
                    _ => sample.p95(None),
                }
            };
            let candidate: Option<Vec<_>> = pairs.iter().map(|p| value(&p.catalog)).collect();
            let baseline: Option<Vec<_>> =
                pairs.iter().map(|p| value(p.control.as_ref()?)).collect();
            let (delta, reason) = match (&baseline, &candidate) {
                (Some(a), Some(b)) => (paired(profile, phase, metric, a, b)?, Json::Null),
                _ if pairs[0].control.is_none() => (Json::Null, Json::string("eight_slot_limit")),
                _ => (Json::Null, Json::string("empty_or_censored_population")),
            };
            rows.insert(
                metric.into(),
                object([
                    ("control", baseline.as_deref().map_or(Json::Null, summary)),
                    ("catalog", candidate.as_deref().map_or(Json::Null, summary)),
                    ("paired_delta", delta),
                    ("reason", reason),
                ]),
            );
        }
        phases.insert(phase.into(), Json::Object(rows));
    }
    Ok(Json::Object(phases))
}

pub(super) fn measure(
    work: &Arc<Workload>,
    profile: &str,
    config: &HostConfig,
    transport: TransportKind,
    seeds: &[u64],
) -> Result<Json, Error> {
    let mut pairs = Vec::new();
    let mut probes = Vec::new();
    let requested = work.requested;
    let stress = STRESS.contains(&requested);
    for &seed in seeds {
        let replay = |arm, budget| -> Result<Run, Error> {
            let run = || driver::run(work, arm, seed, config, transport, budget);
            let sample = run()?;
            check(
                sample == run()?,
                "duplicate-seed observations or trace drift",
            )?;
            Ok(sample)
        };
        if stress {
            for budget in [Limits::default().catalog_bytes, LARGE_CATALOG] {
                let result = replay(Arm::Catalog, Some(budget))?;
                let sample = &result["catalog"];
                probes.push(object([
                    ("seed", Json::uint(seed)),
                    ("budget_bytes", Json::uint(budget as u64)),
                    ("verified_prefix", sample.json()),
                    ("score", Json::Null),
                ]));
                if sample.stop != Some("catalog_budget") {
                    break;
                }
            }
            continue;
        }
        let control = (requested <= CONTROL)
            .then(|| replay(Arm::Eight, None))
            .transpose()?;
        let catalog = replay(Arm::Catalog, None)?;
        check(
            catalog["catalog"].verified_joins == requested as usize,
            "unverified population",
        )?;
        if let Some(baseline) = &control {
            for (name, candidate) in &catalog {
                if *name == "catalog_with_space" {
                    continue;
                }
                let reference = baseline.get(name).ok_or("missing control phase")?;
                check(
                    candidate.initial == reference.initial
                        && candidate.setup == reference.setup
                        && candidate.outcomes == reference.outcomes
                        && candidate.shares == reference.shares
                        && candidate
                            .attempts
                            .iter()
                            .map(|a| (&a.reader, a.state, a.outcome))
                            .eq(reference
                                .attempts
                                .iter()
                                .map(|a| (&a.reader, a.state, a.outcome))),
                    "unmatched initial state, demand or outcome",
                )?;
            }
        }
        pairs.push(Pair {
            seed,
            control,
            catalog,
        });
    }
    let runs = pairs
        .iter()
        .map(|p| {
            object([
                ("seed", Json::uint(p.seed)),
                (
                    "control",
                    p.control.as_ref().map_or(Json::Null, measurements),
                ),
                ("catalog", measurements(&p.catalog)),
            ])
        })
        .collect();
    Ok(object([
        ("profile", Json::string(profile)),
        ("replay_checked", Json::Bool(true)),
        (
            "control",
            if requested > CONTROL {
                object([
                    ("qualification", Json::string("unsupported")),
                    ("reason", Json::string("eight_slot_limit")),
                ])
            } else {
                object([
                    ("qualification", Json::string("advisory")),
                    ("reason", Json::Null),
                ])
            },
        ),
        ("runs", Json::Array(runs)),
        ("stress", Json::Array(probes)),
        (
            "analysis",
            if stress {
                Json::Null
            } else {
                analyze(&pairs, profile)?
            },
        ),
    ]))
}
