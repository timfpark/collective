//! Only the absolute, summed idle RSS of the two four-overlap arms can
//! establish a gain. Keep the empty owner, peaks and all other costs visible.

use std::collections::BTreeMap;

use super::*;
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, DecimalBound, FULL_ADR_MIN_SEEDS,
    MetricDirection, MetricUnit, PairedTest, RawMetricKind, RawPerSeedValues,
    StatisticalClassification as Change, WILCOXON_ALPHA, paired_raw_statistics,
};
use crate::config::{LoadedLinkProfile, sha256_hex};
use crate::filesystem::corpus::gate::observations::{field, number};
use crate::json::JsonNumber;
use crate::scorecard::nearest_rank_u64;

const EFFECT: f64 = 0.10;
const START_NS: u64 = 500_000_000;
const REFUSE_NS: u64 = 100_000_000;
const DRAIN_NS: u64 = 250_000_000;
pub(super) const BASE: u64 = 64 << 10;
pub(super) const PER_CID: u64 = 256;
pub(super) const SHORT_IDLE_MS: u64 = 100;

pub(super) fn plan(full: bool, seeds: &[u64], profiles: &[LoadedLinkProfile]) -> Result<Json> {
    let policy = object([
        (
            "primary",
            Json::string("loopback/overlapping/4/total_idle_owner_rss_bytes"),
        ),
        (
            "direction",
            Json::string("lower_is_better_no_baseline_subtraction"),
        ),
        (
            "non_regression",
            Json::string("0,1: one serve/unserve owner; RSS and per-trial start and drain p95"),
        ),
        (
            "matched_control",
            Json::string("2,3,4: N fresh single-offer owners including fixed process costs"),
        ),
        (
            "model_diagnostics",
            Json::string("paired wave duration and sender bytes per profile; no gain test"),
        ),
        (
            "unsupported",
            Json::string("one-share control above one; no five-offer comparison"),
        ),
        ("min_pairs", Json::uint(FULL_ADR_MIN_SEEDS as u64)),
        ("min_relative_effect", Json::float(EFFECT)),
        (
            "bootstrap_resamples",
            Json::uint(DEFAULT_BOOTSTRAP_RESAMPLES as u64),
        ),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        ("wilcoxon_alpha", Json::float(WILCOXON_ALPHA)),
        ("p95_start_ns", Json::uint(START_NS)),
        ("p95_refusal_ns", Json::uint(REFUSE_NS)),
        ("p95_drained_withdrawal_ns", Json::uint(DRAIN_NS)),
        ("idle_seconds", Json::uint(IDLE_SECONDS)),
        ("max_idle_peer_bytes", Json::uint(0)),
        ("per_offer_allocation_bytes", Json::uint(BASE)),
        ("per_authorized_cid_bytes", Json::uint(PER_CID)),
        ("slots", Json::uint(SLOTS as u64)),
        ("catalog_bytes", Json::uint(CATALOG)),
        ("distinct_store_bytes", Json::uint(STORE)),
        ("separate_reader_cache_bytes", Json::uint(STORE)),
        ("preparation_bytes", Json::uint(128 << 20)),
        ("connections", Json::uint(CONNECTIONS as u64)),
        (
            "connections_per_offer",
            Json::uint(CONNECTIONS_PER_OFFER as u64),
        ),
        ("reads", Json::uint(READS as u64)),
        ("reads_per_offer", Json::uint(READS_PER_OFFER as u64)),
        ("requests_per_connection", Json::uint(64)),
        ("operation_seconds", Json::uint(30)),
        ("payload_buffers_bytes", Json::uint(33 << 20)),
        ("max_request_bytes", Json::uint(64 << 10)),
        ("max_reply_bytes", Json::uint(4 << 20)),
        ("max_simultaneous_reviews", Json::uint(1)),
        ("max_simultaneous_joins", Json::uint(1)),
        ("max_joined_reads", Json::uint(2)),
        ("local_control_exchanges", Json::uint(16)),
        ("ordinary_control_bytes", Json::uint(16 << 10)),
        ("ordinary_control_seconds", Json::uint(2)),
        ("baseline_ref", Json::Null),
        ("thresholds", Json::Null),
    ]);
    Ok(object([
        ("mode", Json::string(if full { "full" } else { "smoke" })),
        (
            "generator",
            Json::string("public-membership-v1/1MiB-shares-v1"),
        ),
        (
            "generator_sha256",
            Json::string(sha256_hex(include_bytes!("workload.rs"))),
        ),
        ("seeds", numbers(seeds)),
        (
            "seed_set",
            Json::string(if full {
                SuiteTier::Full.default_seed_set_id()
            } else {
                "first_smoke_seed"
            }),
        ),
        ("counts", numbers(&[0, 1, 2, 3, 4])),
        ("fifth", Json::string("refusal_only")),
        (
            "initial_state",
            Json::string(
                "fresh hosts, empty stores and reader caches; one independent reader after idle",
            ),
        ),
        (
            "loopback_idle_ms",
            Json::uint(if full {
                IDLE_SECONDS * 1000
            } else {
                SHORT_IDLE_MS
            }),
        ),
        (
            "link_profiles_sha256",
            Json::Object(
                profiles
                    .iter()
                    .map(|p| (p.config.name.clone(), Json::string(&p.sha256)))
                    .collect(),
            ),
        ),
        (
            "model",
            Json::string(
                "ADR 0039 simulation; broadband, dual fiber owners with alternating direct/Tor visitors",
            ),
        ),
        ("policy_sha256", Json::string(hash(&policy)?)),
        ("policy", policy),
    ]))
}

pub(super) fn numbers(values: &[u64]) -> Json {
    Json::Array(values.iter().copied().map(Json::uint).collect())
}

pub(super) fn delta(before: u64, after: u64) -> Result<Json> {
    Ok(Json::Number(JsonNumber::Int(
        (i128::from(after) - i128::from(before)).try_into()?,
    )))
}

impl Wave {
    pub(super) fn json(&self) -> Json {
        let rate = |n: u64, ns: u64| (ns > 0).then(|| n as f64 * 1e9 / ns as f64);
        let rates: Option<Vec<_>> = self
            .offers
            .iter()
            .map(|p| rate(p.bytes, p.elapsed_ns))
            .collect();
        let fairness = rates.map(|r| {
            r.iter().sum::<f64>().powi(2) / (r.len() as f64 * r.iter().map(|x| x * x).sum::<f64>())
        });
        let total = self.offers.iter().map(|p| p.bytes).sum();
        object([
            ("elapsed_ns", Json::uint(self.elapsed_ns)),
            (
                "bytes_per_second",
                Json::opt_float(rate(total, self.elapsed_ns)),
            ),
            ("jain_rate_fairness", Json::opt_float(fairness)),
            (
                "by_offer",
                Json::Array(
                    self.offers
                        .iter()
                        .enumerate()
                        .map(|(i, p)| {
                            object([
                                ("name", Json::string(workload::NAMES[i])),
                                ("verified_bytes", Json::uint(p.bytes)),
                                ("elapsed_ns", Json::uint(p.elapsed_ns)),
                                (
                                    "bytes_per_second",
                                    Json::opt_float(rate(p.bytes, p.elapsed_ns)),
                                ),
                            ])
                        })
                        .collect(),
                ),
            ),
        ])
    }
}

#[derive(Default)]
pub(super) struct Decision {
    pub missing: BTreeSet<&'static str>,
    pub missed: BTreeSet<&'static str>,
    primary: Option<Change>,
}

impl Decision {
    pub fn verdict(&self) -> &'static str {
        if !self.missed.is_empty() || self.primary == Some(Change::Regressed) {
            "negative"
        } else if self.missing.is_empty() && self.primary == Some(Change::Improved) {
            "advisory_gain"
        } else {
            "inconclusive"
        }
    }

    pub fn reasons(&self) -> Json {
        let names = |s: &BTreeSet<&str>| Json::Array(s.iter().copied().map(Json::string).collect());
        object([
            ("missing", names(&self.missing)),
            ("missed", names(&self.missed)),
            (
                "primary_test",
                self.primary
                    .map_or(Json::Null, |c| Json::string(c.as_str())),
            ),
        ])
    }
}

#[derive(Default)]
pub(super) struct Measurements {
    pub idle_rss: Option<u64>,
    pub start: Vec<u64>,
    pub start_wall: Vec<u64>,
    pub ordinary: Vec<u64>,
    pub stalled: Vec<u64>,
    pub refusal: Vec<u64>,
    pub dispatched: Vec<usize>,
}

impl Measurements {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn raw(&self) -> Json {
        object([
            ("total_idle_owner_rss_bytes", Json::opt_uint(self.idle_rss)),
            ("start_ns", numbers(&self.start)),
            ("start_including_process_ns", numbers(&self.start_wall)),
            ("ordinary_withdrawal_ns", numbers(&self.ordinary)),
            ("stalled_withdrawal_ns", numbers(&self.stalled)),
            ("refusal_ns", numbers(&self.refusal)),
        ])
    }
}

fn latencies(values: &[u64], bound: u64, label: &'static str, decision: &mut Decision) -> Json {
    if values.is_empty() {
        return Json::Null;
    }
    let p95 = nearest_rank_u64(values, 95).expect("measured commands");
    if p95 > bound {
        decision.missed.insert(label);
    }
    object([
        ("attempts", Json::uint(values.len() as u64)),
        ("p50_ns", Json::opt_uint(nearest_rank_u64(values, 50))),
        ("p95_ns", Json::uint(p95)),
        ("max_ns", Json::opt_uint(values.iter().copied().max())),
        ("within_p95_bound", Json::Bool(p95 <= bound)),
    ])
}

fn summary(rows: &[Measurements], decision: &mut Decision) -> Json {
    let commands = |field: fn(&Measurements) -> &Vec<u64>| {
        rows.iter().flat_map(field).copied().collect::<Vec<_>>()
    };
    object([
        (
            "start",
            latencies(&commands(|r| &r.start), START_NS, "start", decision),
        ),
        (
            "ordinary",
            latencies(
                &commands(|r| &r.ordinary),
                DRAIN_NS,
                "ordinary_withdrawal",
                decision,
            ),
        ),
        (
            "stalled",
            latencies(
                &commands(|r| &r.stalled),
                DRAIN_NS,
                "stalled_withdrawal",
                decision,
            ),
        ),
        (
            "refusal",
            latencies(
                &commands(|r| &r.refusal),
                REFUSE_NS,
                "full_refusal",
                decision,
            ),
        ),
    ])
}

pub(super) fn paired(
    profile: &str,
    metric: &str,
    a: &[Option<u64>],
    b: &[Option<u64>],
) -> Result<(Json, Change)> {
    if a.is_empty() || a.len() != b.len() || a.iter().chain(b).any(Option::is_none) {
        return Ok((Json::Null, Change::NotApplicable));
    }
    let (raw_kind, unit) = if matches!(metric, "idle_rss" | "sender_bytes") {
        (RawMetricKind::ScalarBytes, MetricUnit::Bytes)
    } else {
        (RawMetricKind::DurationNsMs, MetricUnit::Milliseconds)
    };
    let effect = DecimalBound::from_f64(EFFECT)?;
    let (Some(interval), Some(checks), result) = paired_raw_statistics(
        &RawPerSeedValues::U64(a.to_vec()),
        &RawPerSeedValues::U64(b.to_vec()),
        PairedTest {
            raw_kind,
            unit,
            direction: MetricDirection::LowerIsBetter,
            min_abs: None,
            min_rel: Some(&effect),
            resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
            bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
            scenario: "pw-e3",
            profile,
            dimension: "hosting_cost",
            metric,
        },
    ) else {
        return Err("inconsistent share pairs".into());
    };
    let differences = a
        .iter()
        .flatten()
        .zip(b.iter().flatten())
        .map(|(&x, &y)| delta(x, y))
        .collect::<Result<_>>()?;
    let median = nearest_rank_u64(&a.iter().flatten().copied().collect::<Vec<_>>(), 50)
        .expect("complete pairs");
    let (raw_unit, control) = if unit == MetricUnit::Milliseconds {
        ("ns", crate::scorecard::nanos_to_ms(median))
    } else {
        (unit.as_str(), median as f64)
    };
    Ok((
        object([
            ("pairs", Json::uint(checks.paired_seed_count as u64)),
            ("candidate_minus_control_raw", Json::Array(differences)),
            ("raw_unit", Json::string(raw_unit)),
            ("unit", Json::string(unit.as_str())),
            ("median", Json::float(interval.median_delta)),
            (
                "median_reduction_fraction",
                Json::opt_float((control > 0.0).then(|| -interval.median_delta / control)),
            ),
            ("ci95_low", Json::float(interval.ci95_low)),
            ("ci95_high", Json::float(interval.ci95_high)),
            ("wilcoxon_p", Json::float(checks.wilcoxon.p_value)),
            (
                "practical_threshold",
                Json::float(checks.practical_effect_threshold_raw),
            ),
            ("clears_effect", Json::Bool(checks.clears_practical_effect)),
        ]),
        result,
    ))
}

fn analysis(
    count: usize,
    primary: bool,
    rows: &[Vec<Measurements>; 2],
    decision: &mut Decision,
) -> Result<Json> {
    let [a, b] = rows;
    let control = summary(a, decision);
    let candidate = summary(b, decision);
    if a.iter()
        .map(|r| &r.dispatched)
        .ne(b.iter().map(|r| &r.dispatched))
    {
        decision.missing.insert("unmatched stalled request counts");
        return Ok(object([
            ("control", control),
            ("one_owner", candidate),
            ("matched", Json::Bool(false)),
        ]));
    }
    let pairs = |name: &str, metric: fn(&Measurements) -> Option<u64>| {
        paired(
            "loopback",
            name,
            &a.iter().map(metric).collect::<Vec<_>>(),
            &b.iter().map(metric).collect::<Vec<_>>(),
        )
    };
    let (rss, result) = pairs("idle_rss", |r| r.idle_rss)?;
    let (start, s) = pairs("start", |r| nearest_rank_u64(&r.start, 95))?;
    let (normal, n) = pairs("ordinary", |r| nearest_rank_u64(&r.ordinary, 95))?;
    let (stalled, t) = pairs("stalled", |r| nearest_rank_u64(&r.stalled, 95))?;
    if primary {
        decision.primary = Some(result);
    }
    if count <= 1 && [result, s, n, t].contains(&Change::Regressed) {
        decision.missed.insert("one_share_non_regression");
    }
    Ok(object([
        ("control", control),
        ("one_owner", candidate),
        ("matched", Json::Bool(true)),
        ("idle_rss_bytes", rss),
        ("start_p95", start),
        ("ordinary_withdrawal_p95", normal),
        ("stalled_withdrawal_p95", stalled),
    ]))
}

fn model_analysis(runs: &[Json], control: Arm, profiles: &[LoadedLinkProfile]) -> Result<Json> {
    let mut analysis = BTreeMap::new();
    for profile in profiles {
        let name = &profile.config.name;
        let mut bytes = [Vec::new(), Vec::new()];
        let mut times = [Vec::new(), Vec::new()];
        for run in runs {
            let arms = field(run, "arms")?;
            for (i, arm) in [control, Arm::Shared].iter().enumerate() {
                let row = field(field(field(arms, arm.name())?, "model")?, name)?;
                let total = field(field(row, "traffic")?, "total")?;
                bytes[i].push(Some(number(total, "sender_only_bytes")?));
                let transfer = field(row, "transfer")?;
                times[i].push(if transfer == &Json::Null {
                    None
                } else {
                    Some(number(transfer, "elapsed_ns")?)
                });
            }
        }
        analysis.insert(
            name.clone(),
            object([
                ("wave", paired(name, "wave", &times[0], &times[1])?.0),
                (
                    "sender_bytes",
                    paired(name, "sender_bytes", &bytes[0], &bytes[1])?.0,
                ),
            ]),
        );
    }
    Ok(Json::Object(analysis))
}

pub(super) fn replay(first: &(Json, String), duplicate: &(Json, String)) -> Result<()> {
    check(
        first == duplicate,
        "replay changed trace, traffic or result",
    )
}

pub(super) fn case(
    args: &Args,
    count: usize,
    shape: Layout,
    seeds: &[u64],
    profiles: &[LoadedLinkProfile],
    decision: &mut Decision,
) -> Result<Json> {
    check(
        !seeds.is_empty() && seeds.iter().collect::<BTreeSet<_>>().len() == seeds.len(),
        "duplicate or absent sample",
    )?;
    let control = if count < 2 {
        Arm::Single
    } else {
        Arm::Isolated
    };
    let primary = count == SLOTS && shape == Layout::Overlap;
    let mut rows = [Vec::new(), Vec::new()];
    let mut runs = Vec::new();
    for (i, &seed) in seeds.iter().enumerate() {
        let work = Workload::new(count, shape, seed)?;
        let workload = work.identity()?;
        let mut arms = BTreeMap::new();
        let order = if i % 2 == 0 {
            [control, Arm::Shared]
        } else {
            [Arm::Shared, control]
        };
        for arm in order {
            let mut model = BTreeMap::new();
            let mut expected = None;
            for profile in profiles {
                let first = simulation::run(&work, arm, profile).map_err(|e| {
                    format!("{} / {} / {seed}: {e}", arm.name(), profile.config.name)
                })?;
                simulation::run(&work, arm, profile)
                    .and_then(|second| replay(&first, &second))
                    .map_err(|e| {
                        format!(
                            "replay / {} / {} / {seed}: {e}",
                            arm.name(),
                            profile.config.name
                        )
                    })?;
                if let Some(previous) = expected.replace(first.1) {
                    check(
                        Some(previous) == expected,
                        "model answers differ across profiles",
                    )?;
                }

                model.insert(profile.config.name.clone(), first.0);
            }
            let local = match &args.local {
                None => Json::Null,
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                Some(local) => {
                    let (evidence, metrics, answers) =
                        machine::run(local, &work, arm, args.full, decision)
                            .map_err(|e| format!("loopback / {} / {seed}: {e}", arm.name()))?;
                    check(
                        Some(answers) == expected,
                        &format!("{} / {seed}: loopback and model disagree", arm.name()),
                    )?;
                    rows[usize::from(arm == Arm::Shared)].push(metrics);
                    evidence
                }
                #[cfg(not(any(target_os = "linux", target_os = "macos")))]
                Some(_) => return Err("unsupported loopback platform".into()),
            };
            arms.insert(
                arm.name().to_string(),
                object([
                    ("owners", Json::uint(arm.owners(count) as u64)),
                    ("replay_matched", Json::Bool(true)),
                    ("model", Json::Object(model)),
                    ("loopback", local),
                ]),
            );
        }
        runs.push(object([
            ("seed", Json::uint(seed)),
            (
                "order",
                Json::Array(order.map(|a| Json::string(a.name())).into()),
            ),
            ("workload_sha256", Json::string(hash(&workload)?)),
            ("workload", workload),
            ("arms", Json::Object(arms)),
        ]));
    }
    let analysis = if args.local.is_some() {
        analysis(count, primary, &rows, decision)?
    } else {
        decision.missing.insert("loopback_not_requested");
        Json::Null
    };
    Ok(object([
        ("count", Json::uint(count as u64)),
        ("layout", Json::string(shape.name())),
        ("primary", Json::Bool(primary)),
        ("control", Json::string(control.name())),
        (
            "one_share_control",
            Json::string(if count > 1 {
                "unsupported"
            } else {
                "non_regression_only"
            }),
        ),
        (
            "fifth_request",
            Json::string(if count == SLOTS {
                "one_owner_refusal_only"
            } else {
                "not_applicable"
            }),
        ),
        ("pairs", Json::uint(seeds.len() as u64)),
        ("replays_counted", Json::uint(0)),
        ("model_analysis", model_analysis(&runs, control, profiles)?),
        ("runs", Json::Array(runs)),
        ("loopback_analysis", analysis),
    ]))
}

#[cfg(test)]
#[test]
fn only_the_primary_can_win_and_a_stalled_tail_or_missing_counter_blocks_it() -> Result<()> {
    let trials = |rss, stalled| {
        (0..FULL_ADR_MIN_SEEDS)
            .map(|_| Measurements {
                idle_rss: Some(rss),
                stalled: vec![stalled],
                ..Measurements::default()
            })
            .collect()
    };
    let rows = [trials(10_000, DRAIN_NS), trials(8_000, DRAIN_NS)];
    let mut decision = Decision::default();
    analysis(3, false, &rows, &mut decision)?;
    assert_eq!(decision.verdict(), "inconclusive");
    analysis(4, true, &rows, &mut decision)?;
    assert_eq!(decision.verdict(), "advisory_gain");
    decision.missing.insert("live allocations");
    assert_eq!(decision.verdict(), "inconclusive");
    let mut missed = Decision::default();
    analysis(
        4,
        true,
        &[trials(10_000, 1), trials(8_000, DRAIN_NS + 1)],
        &mut missed,
    )?;
    assert_eq!(missed.verdict(), "negative");
    Ok(())
}
