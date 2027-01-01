//! Keep one value per trial ID per checkpoint. In particular, neither the
//! sixteen accesses in a pattern nor secondary owner lifetimes increase n.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use sha2::Digest;

use super::super::report::paired;
use super::resources::{Growth, LIVE, RESIDENT, RSS_LIMIT, Snapshot, TIME_LIMIT, field, number};
use super::run::Sample;
use super::{
    Args, Arm, CONTROL, Error, Json, LARGE_CATALOG, Limits, Mode, STRESS, check, hash, object,
};
use crate::compare::{DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED};
use crate::config::sha256_hex;
use crate::scorecard::{is_percentile_censored, nearest_rank_u64};

const MS: u64 = 1_000_000;

pub(super) fn plan(
    args: &Args,
    counts: &[u32],
    seeds: &[u64],
    identities: &[Json],
) -> Result<Json, Error> {
    let limits = Limits::default();
    Ok(object([
        ("id", Json::string("scm-4-v1")),
        ("mode", Json::string(&args.mode)),
        (
            "reference",
            Json::string("Apple M5 Max, 18 cores, 128 GiB, macOS 26.7.4, quiet, on power"),
        ),
        ("environment", Json::string("machine_loopback")),
        (
            "modes",
            Json::Array(vec![Json::string("host"), Json::string("standalone")]),
        ),
        (
            "order",
            Json::string("alternate_control_first_then_catalog_first"),
        ),
        (
            "counts",
            Json::Array(counts.iter().map(|&v| Json::uint(v.into())).collect()),
        ),
        (
            "ordered_trial_ids",
            Json::Array(seeds.iter().copied().map(Json::uint).collect()),
        ),
        ("repetitions", Json::uint(seeds.len() as u64)),
        ("idle_ms", Json::uint(args.idle().as_millis() as u64)),
        (
            "access_pause_ms",
            Json::uint(args.pause().as_millis() as u64),
        ),
        (
            "workload_sha256",
            Json::string(hash(&Json::Array(identities.to_vec()))?),
        ),
        (
            "driver_sha256",
            Json::string(sha256_hex(
                concat!(
                    include_str!("run.rs"),
                    include_str!("driver.rs"),
                    include_str!("driver/navigation.rs"),
                    include_str!("process.rs"),
                    include_str!("wire.rs")
                )
                .as_bytes(),
            )),
        ),
        ("control_slots", Json::uint(CONTROL.into())),
        ("join_permits", Json::uint(1)),
        ("read_permits", Json::uint(2)),
        ("raw_cache_bytes", Json::uint(limits.cache_bytes as u64)),
        ("share_store_bytes", Json::uint(16 << 20)),
        ("catalog_bytes", Json::uint(limits.catalog_bytes as u64)),
        (
            "bookkeeping_bytes",
            Json::uint(limits.bookkeeping_bytes as u64),
        ),
        ("reserved_work_bytes", Json::uint(limits.work_bytes as u64)),
        ("join_bytes", Json::uint(32 << 20)),
        ("per_read_bytes", Json::uint(576 << 20)),
        ("control_exchanges", Json::uint(16)),
        ("control_body_bytes", Json::uint(16 << 10)),
        ("control_buffer_budget_bytes", Json::uint(256 << 10)),
        ("alias_page_names", Json::uint(128)),
        ("stress_catalog_bytes", Json::uint(LARGE_CATALOG as u64)),
        ("stress_rss_bytes", Json::uint(RSS_LIMIT)),
        ("stress_seconds", Json::uint(TIME_LIMIT.as_secs())),
        ("live_bytes_per_binding", Json::uint(LIVE)),
        ("resident_bytes_per_binding", Json::uint(RESIDENT)),
        (
            "p95_limits_ns",
            Json::Object(
                checkpoints(2)
                    .into_iter()
                    .map(|(name, bound)| (name, Json::opt_uint(bound)))
                    .collect(),
            ),
        ),
        ("matched_relative_percent", Json::uint(10)),
        ("matched_min_ns", Json::uint(5 * MS)),
        ("matched_lookup_min_ns", Json::uint(MS / 10)),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        (
            "bootstrap_resamples",
            Json::uint(DEFAULT_BOOTSTRAP_RESAMPLES as u64),
        ),
        ("baseline_ref", Json::Null),
        ("thresholds", Json::Null),
    ]))
}

fn counts(map: &BTreeMap<String, u64>) -> Json {
    Json::Object(
        map.iter()
            .map(|(k, &v)| (k.clone(), Json::uint(v)))
            .collect(),
    )
}

impl Sample {
    fn observation(&self, requested: u32) -> Json {
        let reason = self
            .failure
            .as_deref()
            .or(self.stop)
            .or_else(|| STRESS.contains(&requested).then_some("requested_reached"));
        let outcome = if self.failure.is_some() {
            "failed"
        } else if self.stop.is_some() {
            "truncated"
        } else {
            "measured"
        };
        object([
            ("arm", Json::string(self.arm.label())),
            ("trial_id", Json::uint(self.seed)),
            ("requested", Json::uint(requested.into())),
            ("verified_joins", Json::uint(self.verified.into())),
            (
                "catalog_budget_bytes",
                Json::uint(self.limits.catalog_bytes as u64),
            ),
            ("outcome", Json::string(outcome)),
            ("stop_reason", reason.map_or(Json::Null, Json::string)),
            ("wall_ns", Json::uint(self.wall_ns)),
            (
                "guard_peak_sum_bytes",
                Json::opt_uint((self.guarded_peak != 0).then_some(self.guarded_peak)),
            ),
            ("timings_ns", counts(&self.times)),
            ("pre_idle", self.pre_idle.clone().unwrap_or(Json::Null)),
            (
                "fault_owner_counters",
                Json::Object(self.fault_counters.clone()),
            ),
            (
                "index_comparisons",
                if self.arm == Arm::Catalog {
                    counts(&self.comparisons)
                } else {
                    Json::Null
                },
            ),
            (
                "unsupported",
                Json::Object(
                    self.unsupported
                        .iter()
                        .map(|(&k, &v)| (k.into(), Json::string(v)))
                        .collect(),
                ),
            ),
            (
                "resources",
                Json::Object(
                    self.snapshots
                        .iter()
                        .map(|(&k, v)| (k.into(), v.json()))
                        .collect(),
                ),
            ),
            (
                "counters_complete",
                Json::Bool(
                    !self.snapshots.is_empty() && self.snapshots.values().all(Snapshot::complete),
                ),
            ),
            (
                "growth",
                self.growth.as_ref().map_or(Json::Null, Growth::json),
            ),
            (
                "traffic",
                Json::Object(
                    self.traffic
                        .iter()
                        .map(|(&k, v)| (k.into(), v.json()))
                        .collect(),
                ),
            ),
            ("peak_waiting", Json::uint(self.peak_waiting as u64)),
            ("cold_setup_evictions", Json::uint(self.cold_evictions)),
            ("refetches", Json::uint(self.refetches)),
            ("outcomes", counts(&self.outcomes)),
            ("reader_progress", Json::Array(self.progress.clone())),
            (
                "checked_trace_sha256",
                Json::string(format!("{:x}", self.trace.clone().finalize())),
            ),
        ])
    }
}

pub(super) fn supported(arm: Arm, n: u32, key: &str) -> Option<&'static str> {
    if arm == Arm::Catalog {
        return None;
    }
    if n > CONTROL {
        return Some("eight_slot_limit");
    }
    if key.starts_with("detail") {
        return Some("no_control_reader_detail");
    }
    if key.starts_with("first_128") {
        return Some("no_control_paged_listing");
    }
    if key.starts_with("root_") {
        return Some("no_control_root_lookup_without_admission");
    }
    None
}

fn unsupported(reason: &str) -> Json {
    object([
        ("qualification", Json::string("unsupported")),
        ("reason", Json::string(reason)),
        ("p50", Json::Null),
        ("p95", Json::Null),
    ])
}

pub(super) fn spread(values: &[u64], expected: usize) -> Json {
    let censored = |rank| is_percentile_censored(values.len() as u64, expected as u64, rank);
    let percentile = |rank| {
        if censored(rank) {
            Json::Null
        } else {
            Json::opt_uint(nearest_rank_u64(values, rank))
        }
    };
    object([
        ("eligible", Json::uint(expected as u64)),
        ("completed", Json::uint(values.len() as u64)),
        (
            "outcome",
            Json::string(if values.is_empty() {
                "missing"
            } else if censored(95) {
                "censored"
            } else {
                "measured"
            }),
        ),
        (
            "reason",
            if censored(95) {
                Json::string("insufficient_completions")
            } else {
                Json::Null
            },
        ),
        ("min", Json::opt_uint(values.iter().min().copied())),
        ("p25", percentile(25)),
        ("p50", percentile(50)),
        ("p75", percentile(75)),
        ("p95", percentile(95)),
        ("worst", Json::opt_uint(values.iter().max().copied())),
    ])
}

fn checkpoints(n: u32) -> BTreeMap<String, Option<u64>> {
    let mut keys = BTreeMap::new();
    for key in ["startup", "initialization", "population"] {
        keys.insert(key.into(), None);
    }
    for key in ["status", "first_128", "all_aliases", "shutdown_idle"] {
        keys.insert(
            key.into(),
            match key {
                "shutdown_idle" => Some(1000 * MS),
                "all_aliases" => None,
                _ => Some(100 * MS),
            },
        );
    }
    if n > 0 {
        for key in [
            "detail",
            "status_stalled",
            "detail_stalled",
            "first_128_stalled",
        ] {
            keys.insert(key.into(), Some(100 * MS));
        }
        for key in ["open_cold", "leave", "leave_stalled", "join"] {
            keys.insert(key.into(), Some(250 * MS));
        }
        keys.insert("open_warm".into(), Some(50 * MS));
        keys.insert("shutdown_active".into(), Some(1000 * MS));
        keys.insert("shutdown_drained".into(), Some(1000 * MS));
        if n >= 2 {
            keys.insert("burst_status".into(), Some(100 * MS));
        }
    }
    for index in ["alias", "root"] {
        if n == 0 {
            keys.insert(format!("{index}_miss_empty"), Some(MS));
        } else {
            for state in ["cold", "warm"] {
                for hit in ["hit", "miss"] {
                    keys.insert(format!("{index}_{hit}_{state}"), Some(MS));
                }
            }
        }
    }
    keys
}

fn samples(trials: &[Sample], arm: Arm, key: &str) -> Vec<u64> {
    trials
        .iter()
        .filter(|s| s.arm == arm && s.failure.is_none())
        .filter_map(|s| s.times.get(key).copied())
        .collect()
}

fn timing(
    mode: Mode,
    n: u32,
    expected: usize,
    trials: &[Sample],
    key: &str,
    limit: Option<u64>,
) -> Result<Json, Error> {
    let control = samples(trials, Arm::Eight, key);
    let catalog = samples(trials, Arm::Catalog, key);
    let missing = supported(Arm::Eight, n, key);
    let complete = missing.is_none() && control.len() == expected && catalog.len() == expected;
    let pair = if complete {
        paired(mode.label(), &format!("scm4_{n}"), key, &control, &catalog)?
    } else {
        Json::Null
    };
    let p95 = |v: &[u64]| {
        if is_percentile_censored(v.len() as u64, expected as u64, 95) {
            None
        } else {
            nearest_rank_u64(v, 95)
        }
    };
    let reference = p95(&control);
    let candidate = p95(&catalog);
    let allowance = if key.starts_with("alias_") || key.starts_with("root_") {
        MS / 10
    } else {
        5 * MS
    };
    let matched_limit = reference
        .filter(|_| complete && limit.is_some())
        .map(|v| v.saturating_add(allowance.max(v / 10)));
    let verdict = |threshold: Option<u64>| {
        candidate
            .zip(threshold)
            .map_or(Json::Null, |(v, t)| Json::Bool(v <= t))
    };
    Ok(object([
        (
            "control",
            missing.map_or_else(|| spread(&control, expected), unsupported),
        ),
        ("catalog", spread(&catalog, expected)),
        ("limit_ns", Json::opt_uint(limit)),
        ("catalog_within_limit", verdict(limit)),
        ("matched_limit_ns", Json::opt_uint(matched_limit)),
        ("within_matched_tolerance", verdict(matched_limit)),
        ("paired_delta", pair),
        (
            "pair_reason",
            if complete {
                Json::Null
            } else {
                Json::string(missing.unwrap_or("incomplete_pairs"))
            },
        ),
    ]))
}

pub(super) fn heading(args: &Args, revision: &str, seeds: &[u64]) -> String {
    format!(
        "# SCM-4 {} (advisory, non-qualifying)\n\n{}; {}; `{revision}`. Trial IDs {seeds:?}. Idle {} ms. \
        Times are p50/p95 in microseconds. A dash is not a zero. Above eight the control is unsupported. \
        Missing live heap or other required evidence prevents qualification.\n\n\
        | Owner | Requested | Arm | Completed | Cold | Warm | Status | Worst idle/peak RSS (B) | Worst live/RSS per binding (B) | CPU p50 (us) | Unavailable or failed |\n\
        | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n",
        args.mode,
        args.hardware,
        args.rustc,
        args.idle().as_millis()
    )
}

pub(super) fn footnotes(
    md: &mut String,
    plan: &str,
    owner: &str,
    inputs: &[Json],
) -> Result<(), Error> {
    writeln!(md, "\nPlan `{plan}`; trial executable `{owner}`.\n")?;
    writeln!(
        md,
        "| Generated (not joined) | Fixture SHA-256 | Operations SHA-256 |\n| ---: | --- | --- |"
    )?;
    for identity in inputs {
        let digest = |key| -> Result<&str, Error> {
            field(identity, key)?
                .as_str()
                .ok_or("no workload digest".into())
        };
        writeln!(
            md,
            "| {} | `{}` | `{}` |",
            number(identity, "synthetic_metadata")?,
            digest("fixture_sha256")?,
            digest("operations_sha256")?
        )?;
    }
    writeln!(
        md,
        "\nOne verifier, two reads, 16 MiB each for catalog, cache bookkeeping, raw bytes and independent offer. \
        Stress only: 1 GiB metadata retry after refusal, 4 GiB aggregate peak RSS or 30 minutes per probe. No change to eight joins."
    )?;
    Ok(())
}

pub(super) fn summarize(
    mode: Mode,
    n: u32,
    seeds: &[u64],
    trials: &[Sample],
    md: &mut String,
) -> Result<Json, Error> {
    let stress = STRESS.contains(&n);
    let mut timings = BTreeMap::new();
    let mut memory = BTreeMap::new();
    for arm in [Arm::Eight, Arm::Catalog] {
        let rows: Vec<_> = trials.iter().filter(|t| t.arm == arm).collect();
        if let Some(reason) = supported(arm, n, "") {
            check(rows.is_empty(), "unexpected unsupported trial")?;
            memory.insert(arm.label().into(), unsupported(reason));
            continue;
        }
        if stress {
            for t in rows {
                writeln!(
                    md,
                    "| {} | {n} | catalog / {} MiB | {}/{}: {} | - | - | - | -/{} | - | - | {} |",
                    mode.label(),
                    t.limits.catalog_bytes >> 20,
                    t.verified,
                    n,
                    t.failure
                        .as_deref()
                        .or(t.stop)
                        .unwrap_or("requested reached; stress only"),
                    t.guarded_peak,
                    t.snapshots
                        .values()
                        .flat_map(|s| &s.missing)
                        .copied()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect::<Vec<_>>()
                        .join(", ")
                )?;
            }
            continue;
        }
        check(
            rows.iter().map(|t| t.seed).eq(seeds.iter().copied()),
            "missing or duplicate trial ID",
        )?;
        let mut idle = Vec::new();
        let mut peak = Vec::new();
        let mut cpu = Vec::new();
        let mut live = Vec::new();
        let mut resident = Vec::new();
        let mut issues = BTreeSet::new();
        for t in &rows {
            issues.extend(t.snapshots.values().flat_map(|s| &s.missing).copied());
            issues.extend(t.failure.as_deref());
            if t.failure.is_some() {
                continue;
            }
            if let Some(g) = &t.growth
                && n != 0
            {
                live.extend(g.live.map(|v| v.div_ceil(n.into())));
                resident.extend(g.resident.map(|v| v.div_ceil(n.into())));
            }
            if let Some(s) = t.snapshots.get("idle") {
                idle.extend(s.rss);
            }
            if let Some(s) = t.snapshots.get(if n == 0 { "idle" } else { "after_leave" }) {
                peak.push(number(&s.stats, "peak_rss_bytes")?);
                cpu.push(number(&s.stats, "cpu_us")?);
            }
        }
        let display = |key| {
            let values = samples(trials, arm, key);
            let rank = |p| {
                if is_percentile_censored(values.len() as u64, seeds.len() as u64, p) {
                    "-".into()
                } else {
                    format!(
                        "{:.1}",
                        nearest_rank_u64(&values, p).expect("uncensored") as f64 / 1000.
                    )
                }
            };
            format!("{}/{}", rank(50), rank(95))
        };
        let worst = |v: &[u64]| v.iter().max().map_or_else(|| "-".into(), u64::to_string);
        let cpu_p50 = if is_percentile_censored(cpu.len() as u64, seeds.len() as u64, 50) {
            "-".into()
        } else {
            nearest_rank_u64(&cpu, 50).map_or_else(|| "-".into(), |v| v.to_string())
        };
        let failed = rows.iter().filter(|t| t.failure.is_some()).count();
        writeln!(
            md,
            "| {} | {n} | {} | {}/{} | {} | {} | {} | {}/{} | {}/{} | {} | {} |",
            mode.label(),
            arm.label(),
            rows.len() - failed,
            seeds.len(),
            display("open_cold"),
            display("open_warm"),
            display("status"),
            worst(&idle),
            worst(&peak),
            worst(&live),
            worst(&resident),
            cpu_p50,
            issues.into_iter().collect::<Vec<_>>().join(", ")
        )?;
        memory.insert(
            arm.label().into(),
            object([
                ("idle_rss_bytes", spread(&idle, seeds.len())),
                ("peak_rss_bytes", spread(&peak, seeds.len())),
                ("owner_cpu_us", spread(&cpu, seeds.len())),
                (
                    "live_bytes_per_binding_ceiling",
                    if n == 0 {
                        unsupported("empty_population")
                    } else {
                        spread(&live, seeds.len())
                    },
                ),
                (
                    "resident_bytes_per_binding_ceiling",
                    if n == 0 {
                        unsupported("empty_population")
                    } else {
                        spread(&resident, seeds.len())
                    },
                ),
                ("failures", Json::uint(failed as u64)),
            ]),
        );
    }
    let mut traffic = Vec::new();
    if !stress {
        for (key, limit) in checkpoints(n) {
            timings.insert(
                key.clone(),
                timing(mode, n, seeds.len(), trials, &key, limit)?,
            );
        }
        if n <= CONTROL {
            for &seed in seeds {
                let find = |arm| {
                    trials
                        .iter()
                        .find(|t| t.seed == seed && t.arm == arm && t.failure.is_none())
                };
                let within = match (find(Arm::Eight), find(Arm::Catalog)) {
                    (Some(a), Some(b)) => {
                        let bytes = |sample: &Sample| {
                            ["reads", "late"]
                                .iter()
                                .filter_map(|k| sample.traffic.get(k))
                                .map(|t| t.sent + t.received)
                                .sum::<u64>()
                        };
                        Json::Bool(
                            b.traffic["reads"].requests <= a.traffic["reads"].requests
                                && bytes(b) <= bytes(a),
                        )
                    }
                    _ => Json::Null,
                };
                traffic.push(object([
                    ("trial_id", Json::uint(seed)),
                    ("no_extra_read_requests_or_bytes", within),
                ]));
            }
        }
    }
    Ok(object([
        ("owner", Json::string(mode.label())),
        (
            "control",
            supported(Arm::Eight, n, "").map_or_else(|| Json::string("supported"), unsupported),
        ),
        ("stress_probe", Json::Bool(stress)),
        (
            "trials",
            Json::Array(trials.iter().map(|s| s.observation(n)).collect()),
        ),
        ("summary_ns", Json::Object(timings)),
        ("resources", Json::Object(memory)),
        ("matched_traffic", Json::Array(traffic)),
    ]))
}
