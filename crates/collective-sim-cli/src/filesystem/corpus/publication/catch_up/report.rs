//! One paired observation per seed. Dropped notices, private saves, calls,
//! independent readers and replays never enlarge the sample.

use std::path::Path;

use collective_sim::HostConfig;
use collective_transport::{DEFAULT_CALL_TIMEOUT, TransportKind};

use super::super::GENESIS;
use super::super::fixture::POST;
use super::{
    Arm, BUDGET, Batch, Call, Case, Error, Fault, Json, MAX_CALLS, MAX_HEADS, MAX_TEMP, MAX_TIME,
    MAX_TREE_OBJECTS, MAX_WIRE, Run, Trial, object, run, sha256_hex,
};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, DecimalBound, MetricDirection, MetricUnit,
    PairedTest, RawMetricKind, RawPerSeedValues, StatisticalClassification as Class,
    WILCOXON_ALPHA, paired_raw_statistics,
};
use crate::evidence::save;
use crate::filesystem::corpus::{DATA_SEED, VERSION, build_fingerprint, graph::Profile, hash};
use crate::read_sim::{COHORT, Links, PROFILES};
use crate::scorecard::{ScalarU64MetricSummary, is_percentile_censored, nearest_rank_u64};
use crate::suite::DEFAULT_FULL_ADR_SEEDS;

const EFFECT: f64 = 0.05;
const DAYS: [u64; 2] = [1, 90];
const MISSED: [usize; 3] = [1, 4, 90];
const FAULTS: [Fault; 10] = [
    Fault::Intermediate,
    Fault::Root,
    Fault::Proof,
    Fault::Policy,
    Fault::Stale,
    Fault::Conflict,
    Fault::BadSignature,
    Fault::Corrupt,
    Fault::Retry,
    Fault::MidRead,
];

fn cases() -> impl Iterator<Item = Case> {
    let available = DAYS.into_iter().flat_map(|days| {
        MISSED.map(move |missed| Case {
            days,
            missed,
            skipped: 0,
            fault: Fault::Available,
        })
    });
    available.chain(FAULTS.map(|fault| Case {
        days: 90,
        missed: 4,
        skipped: 0,
        fault,
    }))
}

fn policy() -> Json {
    object([
        (
            "cases",
            Json::Array(cases().map(|c| Json::string(c.name())).collect()),
        ),
        ("layout", Json::string(Profile::Flat.id())),
        ("genesis_sha256", Json::string(sha256_hex(GENESIS))),
        ("cohort", Json::string(COHORT)),
        ("request", Json::string(POST)),
        (
            "cache",
            Json::string("same complete P1 fixed pin; opportunistic cache, no rolling consent"),
        ),
        (
            "absence",
            Json::string("sleep from zero through all notices; one open on return"),
        ),
        (
            "verification",
            Json::string(
                "pinned genesis; one endorsed rotation, P1 refresh, signed predecessors and bare public parents",
            ),
        ),
        (
            "order",
            Json::string(
                "fixed P1; follow newest path; every complete tree oldest first, then requested page",
            ),
        ),
        (
            "private_controls",
            Json::string("0 and 2 skipped saves before P2; require identical reader observations"),
        ),
        ("store_bytes_per_host", Json::uint(BUDGET)),
        ("max_heads", Json::uint(MAX_HEADS as u64)),
        ("max_objects_per_tree", Json::uint(MAX_TREE_OBJECTS as u64)),
        ("max_requests", Json::uint(MAX_CALLS as u64)),
        ("max_wire_bytes", Json::uint(MAX_WIRE)),
        ("max_temporary_bytes", Json::uint(MAX_TEMP as u64)),
        ("max_elapsed_ns", Json::uint(MAX_TIME.0)),
        ("call_timeout_ns", Json::uint(DEFAULT_CALL_TIMEOUT.0)),
        ("max_get_retries_per_peer", Json::uint(1)),
        ("redirects_permitted", Json::Bool(false)),
        ("paused_prefix_bytes", Json::uint(super::PAUSED_PREFIX)),
        (
            "primary",
            Json::string(
                "90d-90public-available; follow minus every sender bytes; both current on every seed, separately on both profiles",
            ),
        ),
        ("min_relative_saving", Json::float(EFFECT)),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        (
            "bootstrap_resamples",
            Json::uint(DEFAULT_BOOTSTRAP_RESAMPLES as u64),
        ),
        ("wilcoxon_alpha", Json::float(WILCOXON_ALPHA)),
    ])
}

struct Sample {
    run: Run,
    traces: [String; 2],
}

struct Pair {
    seed: u64,
    fixed: Sample,
    follow: Sample,
    every: Sample,
}

impl Pair {
    fn measure(
        trials: &[Trial; 2],
        seed: u64,
        config: &HostConfig,
        transport: TransportKind,
    ) -> Result<Self, Error> {
        let sample = |arm| -> Result<Sample, Error> {
            let replay = |trial| -> Result<_, Error> {
                let first = run(trial, seed, config, transport, arm)?;
                if first != run(trial, seed, config, transport, arm)? {
                    return Err(
                        format!("{arm:?}: duplicate-seed trace or measurement drift").into(),
                    );
                }
                Ok(first)
            };
            let (run, a) = replay(&trials[0])?;
            let (extra, b) = replay(&trials[1])?;
            if run != extra {
                return Err("private saves changed a reader observation".into());
            }
            Ok(Sample {
                run,
                traces: [a, b],
            })
        };
        let fixed = sample(Arm::Fixed)?;
        let follow = sample(Arm::Follow)?;
        let every = sample(Arm::Every)?;
        let n = follow.run.metadata.requests as usize;
        if [&follow, &every]
            .iter()
            .any(|s| s.run.initial != fixed.run.initial || s.run.schedule != fixed.run.schedule)
            || follow.run.metadata != every.run.metadata
            || follow.run.calls[..n] != every.run.calls[..n]
        {
            return Err("unpaired cache, schedule or proof work".into());
        }
        Ok(Self {
            seed,
            fixed,
            follow,
            every,
        })
    }

    fn json(&self) -> Json {
        object([
            ("seed", Json::uint(self.seed)),
            ("fixed", self.fixed.json()),
            ("follow", self.follow.json()),
            ("every", self.every.json()),
        ])
    }
}

fn charges(batch: &Batch) -> Json {
    object([
        ("traffic", batch.details.clone()),
        ("unavailable_requests", Json::uint(batch.not_found as u64)),
        (
            "unavailable_sender_bytes",
            Json::uint(batch.not_found_wire.tx_bytes),
        ),
    ])
}

impl Sample {
    fn json(&self) -> Json {
        let r = &self.run;
        object([
            (
                "trace_sha256_by_private_control",
                Json::Array(self.traces.each_ref().map(Json::string).into()),
            ),
            ("outcome", Json::string(r.outcome.name())),
            (
                "verified_floor",
                Json::Array(vec![
                    Json::uint(r.floor.policy_seq),
                    Json::uint(r.floor.seq),
                ]),
            ),
            ("intended_page_verified", Json::Bool(r.ttfp().is_some())),
            ("selected", Json::uint(r.selected)),
            ("root", Json::string(r.root.to_text())),
            ("page_sha256", Json::string(&r.page_hash)),
            (
                "resumed_p1_sha256",
                r.resumed_hash.as_ref().map_or(Json::Null, Json::string),
            ),
            ("publications_behind", Json::uint(r.behind)),
            ("latest_usable_ns", Json::opt_uint(r.usable_ns)),
            ("ttfp_ns", Json::opt_uint(r.ttfp())),
            (
                "fallback_page_ns",
                Json::opt_uint(r.ttfp().is_none().then_some(r.elapsed_ns)),
            ),
            ("requests", Json::uint(r.calls.len() as u64)),
            ("wire_bytes", Json::uint(r.tx())),
            ("metadata", charges(&r.metadata)),
            ("content", charges(&r.content)),
            ("reused_bytes", Json::uint(r.reused)),
            ("peak_temporary_bytes", Json::uint(r.peak as u64)),
            ("retained_bytes", Json::uint(r.retained.live_bytes())),
            ("flushed_bytes", Json::uint(r.retained.durable_bytes())),
            ("metadata_bytes", Json::uint(r.retained.live_metadata_bytes)),
            ("pinned_cids", Json::uint(r.retained.pinned_count)),
            ("new_offline_claim", Json::Bool(false)),
        ])
    }
}

fn latencies(completions: &[u64], attempts: u64) -> Json {
    let verified = completions.len() as u64;
    let censored = |p| is_percentile_censored(verified, attempts, p);
    let rank = |p| {
        if censored(p) {
            Json::Null
        } else {
            Json::opt_uint(nearest_rank_u64(completions, p))
        }
    };
    object([
        ("attempts", Json::uint(attempts)),
        ("verified", Json::uint(verified)),
        ("fallback", Json::uint(attempts - verified)),
        (
            "success_rate",
            Json::float(verified as f64 / attempts as f64),
        ),
        ("ttfp_p50_ns", rank(50)),
        ("ttfp_p25_ns", rank(25)),
        ("ttfp_p75_ns", rank(75)),
        ("ttfp_p50_censored", Json::Bool(censored(50))),
        ("ttfp_p95_ns", rank(95)),
        ("ttfp_p95_censored", Json::Bool(censored(95))),
    ])
}

fn summary(pairs: &[Pair], arm: fn(&Pair) -> &Sample) -> Result<Json, Error> {
    let first = &arm(pairs.first().ok_or("no catch-up results")?).run;
    let mut times = Vec::new();
    for pair in pairs {
        let run = &arm(pair).run;
        if run.calls != first.calls
            || run.initial != first.initial
            || run.schedule != first.schedule
        {
            return Err("changed request script, calendar or cache within a cell".into());
        }
        times.extend(run.ttfp());
    }
    let cost = |get: fn(&Run) -> Option<u64>| {
        let stats =
            ScalarU64MetricSummary::from_per_seed(pairs.iter().map(|p| get(&arm(p).run)).collect());
        let worst = pairs.iter().find(|p| get(&arm(p).run) == stats.worst);
        object([
            ("p25", Json::opt_uint(stats.p25)),
            ("median", Json::opt_uint(stats.median)),
            ("p75", Json::opt_uint(stats.p75)),
            ("worst", Json::opt_uint(stats.worst)),
            ("worst_seed", Json::opt_uint(worst.map(|p| p.seed))),
        ])
    };
    let worst = pairs
        .iter()
        .max_by_key(|p| arm(p).run.elapsed_ns)
        .ok_or("no timing evidence")?;
    Ok(object([
        ("reads", latencies(&times, pairs.len() as u64)),
        (
            "ordered_requests",
            Json::Array(first.calls.iter().map(Call::json).collect()),
        ),
        ("wire_bytes", cost(|r| Some(r.tx()))),
        ("requests", cost(|r| Some(r.calls.len() as u64))),
        ("retained_bytes", cost(|r| Some(r.retained.live_bytes()))),
        ("peak_temporary_bytes", cost(|r| Some(r.peak as u64))),
        ("publications_behind", cost(|r| Some(r.behind))),
        ("latest_usable_ns", cost(|r| r.usable_ns)),
        ("slowest_page_seed", Json::uint(worst.seed)),
        (
            "slowest_page_including_fallback_ns",
            Json::uint(arm(worst).run.elapsed_ns),
        ),
    ]))
}

fn comparison(pairs: &[Pair], case: &str, profile: &str) -> Result<(Json, Class), Error> {
    let worst = pairs
        .iter()
        .max_by_key(|p| i128::from(p.follow.run.tx()) - i128::from(p.every.run.tx()))
        .ok_or("missing paired measurements")?;
    let complete = pairs.iter().all(|p| {
        [&p.follow, &p.every]
            .iter()
            .all(|s| s.run.behind == 0 && s.run.ttfp().is_some())
    });
    let mut class = Class::NotApplicable;
    let mut test = Json::Null;
    if complete {
        let raw = |arm: fn(&Pair) -> &Sample| {
            RawPerSeedValues::U64(pairs.iter().map(|p| Some(arm(p).run.tx())).collect())
        };
        let effect = DecimalBound::from_f64(EFFECT)?;
        let (Some(delta), Some(checks), result) = paired_raw_statistics(
            &raw(|p| &p.every),
            &raw(|p| &p.follow),
            PairedTest {
                raw_kind: RawMetricKind::ScalarBytes,
                unit: MetricUnit::Bytes,
                direction: MetricDirection::LowerIsBetter,
                min_abs: None,
                min_rel: Some(&effect),
                resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
                bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
                scenario: case,
                profile,
                dimension: "catch_up",
                metric: "wire_bytes",
            },
        ) else {
            return Err("missing paired wire evidence".into());
        };
        class = result;
        test = object([
            ("median_delta_bytes", Json::float(delta.median_delta)),
            (
                "practical_threshold_bytes",
                Json::float(checks.practical_effect_threshold_raw),
            ),
            ("ci95_low", Json::float(delta.ci95_low)),
            ("ci95_high", Json::float(delta.ci95_high)),
            ("wilcoxon_p_two_sided", Json::float(checks.wilcoxon.p_value)),
            (
                "clears_practical_effect",
                Json::Bool(checks.clears_practical_effect),
            ),
        ]);
    }
    Ok((
        object([
            ("pairs", Json::uint(pairs.len() as u64)),
            ("both_current_on_all_seeds", Json::Bool(complete)),
            ("classification", Json::string(class.as_str())),
            ("paired_wire_test", test),
            ("worst_delta_seed", Json::uint(worst.seed)),
            ("worst_every_bytes", Json::uint(worst.every.run.tx())),
            ("worst_follow_bytes", Json::uint(worst.follow.run.tx())),
        ]),
        class,
    ))
}

fn cell(
    trials: &[Trial; 2],
    links: &Links,
    profile: &str,
    kind: TransportKind,
) -> Result<(Json, Class), Error> {
    let (_, config) = links.broadband(profile, BUDGET)?;
    let name = trials[0].case.name();
    let mut pairs = Vec::new();
    for seed in DEFAULT_FULL_ADR_SEEDS {
        pairs.push(
            Pair::measure(trials, seed, &config, kind)
                .map_err(|e| format!("{name}/{profile}/{seed}: {e}"))?,
        );
    }
    let (paired, class) = comparison(&pairs, &name, profile)?;
    let first = &pairs[0].fixed.run;
    let successes =
        |arm: fn(&Pair) -> &Sample| pairs.iter().filter(|p| arm(p).run.ttfp().is_some()).count();
    println!(
        "{name}/{profile}: {} pairs; current follow {}/every {}; wire {}",
        pairs.len(),
        successes(|p| &p.follow),
        successes(|p| &p.every),
        class.as_str()
    );
    Ok((
        object([
            ("profile", Json::string(profile)),
            ("schedule_sha256", Json::string(&first.schedule)),
            (
                "initial_cache_object_bytes",
                Json::uint(first.initial.live_object_bytes),
            ),
            (
                "initial_metadata_bytes",
                Json::uint(first.initial.live_metadata_bytes),
            ),
            ("fixed", summary(&pairs, |p| &p.fixed)?),
            ("follow", summary(&pairs, |p| &p.follow)?),
            ("every", summary(&pairs, |p| &p.every)?),
            ("paired", paired),
            ("runs", Json::Array(pairs.iter().map(Pair::json).collect())),
        ]),
        class,
    ))
}

pub(crate) fn execute(output: Option<&Path>) -> Result<(), Error> {
    let links = Links::load()?;
    let policy = policy();
    let mut rows = Vec::new();
    let mut primary = Vec::new();
    for case in cases() {
        let trials = [Trial::new(case)?, Trial::new(Case { skipped: 2, ..case })?];
        if trials[0].grant != trials[1].grant || trials[0].heads != trials[1].heads {
            return Err("private history changed the public record".into());
        }
        let mut profiles = Vec::new();
        let is_primary = case.days == 90 && case.missed == 90 && case.fault == Fault::Available;
        for (profile, kind) in PROFILES {
            let (row, class) = cell(&trials, &links, profile, kind)?;
            if is_primary {
                primary.push(class);
            }
            profiles.push(row);
        }
        let workload = Json::Array(trials.map(|t| t.inputs).into());
        rows.push(object([
            ("case", Json::string(case.name())),
            ("primary", Json::Bool(is_primary)),
            ("workload_sha256", Json::string(hash(&workload)?)),
            ("workload", workload),
            ("profiles", Json::Array(profiles)),
        ]));
    }
    let verdict = if primary == [Class::Improved; PROFILES.len()] {
        "Following meets the primary wire criterion on both profiles."
    } else {
        "No demonstrated following gain across both primary profiles."
    };
    if let Some(path) = output {
        let report = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("catch_up_experiment")),
            ("build", build_fingerprint()?),
            ("corpus", Json::string(VERSION)),
            ("data_seed", Json::uint(DATA_SEED)),
            (
                "seeds",
                Json::Array(DEFAULT_FULL_ADR_SEEDS.map(Json::uint).into()),
            ),
            ("passes_per_arm_per_history", Json::uint(2)),
            ("link_profiles_sha256", links.hashes()),
            ("policy_sha256", Json::string(hash(&policy)?)),
            ("policy", policy),
            ("cases", Json::Array(rows)),
            ("verdict", Json::string(verdict)),
            ("advisory_only", Json::Bool(true)),
            (
                "handoff",
                Json::string(
                    "Bound and resume public proofs on use. Test recovery, late replies and rolling pin replacement separately before enabling following.",
                ),
            ),
            (
                "unsupported",
                Json::Array(
                    [
                        "dual routing and redirects",
                        "live authenticated sessions",
                        "production signatures and signed publication numbers",
                        "multiple policy rotations",
                        "private content",
                        "durable or rolling retention",
                        "process memory and CPU time",
                    ]
                    .map(Json::string)
                    .into(),
                ),
            ),
        ]);
        save(path, &report.to_canonical_compact()?)?;
    }
    println!(
        "Advisory only. {verdict} NOISE is inconclusive; NOT_APPLICABLE includes failures. No activation."
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_fallbacks_censor_only_the_unreached_percentiles() {
        for (verified, median, tail) in
            [(9, None, None), (10, Some(7), None), (19, Some(7), Some(7))]
        {
            let result = latencies(&vec![7; verified], 20);
            let fields = result.as_object().unwrap();
            assert_eq!(fields["ttfp_p50_ns"], Json::opt_uint(median));
            assert_eq!(fields["ttfp_p95_ns"], Json::opt_uint(tail));
        }
    }

    #[test]
    fn a_gain_requires_twenty_complete_pairs_excluding_replays() -> Result<(), Error> {
        let case = Case {
            days: 1,
            missed: 4,
            skipped: 0,
            fault: Fault::Available,
        };
        let trials = [Trial::new(case)?, Trial::new(Case { skipped: 2, ..case })?];
        let config = HostConfig::new(BUDGET);
        let mut pairs = DEFAULT_FULL_ADR_SEEDS
            .into_iter()
            .map(|seed| Pair::measure(&trials, seed, &config, TransportKind::Sim))
            .collect::<Result<Vec<_>, _>>()?;
        let classify = |rows: &[Pair]| comparison(rows, &case.name(), "direct").map(|p| p.1);
        assert_eq!(classify(&pairs[..19])?, Class::InsufficientSeeds);
        assert_eq!(classify(&pairs)?, Class::Improved);
        assert!(pairs[0].every.run.reused > 0);
        pairs[0].every.run.outcome = super::super::Outcome::ProofGap;
        assert_eq!(classify(&pairs)?, Class::NotApplicable);
        Ok(())
    }
}
