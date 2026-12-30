//! The unit of inference is one matched network seed, not one release,
//! file, reader or duplicate run. Never drop a failed pair to score a cell.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use collective_sim::HostConfig;
use collective_transport::TransportKind;

use super::super::{DATA_SEED, VERSION, graph::Profile, hash};
use super::fixture::Plan;
use super::{
    BUDGET, Case, Error, GC_DELAY, GENESIS, Json, RETENTION_INTERVAL, Run, SAVE_INTERVAL, history,
    object, run, sha256_hex,
};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, DecimalBound, MetricDirection, MetricUnit,
    PairedTest, RawMetricKind, RawPerSeedValues, StatisticalClassification, WILCOXON_ALPHA,
    paired_raw_statistics,
};
use crate::evidence::save;
use crate::read_sim::{COHORT, Links, PROFILES};
use crate::scorecard::{SIMULATOR_VERSION, nearest_rank_u64};
use crate::suite::DEFAULT_FULL_ADR_SEEDS;

const EFFECT: f64 = 0.05;
const SKIPS: [usize; 3] = [0, 2, 100];

fn strings(values: &[&str]) -> Json {
    Json::Array(values.iter().map(|&s| Json::string(s)).collect())
}

fn policy() -> Json {
    object([
        ("layout", Json::string(Profile::Flat.id())),
        ("genesis_sha256", Json::string(sha256_hex(GENESIS))),
        ("cohort", Json::string(COHORT)),
        ("each_store_budget", Json::uint(BUDGET)),
        (
            "skipped_saves",
            Json::Array(SKIPS.map(|n| Json::uint(n as u64)).into()),
        ),
        (
            "cache",
            Json::string("empty; opportunistic until promotion; Maya retains P1 for catch-up"),
        ),
        ("max_retries_per_peer", Json::uint(1)),
        ("between_releases_ns", Json::uint(SAVE_INTERVAL.0)),
        ("retention_each_side_ns", Json::uint(RETENTION_INTERVAL.0)),
        ("unpin_to_collection_ns", Json::uint(GC_DELAY.0)),
        (
            "ordered_operations",
            strings(&[
                "save first; release P1",
                "Maya cold P1",
                "Jo cold P1",
                "withdraw P1",
                "evenly spaced saves or idle",
                "release P2",
                "recover P2",
                "Maya warm P2",
                "retain both or unpin P1 then collect",
                "reopen Maya P2 and Jo P1 offline",
                "diagnostic: photo read/withdraw/refuse, refuse inventory and known IDs, read blog",
            ]),
        ),
        (
            "failures",
            strings(&[
                "P2 publisher crash after flush before acknowledgement",
                "first Maya P2 commit reply bit flip",
                "first Maya R2 request silent drop",
            ]),
        ),
        (
            "comparison",
            Json::string("separate minus public_only; lower is better"),
        ),
        ("endpoints", strings(&METRICS.map(|m| m.0))),
        ("min_relative_effect", Json::float(EFFECT)),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        (
            "bootstrap_resamples",
            Json::uint(DEFAULT_BOOTSTRAP_RESAMPLES as u64),
        ),
        ("wilcoxon_alpha", Json::float(WILCOXON_ALPHA)),
        (
            "mapping_or_reservation_limit_bytes",
            Json::uint(history::LIMIT),
        ),
        ("max_extra_reservation_flushes_per_release", Json::uint(1)),
        ("max_recovery_verification_passes", Json::uint(1)),
        ("max_extra_public_objects_bytes_or_calls", Json::uint(0)),
    ])
}

impl Run {
    fn publisher(&self) -> Json {
        object([
            ("trace_fingerprint", Json::string(&self.trace)),
            (
                "releases",
                Json::Array(self.publications.iter().map(|p| p.json()).collect()),
            ),
            ("storage", self.sam.clone()),
            (
                "recovery_outcome_value_bytes",
                Json::uint(self.recovery.outcome_bytes),
            ),
        ])
    }
}

struct Pair {
    seed: u64,
    control: Run,
    separate: Run,
}

impl Pair {
    fn measure(
        plan: &Plan,
        seed: u64,
        config: &HostConfig,
        transport: TransportKind,
    ) -> Result<Self, Error> {
        let replay = |separate| -> Result<Run, Error> {
            let result = run(plan, seed, config, transport, separate)?;
            if result != run(plan, seed, config, transport, separate)? {
                return Err("duplicate-seed trace or measurement drift".into());
            }
            Ok(result)
        };
        let control = replay(false)?;
        let separate = replay(true)?;
        control.check_pair(&separate)?;
        Ok(Self {
            seed,
            control,
            separate,
        })
    }

    fn json(&self) -> Json {
        let shared = &self.control;
        object([
            ("seed", Json::uint(self.seed)),
            ("public_only", self.control.publisher()),
            ("separate", self.separate.publisher()),
            (
                "matched",
                object([
                    ("maya_p1", shared.reads[0].json()),
                    ("jo_p1", shared.reads[1].json()),
                    ("maya_p2", shared.reads[2].json()),
                    ("maya_storage", shared.maya.clone()),
                    ("jo_storage", shared.jo.clone()),
                    ("recovery", shared.recovery.verification.clone()),
                    ("scope_audit", shared.probes.details.clone()),
                ]),
            ),
        ])
    }
}

type Metric = (&'static str, fn(&Run) -> u128, RawMetricKind, MetricUnit);
const METRICS: [Metric; 6] = [
    (
        "publisher_peak_bytes",
        |r| r.peak.into(),
        RawMetricKind::ScalarBytes,
        MetricUnit::Bytes,
    ),
    (
        "publisher_byte_ns",
        |r| r.retained,
        RawMetricKind::ScalarCounts,
        MetricUnit::Count,
    ),
    (
        "release_metadata_bytes",
        |r| r.publications.iter().map(|p| u128::from(p.metadata)).sum(),
        RawMetricKind::ScalarBytes,
        MetricUnit::Bytes,
    ),
    (
        "p1_sender_bytes",
        |r| (r.reads[0].traffic.wire.tx_bytes + r.reads[1].traffic.wire.tx_bytes).into(),
        RawMetricKind::ScalarBytes,
        MetricUnit::Bytes,
    ),
    (
        "p2_sender_bytes",
        |r| r.reads[2].traffic.wire.tx_bytes.into(),
        RawMetricKind::ScalarBytes,
        MetricUnit::Bytes,
    ),
    (
        "catch_up_ms",
        |r| r.reads[2].elapsed.into(),
        RawMetricKind::DurationNsMs,
        MetricUnit::Milliseconds,
    ),
];

fn compare(
    pairs: &[Pair],
    case: &str,
    profile: &str,
    (metric, get, raw_kind, unit): Metric,
) -> Result<(Json, StatisticalClassification), Error> {
    let samples = |arm: fn(&Pair) -> &Run| {
        pairs
            .iter()
            .map(|p| u64::try_from(get(arm(p))))
            .collect::<Result<Vec<_>, _>>()
    };
    let before = samples(|p| &p.control)?;
    let after = samples(|p| &p.separate)?;
    let worst = (0..pairs.len())
        .max_by_key(|&i| i128::from(after[i]) - i128::from(before[i]))
        .ok_or("no publication pairs")?;
    let raw = |values: &[u64]| RawPerSeedValues::U64(values.iter().copied().map(Some).collect());
    let effect = DecimalBound::from_f64(EFFECT)?;
    let (Some(delta), Some(checks), class) = paired_raw_statistics(
        &raw(&before),
        &raw(&after),
        PairedTest {
            raw_kind,
            unit,
            direction: MetricDirection::LowerIsBetter,
            min_abs: None,
            min_rel: Some(&effect),
            resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
            bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
            scenario: case,
            profile,
            dimension: "publication",
            metric,
        },
    ) else {
        return Err("missing paired publication evidence".into());
    };
    let result = object([
        ("pairs", Json::uint(checks.paired_seed_count as u64)),
        (
            "control_median_raw",
            Json::opt_uint(nearest_rank_u64(&before, 50)),
        ),
        (
            "separate_median_raw",
            Json::opt_uint(nearest_rank_u64(&after, 50)),
        ),
        ("median_delta", Json::float(delta.median_delta)),
        ("ci95_low", Json::float(delta.ci95_low)),
        ("ci95_high", Json::float(delta.ci95_high)),
        ("wilcoxon_p_two_sided", Json::float(checks.wilcoxon.p_value)),
        (
            "clears_practical_effect",
            Json::Bool(checks.clears_practical_effect),
        ),
        ("classification", Json::string(class.as_str())),
        ("worst_delta_seed", Json::uint(pairs[worst].seed)),
        ("worst_control_raw", Json::uint(before[worst])),
        ("worst_separate_raw", Json::uint(after[worst])),
    ]);
    Ok((result, class))
}

fn cell(
    plan: &Plan,
    links: &Links,
    profile: &str,
    transport: TransportKind,
) -> Result<Json, Error> {
    let (_, config) = links.broadband(profile, BUDGET)?;
    let name = plan.case.name();
    let mut pairs = Vec::new();
    for seed in DEFAULT_FULL_ADR_SEEDS {
        pairs.push(
            Pair::measure(plan, seed, &config, transport)
                .map_err(|err| format!("{name}/{profile}/{seed}: {err}"))?,
        );
    }
    let mut metrics = BTreeMap::new();
    let mut classes = Vec::new();
    for metric in METRICS {
        let (json, class) = compare(&pairs, &name, profile, metric)?;
        metrics.insert(metric.0.to_owned(), json);
        classes.push(class.as_str());
    }
    let peak = pairs
        .iter()
        .map(|p| i128::from(p.separate.peak) - i128::from(p.control.peak))
        .max()
        .ok_or("missing peaks")?;
    println!(
        "{name}/{profile}: {} pairs; worst peak delta {peak:+} B; {}",
        pairs.len(),
        classes.join(" ")
    );
    Ok(object([
        ("profile", Json::string(profile)),
        ("paired", Json::Object(metrics)),
        ("runs", Json::Array(pairs.iter().map(Pair::json).collect())),
    ]))
}

pub(crate) fn execute(output: Option<&Path>) -> Result<(), Error> {
    let links = Links::load()?;
    let policy = policy();
    println!(
        "Separate minus public-only: {} (NOISE = inconclusive)",
        METRICS.map(|m| m.0).join(" ")
    );
    let mut cases = Vec::new();
    for tiny in [false, true] {
        for archive in [false, true] {
            let mut reference = None;
            for skipped in SKIPS {
                let plan = Plan::new(Case {
                    tiny,
                    skipped,
                    archive,
                })?;
                let grants = plan.releases.each_ref().map(|p| p.grant.clone());
                if reference.get_or_insert_with(|| grants.clone()) != &grants {
                    return Err("private save history changed public bytes".into());
                }
                let audit = plan.audit()?;
                let workload = plan.inputs();
                let mut profiles = Vec::new();
                for (name, kind) in PROFILES {
                    profiles.push(cell(&plan, &links, name, kind)?);
                }
                cases.push(object([
                    ("workload_sha256", Json::string(hash(&workload)?)),
                    ("workload", workload),
                    ("audit", audit),
                    ("profiles", Json::Array(profiles)),
                ]));
            }
        }
    }
    let verdict = "Advisory only: separate commits meet the per-run limits; retain private saves at local cost. Disclosing control vetoed.";
    if let Some(path) = output {
        let build = object([
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("os", Json::string(std::env::consts::OS)),
            ("arch", Json::string(std::env::consts::ARCH)),
            ("debug_assertions", Json::Bool(cfg!(debug_assertions))),
            (
                "executable_sha256",
                Json::string(sha256_hex(&fs::read(std::env::current_exe()?)?)),
            ),
            (
                "cargo_lock_sha256",
                Json::string(sha256_hex(include_bytes!("../../../../../../Cargo.lock"))),
            ),
            (
                "toolchain_sha256",
                Json::string(sha256_hex(include_bytes!(
                    "../../../../../../rust-toolchain.toml"
                ))),
            ),
        ]);
        let report = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("publication_experiment")),
            ("build", build),
            ("corpus", Json::string(VERSION)),
            ("data_seed", Json::uint(DATA_SEED)),
            (
                "seeds",
                Json::Array(DEFAULT_FULL_ADR_SEEDS.map(Json::uint).into()),
            ),
            ("passes_per_arm", Json::uint(2)),
            ("link_profiles_sha256", links.hashes()),
            ("policy_sha256", Json::string(hash(&policy)?)),
            ("policy", policy),
            ("cases", Json::Array(cases)),
            ("verdict", Json::string(verdict)),
            (
                "observable",
                strings(&[
                    "approved bytes and names",
                    "public parent and title",
                    "CID equality",
                    "size and timing",
                ]),
            ),
            (
                "unsupported",
                strings(&[
                    "dual routing",
                    "encrypted or layout-changing projection",
                    "durable filesystem",
                    "real signatures and signed publication counter",
                    "physical disk and CPU time",
                    "live service",
                ]),
            ),
        ]);
        save(path, &report.to_canonical_compact()?)?;
    }
    println!("{verdict}");
    Ok(())
}
