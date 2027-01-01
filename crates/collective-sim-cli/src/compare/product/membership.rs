//! Advisory switch latency by arm. The larger SCM report, not comparison
//! between revisions, pairs the two implementations within a single build.

use super::plan::{Metric, Plan, Schedule, Source, Suite};
use super::{Error, Json, object, sha256_hex};
use crate::compare::json_helpers::{
    reject_unknown_keys, require_array, require_field, require_object, require_sha256_hex,
    require_u64,
};
use crate::compare::{MetricDirection, MetricUnit};
use crate::filesystem::corpus::membership::trial;
use crate::read_sim::{COHORT, Links};
use crate::scorecard::{SIMULATOR_VERSION, nearest_rank_u64};

pub(super) const ID: &str = "membership-v1";
const READS: u64 = 16;

pub(super) fn plan(suite: Suite) -> Result<Plan, Error> {
    let links = Links::load()?;
    let inputs = suite.inputs();
    let mut metrics = Vec::new();
    for &profile in inputs.required_profiles() {
        let profile_sha256 = if profile == "dual" {
            sha256_hex(include_bytes!(
                "../../../../../scenarios/profiles/dual.json"
            ))
        } else {
            links.broadband(profile, 0)?.0.to_owned()
        };
        for arm in ["eight-8", "catalog-8", "eight-10000", "catalog-10000"] {
            let schedule = match (profile, arm, suite) {
                ("dual", _, _) => Schedule::Unsupported("single_transport_trial"),
                (_, "eight-10000", _) => Schedule::Unsupported("eight_slot_limit"),
                (_, "catalog-10000", Suite::PrSmoke) => {
                    Schedule::NotScheduled("nightly_scale_only")
                }
                _ => Schedule::Due { checks: READS },
            };
            metrics.push(Metric {
                dimension: "opening_speed",
                name: "switch_p95_ms",
                source: Source::Simulated(profile),
                cohort: Some(COHORT),
                arm: Some(arm),
                definition_id: "membership.switch_p95.v1",
                definition: "Nearest-rank p95 to verified page delivery, including cold misses",
                population: "16 alternating town and music page reads after verified joins",
                window: "empty cache; one idle day after eight reads; no idle time in latency",
                exclusions: None,
                unit: MetricUnit::Milliseconds,
                direction: MetricDirection::LowerIsBetter,
                percentile: Some(95),
                min_abs: None,
                min_rel: Some(0.10),
                schedule,
                trial_ids: &[],
                profile_sha256: profile_sha256.clone(),
                rebaseline_id: ID,
                amendment: Some("adr-0045"),
                baseline_ref: None,
                limits: None,
            });
        }
    }
    let workload = trial::switch_inputs()?;
    Ok(Plan {
        id: ID,
        family: "snapshot-membership",
        owner: "simulation",
        task: "public-membership-v1/switch",
        suite,
        seed_set: inputs.default_seed_set_id(),
        seeds: inputs.default_seeds(),
        simulator: SIMULATOR_VERSION,
        workload_sha256: workload.clone(),
        inputs: [("fixture_and_schedule", workload)].into(),
        metrics,
        observe,
    })
}

fn arm(metric: &Metric) -> Result<(u32, bool), Error> {
    match metric.arm {
        Some("eight-8") => Ok((8, true)),
        Some("catalog-8") => Ok((8, false)),
        Some("catalog-10000") => Ok((10_000, false)),
        _ => Err("unsupported membership arm".into()),
    }
}

fn observe(metric: &Metric, seed: u64, control: bool) -> Result<Json, Error> {
    let Source::Simulated(profile) = metric.source else {
        return Err("membership requires simulated transport".into());
    };
    if control {
        return Err("no synthetic membership control".into());
    }
    let (count, slots) = arm(metric)?;
    trial::switch_observation(profile, &metric.profile_sha256, seed, count, slots)
}

pub(super) fn measure(metric: &Metric, evidence: &Json) -> Result<Json, Error> {
    let data = require_object(evidence, ID)?;
    let count = u64::from(arm(metric)?.0);
    reject_unknown_keys(
        data,
        ID,
        &[
            "verified_joins",
            "setup_requests",
            "idle_ns",
            "idle_requests",
            "local_requests",
            "requests",
            "wire_bytes",
            "hits",
            "evicted_roots",
            "verified_ns",
            "trace_fingerprint",
        ],
    )?;
    for (key, expected) in [
        ("verified_joins", count),
        ("setup_requests", count),
        ("evicted_roots", count),
        ("idle_ns", 86_460_000_000_000),
        ("idle_requests", 0),
        ("local_requests", 0),
        ("requests", 4),
        ("hits", 2 * READS - 4),
        // Four 36-byte requests and the two public roots and inline pages.
        ("wire_bytes", 609),
    ] {
        if require_u64(data, key, ID)? != expected {
            return Err(format!("[INVARIANT_FAIL] membership audit: {key}").into());
        }
    }
    let times = require_array(require_field(data, "verified_ns", ID)?, ID)?;
    if times.len() != READS as usize {
        return Err("incomplete membership switch wave".into());
    }
    let mut verified = Vec::new();
    for (i, t) in times.iter().enumerate() {
        let ns = t.as_u64().ok_or("missing verified page")?;
        if (ns > 0) != (i < 2) || ns > 2_000_000_000 {
            return Err("[INVARIANT_FAIL] invalid cold or local switch latency".into());
        }
        verified.push(ns);
    }
    Ok(object([
        ("raw", Json::opt_uint(nearest_rank_u64(&verified, 95))),
        ("checked", Json::uint(READS)),
        ("eligible", Json::uint(READS)),
        ("completed", Json::uint(verified.len() as u64)),
        (
            "trace_fingerprint",
            Json::string(require_sha256_hex(data, "trace_fingerprint", ID)?),
        ),
        (
            "safety",
            object([
                ("corrupt_accepted_count", Json::uint(0)),
                ("storage_budget_violations", Json::uint(0)),
                ("pinned_eviction_count", Json::uint(0)),
                ("rule_violations", Json::uint(0)),
            ]),
        ),
    ]))
}
