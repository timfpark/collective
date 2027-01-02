//! A format fixture, not a measurement of Collective. The two workloads
//! differ only in batch size. No host, machine or person is exercised.

use super::plan::{Metric, Plan, Schedule, Source, Suite};
use super::{Error, Json, object, sha256_hex};
use crate::compare::{MetricDirection, MetricUnit};
use crate::scorecard::SIMULATOR_VERSION;

const SIZES: [u8; 5] = [32, 16, 8, 16, 64];

// (profile offset, direction of change). Deliberately opposite effects.
fn parameters(profile: &str) -> (u8, i8) {
    match profile {
        "direct" => (1, 1),
        "tor" => (4, -1),
        "dual" => (2, 0),
        _ => unreachable!("registered simulation profiles only"),
    }
}

pub(super) fn plan(suite: Suite, id: &'static str, checks: u64) -> Plan {
    let inputs = suite.inputs();
    let mut metrics = Vec::new();
    for &profile in inputs.required_profiles() {
        let (offset, change) = parameters(profile);
        let bytes = Metric {
            dimension: "fairness",
            name: "synthetic_bytes",
            source: Source::Simulated(profile),
            cohort: Some("toy_sender"),
            arm: Some("batch"),
            definition_id: "synthetic.bytes.v1",
            definition: "Bytes sent by the toy sender, including failed attempts",
            population: "all scheduled items",
            window: "one batch",
            exclusions: None,
            unit: MetricUnit::Bytes,
            direction: MetricDirection::LowerIsBetter,
            percentile: None,
            min_abs: None,
            min_rel: None,
            schedule: Schedule::Due { checks },
            trial_ids: &[],
            profile_sha256: sha256_hex(format!("{profile}:{offset}:{change}").as_bytes()),
            rebaseline_id: "toy-batch",
            amendment: None,
            baseline_ref: None,
            limits: None,
        };
        metrics.push(Metric {
            dimension: "attack_survival",
            name: "synthetic_completion",
            definition_id: "synthetic.completion.v1",
            definition: "Completed items divided by all scheduled items",
            unit: MetricUnit::Rate,
            direction: MetricDirection::HigherIsBetter,
            min_abs: Some(0.05),
            ..bytes.clone()
        });
        metrics.push(bytes);
    }
    for (source, schedule) in [
        (
            Source::Physical("toy_machine"),
            Schedule::Unsupported("no_machine_producer"),
        ),
        (
            Source::Human("toy_visit"),
            Schedule::NotScheduled("milestone_only"),
        ),
    ] {
        metrics.push(Metric {
            dimension: "ease_of_use",
            name: "synthetic_steps",
            source,
            cohort: None,
            arm: None,
            definition_id: "synthetic.steps.v1",
            definition: "Actions in a synthetic task",
            population: "every attempt",
            window: "one task",
            exclusions: None,
            unit: MetricUnit::Count,
            direction: MetricDirection::LowerIsBetter,
            percentile: None,
            min_abs: None,
            min_rel: None,
            schedule,
            trial_ids: &[],
            profile_sha256: sha256_hex(source.labels().1.as_bytes()),
            rebaseline_id: "toy-task",
            amendment: None,
            baseline_ref: None,
            limits: None,
        });
    }
    let seeds = inputs.default_seeds();
    Plan {
        id,
        family: "synthetic",
        owner: "scorecard",
        task: "toy-batch",
        suite,
        seed_set: inputs.default_seed_set_id(),
        seeds,
        simulator: SIMULATOR_VERSION,
        workload_sha256: sha256_hex(format!("toy-batch:{checks}").as_bytes()),
        inputs: [
            ("fixture", sha256_hex(&SIZES)),
            (
                "schedule",
                sha256_hex(format!("{checks}:{seeds:?}").as_bytes()),
            ),
        ]
        .into(),
        metrics,
        observe,
    }
}

pub(super) fn observe(metric: &Metric, seed: u64, control: bool) -> Result<Json, Error> {
    let (Source::Simulated(profile), Schedule::Due { checks }) = (metric.source, metric.schedule)
    else {
        return Err("synthetic collection only runs scheduled simulation rows".into());
    };
    let (offset, change) = parameters(profile);
    let difference = if control {
        0
    } else {
        i64::from(change) * (1 + (seed % 3) as i64)
    };
    let limit = checks
        .checked_sub(2 + u64::from(offset) + seed % 4)
        .and_then(|base| base.checked_add_signed(difference))
        .filter(|limit| *limit <= checks)
        .ok_or("invalid synthetic batch")?;
    let mut trace = Vec::new();
    let mut completed = 0;
    let mut bytes = 0;
    for i in 0..checks {
        let size = SIZES[((seed + i) % SIZES.len() as u64) as usize] + offset;
        let sent = if control { size } else { size - 1 };
        trace.extend([sent, u8::from(i < limit)]);
        bytes += u64::from(sent);
        completed += u64::from(i < limit);
    }
    let raw = match metric.name {
        "synthetic_bytes" => Json::uint(bytes),
        "synthetic_completion" => Json::Array(vec![Json::uint(completed), Json::uint(checks)]),
        _ => return Err("unregistered synthetic measurement".into()),
    };
    Ok(object([
        ("raw", raw),
        ("checked", Json::uint(trace.len() as u64 / 2)),
        ("eligible", Json::uint(checks)),
        ("completed", Json::uint(completed)),
        ("trace_fingerprint", Json::string(sha256_hex(&trace))),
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
