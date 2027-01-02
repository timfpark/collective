//! Bounded scorer inputs on the ordinary host path. Do not add these
//! fields to the ordinary Stage 2 scorecard or infer service from receipts.

use std::fs;
use std::path::Path;

use super::{Load, MAX_SPANS_PER_HOST, Report};
use crate::config::{LinkProfileConfig, ScenarioManifest};
use crate::experiment::{locked_dag_inputs, object};
use crate::json::JsonValue as Json;
use crate::runner::{Experiment, RunError, run_single_seed, run_single_seed_inner};
use crate::scorecard::{SIMULATOR_VERSION, SeedRunResult};
use crate::suite::SuiteTier;

const SCENARIO: &str = "stage2-edits-and-departures";

impl Load {
    pub(crate) fn json(&self, host: u64) -> Json {
        let pair = |a, b| Json::Array(vec![Json::uint(a), Json::uint(b)]);
        let online = self
            .activity
            .online
            .iter()
            .map(|p| pair(p.start.as_nanos(), p.end.as_nanos()))
            .collect();
        let uploads = self
            .activity
            .uploads
            .iter()
            .map(|p| pair(p.start.as_nanos(), p.bytes))
            .collect();
        object([
            ("host", Json::uint(host)),
            ("cohort", Json::string(&self.slot.cohort)),
            ("honest", Json::Bool(self.slot.honest)),
            (
                "replication_participant",
                Json::Bool(self.slot.participating),
            ),
            ("inbound_eligible", Json::Bool(self.slot.inbound)),
            ("end_state", Json::string(self.end_state.to_string())),
            ("uplink_bps", Json::uint(self.slot.uplink_bps)),
            ("online_ns", Json::uint(self.measured.online_ns)),
            ("eligible_online_ns", Json::uint(self.eligible_online_ns())),
            (
                "capacity_bps_ns",
                self.measured
                    .capacity_bps_ns
                    .map_or(Json::Null, Json::uint128),
            ),
            ("egress_bytes", Json::uint(self.measured.egress_bytes)),
            ("ingress_bytes", Json::uint(self.ingress_bytes)),
            ("budget_bytes", Json::uint(self.slot.budget_bytes)),
            ("peak_live_bytes", Json::uint(self.activity.peak_live_bytes)),
            (
                "peak_durable_bytes",
                Json::uint(self.activity.peak_durable_bytes),
            ),
            ("pinned_count", Json::uint(self.pinned_count)),
            ("pinned_evictions", Json::uint(self.pinned_evictions)),
            ("online_intervals_ns", Json::Array(online)),
            ("upload_spans", Json::Array(uploads)),
        ])
    }
}

impl Report {
    pub(crate) fn json(&self) -> Json {
        let hosts = self
            .hosts
            .iter()
            .map(|(id, h)| h.json(id.as_u64()))
            .collect();
        object([
            ("t_warm_ns", Json::uint(self.warm.as_nanos())),
            ("t_end_ns", Json::uint(self.end.as_nanos())),
            ("sender_only_bytes", Json::uint(self.sender_bytes)),
            ("network_rx_bytes", Json::uint(self.received_bytes)),
            ("honest_egress_bytes", Json::uint(self.honest_tx)),
            ("honest_ingress_bytes", Json::uint(self.honest_rx)),
            ("per_host", Json::Array(hosts)),
        ])
    }
}

pub(crate) fn observed_seed(
    manifest: &ScenarioManifest,
    profile: &LinkProfileConfig,
    seed: u64,
) -> Result<(SeedRunResult, Report), RunError> {
    let mut report = None;
    let result = run_single_seed_inner(
        manifest,
        profile,
        seed,
        None,
        Some(Experiment::Fairness(&mut report)),
        #[cfg(test)]
        false,
    )?;
    if !result.safety.all_passed() || result != run_single_seed(manifest, profile, seed)? {
        return Err(RunError::new(format!(
            "[INVARIANT_FAIL] {} seed {seed}: unsafe run or fairness observation changed replay",
            profile.name
        )));
    }
    Ok((
        result,
        report.ok_or_else(|| RunError::new("missing fairness report"))?,
    ))
}

pub(crate) fn execute(
    seeds: &[u64],
    output: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    let inputs = locked_dag_inputs(SuiteTier::Smoke, &[SCENARIO.to_owned()], Some(seeds), 1)?;
    let scenario = &inputs.scenarios[SCENARIO];
    let mut runs = Vec::new();
    println!(
        "profile seed host cohort inbound uplink_bps online_ns eligible_online_ns egress_bytes ingress_bytes budget_bytes peak_live_bytes peak_durable_bytes pinned evicted"
    );
    for profile in &inputs.profiles {
        let name = &profile.config.name;
        for &seed in &inputs.seeds {
            let (result, report) = observed_seed(&scenario.manifest, &profile.config, seed)?;
            for (id, h) in &report.hosts {
                println!(
                    "{name} {seed} {} {} {} {} {} {} {} {} {} {} {} {} {}",
                    id.as_u64(),
                    h.slot.cohort,
                    h.slot.inbound,
                    h.slot.uplink_bps,
                    h.measured.online_ns,
                    h.eligible_online_ns(),
                    h.measured.egress_bytes,
                    h.ingress_bytes,
                    h.slot.budget_bytes,
                    h.activity.peak_live_bytes,
                    h.activity.peak_durable_bytes,
                    h.pinned_count,
                    h.pinned_evictions,
                );
            }
            if output.is_some() {
                runs.push(object([
                    ("profile", Json::string(name)),
                    ("link_profile_sha256", Json::string(&profile.sha256)),
                    ("seed", Json::uint(seed)),
                    ("trace_fingerprint", Json::string(&result.trace_fingerprint)),
                    ("trace_events", Json::uint(result.trace_events)),
                    ("measurement", report.json()),
                ]));
            }
        }
    }
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("fairness_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("scenario", Json::string(SCENARIO)),
            ("scenario_manifest_sha256", Json::string(&scenario.sha256)),
            ("observation_parity", Json::Bool(true)),
            ("max_spans_per_host", Json::uint(MAX_SPANS_PER_HOST as u64)),
            ("runs", Json::Array(runs)),
        ]);
        fs::write(path, report.to_canonical_compact()?)
            .map_err(|err| format!("failed to write '{}': {err}", path.display()))?;
    }
    Ok(())
}
