//! Bounded, per-seed diagnostic. No inventories or object identifiers leave
//! the observer, and neither window changes the ordinary scorecard schema.

use std::fs;
use std::path::Path;

use crate::experiment::{locked_dag_inputs, object};
use crate::json::JsonValue as Json;
use crate::runner::{Experiment, RunError, run_single_seed, run_single_seed_inner};
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::SuiteTier;

use super::{Charges, Report, Window};

const SCENARIO: &str = "stage2-edits-and-departures";

impl Charges {
    pub(crate) fn json(&self) -> Json {
        object([
            ("durable_byte_ns", Json::uint128(self.durable())),
            ("current_content_byte_ns", Json::uint128(self.current)),
            ("history_only_content_byte_ns", Json::uint128(self.history)),
            ("framing_links_indexes_byte_ns", Json::uint128(self.framing)),
            ("local_metadata_byte_ns", Json::uint128(self.metadata)),
            ("unreclaimed_byte_ns", Json::uint128(self.unreclaimed)),
            ("unknown_byte_ns", Json::uint128(self.unknown)),
            (
                "annotations",
                object([
                    ("pinned_byte_ns", Json::uint128(self.pinned)),
                    ("volunteered_byte_ns", Json::uint128(self.volunteered)),
                    ("pinned_and_volunteered_byte_ns", Json::uint128(self.both)),
                ]),
            ),
        ])
    }
}

impl Window {
    fn json(&self, start_ns: u64, end_ns: u64) -> Json {
        let hosts = self
            .hosts
            .iter()
            .map(|(id, charges)| (id.as_u64().to_string(), charges.json()));
        object([
            ("start_ns", Json::uint(start_ns)),
            ("end_ns", Json::uint(end_ns)),
            ("u_corpus_byte_ns", Json::uint128(self.u_corpus_byte_ns)),
            ("aggregate", self.aggregate.json()),
            ("per_host", Json::Object(hosts.collect())),
        ])
    }
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>) -> Result<(), RunError> {
    let inputs = locked_dag_inputs(SuiteTier::Smoke, &[SCENARIO.to_owned()], Some(seeds), 1)?;
    let scenario = &inputs.scenarios[SCENARIO];
    let mut runs = Vec::new();
    for profile in &inputs.profiles {
        for &seed in &inputs.seeds {
            let name = &profile.config.name;
            let id = format!("{SCENARIO}/{name}/{seed}");
            let baseline = run_single_seed(&scenario.manifest, &profile.config, seed)?;
            let mut report = Report::default();
            let observed = run_single_seed_inner(
                &scenario.manifest,
                &profile.config,
                seed,
                None,
                Some(Experiment::Storage(&mut report)),
                #[cfg(test)]
                false,
            )?;
            if !baseline.safety.all_passed() || observed != baseline {
                return Err(RunError::new(format!(
                    "{id}: unsafe control or storage observation changed replay"
                )));
            }
            let timeline = &baseline.stage2.storage_timeline;
            let score = baseline
                .hosting_cost
                .as_ref()
                .ok_or_else(|| RunError::new(format!("{id}: missing hosting cost")))?;
            score
                .reconcile_storage_windows(
                    timeline,
                    report.warmup.integrals(),
                    report.measurement.integrals(),
                )
                .map_err(|err| RunError::new(format!("{id}: {err}")))?;
            let ratio = score.storage_gb_per_useful_gb();
            let bill = &report.measurement.aggregate;
            println!(
                "{id}: {ratio:.6} GB/useful GB; measured byte-ns: current {}, history {}, \
                 framing {}, metadata {}, unreclaimed {}, unknown {}; warmup {} byte-ns",
                bill.current,
                bill.history,
                bill.framing,
                bill.metadata,
                bill.unreclaimed,
                bill.unknown,
                report.warmup.aggregate.durable(),
            );
            if output.is_some() {
                runs.push(object([
                    ("profile", Json::string(name)),
                    ("link_profile_sha256", Json::string(&profile.sha256)),
                    ("seed", Json::uint(seed)),
                    (
                        "trace_fingerprint",
                        Json::string(&baseline.trace_fingerprint),
                    ),
                    ("trace_events", Json::uint(baseline.trace_events)),
                    ("warmup", report.warmup.json(0, timeline.t_warm_ns)),
                    (
                        "measurement",
                        report
                            .measurement
                            .json(timeline.t_warm_ns, timeline.t_end_ns),
                    ),
                    ("storage_gb_per_useful_gb", Json::float(ratio)),
                ]));
            }
        }
    }
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("storage_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("scenario", Json::string(SCENARIO)),
            ("scenario_manifest_sha256", Json::string(&scenario.sha256)),
            ("observation_parity", Json::Bool(true)),
            ("runs", Json::Array(runs)),
        ]);
        let json = report
            .to_canonical_pretty()
            .map_err(|err| RunError::new(err.to_string()))?;
        fs::write(path, json)
            .map_err(|err| RunError::new(format!("failed to write '{}': {err}", path.display())))?;
    }
    Ok(())
}
