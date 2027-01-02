//! Opt-in HE-09 calibration on the ordinary whole-DAG runner. Keep one
//! simulation live at a time and retain only reconciled aggregate evidence.

mod analysis;
pub(crate) mod personal_web;
mod plan;
pub(crate) mod scale;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::Path;

use crate::config::{LinkProfileConfig, ScenarioManifest, sha256_hex};
use crate::experiment::object;
use crate::filesystem::corpus::benchmark::measure::time;
use crate::json::JsonValue as Json;
use crate::read_sim::Links;
use crate::runner::{Experiment, run_single_seed, run_single_seed_inner};
use crate::scorecard::{NANOS_PER_SEC, SIMULATOR_VERSION, SeedRunResult};
use crate::stage2::storage;
use crate::traffic::Probe;

use plan::{MATRIX, Role};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Rows = BTreeMap<&'static str, Sample>;

#[derive(Clone, Copy)]
struct Sample {
    logical: u64,
    requested: u64,
    objects: u64,
    peers: u64,
    hours: u64,
    storage: f64,
    initial: u64,
    background: u64,
    reads: u64,
}

struct Measurement {
    sample: Sample,
    row: Json,
    result: SeedRunResult,
}

fn measure(
    manifest: &ScenarioManifest,
    profile: &LinkProfileConfig,
    seed: u64,
    role: Role,
) -> Result<Measurement, Error> {
    let probe = Probe::default();
    let mut disk = storage::Report::default();
    let result = run_single_seed_inner(
        manifest,
        profile,
        seed,
        None,
        Some(Experiment::Hosting {
            traffic: &probe,
            storage: &mut disk,
        }),
        #[cfg(test)]
        false,
    )?;
    if !result.safety.all_passed() {
        return Err("unsafe hosting run".into());
    }
    if result != run_single_seed(manifest, profile, seed)? {
        return Err("hosting replay divergence with observation disabled".into());
    }
    let [warmup, measured] = disk.checked_aggregates(&result)?;
    let traffic = probe.hosting_traffic(&result)?;
    let stage = &result.stage2;
    let initial = stage.editions.first().ok_or("missing initial edition")?;
    let score = result
        .hosting_cost
        .as_ref()
        .ok_or("missing hosting score")?;
    let graph = stage
        .storage_timeline
        .samples
        .first()
        .ok_or("missing publication sample")?;
    let reader = &result.opening_speed;
    let reads = manifest
        .workload
        .as_ref()
        .map_or(0, |w| w.requests.len() as u64);
    let leaf_bytes = manifest.dag().ok_or("missing hosting DAG")?.min_leaf_bytes as u64;
    if !stage.replication.initial_converged
        || warmup.unknown != 0
        || measured.unknown != 0
        || graph.at_ns != 0
        || graph.u_corpus_bytes != initial.logical_bytes
        || reader.eligible_read_attempts != reads
        || reader.verified_useful_read_bytes != reader.completed_remote_reads * leaf_bytes
        || (matches!(role, Role::Fit | Role::Validation) && reader.completed_remote_reads != reads)
        || stage.edits.len() != manifest.edits.len()
        || stage.edits.iter().any(|edit| !edit.converged)
        || stage.edition_retirements.len() != manifest.edition_retirements.len()
        || stage
            .edition_retirements
            .iter()
            .any(|event| event.hosts_skipped_offline != 0 || event.hosts_deferred_incomplete != 0)
    {
        return Err("incomplete placement, storage, read or lifecycle evidence".into());
    }
    let sample = Sample {
        logical: initial.logical_bytes,
        requested: reads * leaf_bytes,
        objects: initial.unique_physical_objects,
        peers: score.surviving_honest_hosts,
        hours: score.window_duration_ns / (3600 * NANOS_PER_SEC),
        storage: stage
            .storage_timeline
            .time_weighted_mean_durable_bytes()
            .ok_or("empty window")?,
        initial: traffic.initial,
        background: traffic.background,
        reads: traffic.reads,
    };
    let edit = stage.edits.first().map_or(Json::Null, |edit| {
        object([
            ("new_objects", Json::uint(edit.objects_changed)),
            ("new_object_bytes", Json::uint(edit.new_object_bytes)),
            (
                "propagation_ns",
                Json::opt_uint(edit.propagation_duration_ns),
            ),
        ])
    });
    let retirement = score.edition_retirements.as_ref().map_or(Json::Null, |r| {
        object([
            ("reclaimed_bytes", Json::uint(r.total_bytes_reclaimed)),
            (
                "remaining_orphan_bytes",
                Json::uint(r.total_remaining_orphaned_bytes),
            ),
            (
                "post_grace_duration_ns",
                Json::uint(r.post_grace_duration_ns),
            ),
            (
                "post_grace_durable_byte_ns",
                Json::uint128(r.post_grace_durable_byte_ns),
            ),
            (
                "post_grace_u_corpus_byte_ns",
                Json::uint128(r.post_grace_u_corpus_byte_ns),
            ),
        ])
    });
    let row = object([
        ("trace_fingerprint", Json::string(&result.trace_fingerprint)),
        ("trace_events", Json::uint(result.trace_events)),
        (
            "initial",
            object([
                ("physical_objects", Json::uint(sample.objects)),
                ("unique_leaves", Json::uint(initial.unique_leaf_cids)),
                (
                    "shared_subtrees",
                    Json::uint(initial.shared_interior_cids.len() as u64),
                ),
                (
                    "raw_object_bytes",
                    Json::uint(graph.total_honest_durable_object_bytes),
                ),
                (
                    "converged_ns",
                    Json::opt_uint(stage.replication.t_initial_converged_ns),
                ),
            ]),
        ),
        (
            "costs",
            object([
                ("mean_durable_bytes", Json::float(sample.storage)),
                ("initial_transfer_bytes", Json::uint(sample.initial)),
                ("background_bytes", Json::uint(sample.background)),
                ("requested_read_bytes", Json::uint(sample.reads)),
            ]),
        ),
        (
            "storage",
            object([
                ("warmup", warmup.json()),
                ("measurement", measured.json()),
                ("duration_ns", Json::uint(score.window_duration_ns)),
                (
                    "u_corpus_byte_ns",
                    Json::uint128(score.window_u_corpus_byte_ns),
                ),
                (
                    "storage_gb_per_useful_gb",
                    Json::float(score.storage_gb_per_useful_gb()),
                ),
            ]),
        ),
        ("traffic", traffic.details),
        (
            "reads",
            object([
                ("verified_remote", Json::uint(reader.completed_remote_reads)),
                (
                    "verified_useful_bytes",
                    Json::uint(reader.verified_useful_read_bytes),
                ),
                (
                    "reader_interface_bytes",
                    Json::uint(reader.total_honest_read_wire_bytes),
                ),
                ("remote_fetches", Json::uint(reader.total_remote_fetches)),
            ]),
        ),
        ("edit", edit),
        ("retirement", retirement),
        (
            "protocol_state",
            object([
                ("total_bytes", Json::uint(score.total_state_bytes)),
                ("host_bytes_p50", Json::opt_uint(score.state_bytes_p50)),
                ("host_bytes_max", Json::uint(score.state_bytes_max)),
                ("total_entries", Json::uint(score.total_index_entries)),
                ("host_entries_p50", Json::opt_uint(score.index_entries_p50)),
                ("host_entries_max", Json::uint(score.index_entries_max)),
            ]),
        ),
    ]);
    Ok(Measurement {
        sample,
        row,
        result,
    })
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let ((), process) = time(|| run(seeds, output))?;
    eprintln!(
        "hosting-experiment process: {}",
        process.json().to_canonical_compact()?
    );
    Ok(())
}

fn run(seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let links = Links::load()?;
    let mut plan = BTreeMap::new();
    let mut trials = Vec::new();
    for &(name, role, case) in MATRIX {
        let (entry, scenario) = case.prepare(name, role)?;
        if plan.insert(name.into(), entry).is_some() {
            return Err(format!("duplicate hosting cell {name}").into());
        }
        trials.push((name, role, scenario));
    }
    let plan = Json::Object(plan);
    let mut profiles = BTreeMap::new();
    for (name, _) in links.profiles() {
        let profile = &links.profile(name)?.config;
        let mut pairs = Vec::new();
        let mut runs = Vec::new();
        for &seed in seeds {
            let mut rows = Rows::new();
            let mut cells = BTreeMap::new();
            for &(id, role, ref scenario) in &trials {
                let row = if let Some(manifest) = scenario {
                    manifest.validate_against_profile(profile)?;
                    let measurement = measure(manifest, profile, seed, role)
                        .map_err(|e| format!("{name}/{seed}/{id}: {e}"))?;
                    rows.insert(id, measurement.sample);
                    measurement.row
                } else {
                    Json::Null
                };
                cells.insert(id.into(), row);
            }
            println!("{name} seed {seed}: {} exact cells replayed", rows.len());
            pairs.push(rows);
            runs.push(object([
                ("seed", Json::uint(seed)),
                ("cells", Json::Object(cells)),
            ]));
        }
        let analysis = analysis::summarize(name, &pairs)?;
        profiles.insert(
            name.into(),
            object([("runs", Json::Array(runs)), ("analysis", analysis)]),
        );
    }
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("hosting_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("observation_parity", Json::Bool(true)),
            (
                "seeds",
                Json::Array(seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("link_profiles_sha256", links.hashes()),
            ("limits", plan::limits()),
            (
                "plan_sha256",
                Json::string(sha256_hex(plan.to_canonical_compact()?.as_bytes())),
            ),
            ("plan", plan),
            ("profiles", Json::Object(profiles)),
        ]);
        std::fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    Ok(())
}
