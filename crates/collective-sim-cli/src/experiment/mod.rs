//! Paired ADR 0014 experiments. Reuse the Stage 2 simulator, dataset, event
//! schedule and observers. Never pass experimental shard counts to `compare`.

mod args;
pub(crate) mod copies;
mod placement;
mod report;
#[cfg(test)]
mod tests;
mod transfer;
mod wire;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use collective_object::{Cid, ShardId};
use collective_storage::shard_index::ShardIndex;

use crate::compare::ParsedScorecardReport;
use crate::config::{LoadedLinkProfile, ScenarioManifest};
use crate::json::JsonValue;
use crate::recovery;
use crate::runner::{Experiment, RunError, run_single_seed_inner};
use crate::suite::{
    SuiteInputs, SuiteRunOptions, SuiteTier, load_suite_inputs, run_parallel_tasks,
};

use args::Arm;
pub(crate) use args::ExperimentArgs;
pub(crate) use placement::Placement;
use report::Totals;
pub(crate) use report::object;
pub(crate) use transfer::{Node, PointPull, PullError};
pub(crate) use wire::peer;

/// Ideal provider discovery is held constant across arms. A host enters
/// these tables only after local verification and a successful flush.
#[derive(Default)]
struct Catalog {
    editions: Vec<Arc<ShardIndex>>,
    retired: BTreeSet<usize>,
    indexes: BTreeMap<Cid, BTreeSet<usize>>,
    holders: BTreeMap<ShardId, BTreeSet<usize>>,
    pending: BTreeMap<ShardId, BTreeSet<usize>>,
    failed_pulls: u64,
    lookup_failures: u64,
    read_metadata_round_trips: u64,
    totals: Totals,
    recovery: recovery::State,
}

#[derive(Clone)]
pub(crate) struct Trial {
    arm: Arm,
    catalog: Arc<Mutex<Catalog>>,
}

impl Trial {
    fn new(arm: Arm) -> Self {
        Self {
            arm,
            catalog: Arc::default(),
        }
    }
}

pub(crate) fn locked_dag_inputs(
    tier: SuiteTier,
    scenario_filter: &[String],
    seeds: Option<&[u64]>,
    jobs: usize,
) -> Result<SuiteInputs, RunError> {
    let name = tier.label();
    let dir = Path::new("scenarios").join(name);
    let options = SuiteRunOptions {
        scenarios_dir: &dir,
        profiles_dir: Path::new("scenarios/profiles"),
        scenario_filter,
        seeds_override: None,
        seed_set_id_override: None,
        extra_seeds: None,
        jobs,
    };
    let mut inputs = load_suite_inputs(tier, &options, &["direct", "tor"])?;
    // Check the locked provenance, not the pre-sharding measurements.
    let path = Path::new("scorecard/baselines").join(format!("{name}.json"));
    let locked = ParsedScorecardReport::from_path(&path, "locked")
        .map_err(|err| RunError::new(err.to_string()))?
        .provenance;
    let scenarios = locked
        .scenario_manifests_sha256
        .as_ref()
        .ok_or_else(|| RunError::new("missing locked scenario hashes"))?;
    let profiles = locked
        .link_profiles_sha256
        .as_ref()
        .ok_or_else(|| RunError::new("missing locked profile hashes"))?;
    if locked.suite != tier.suite_name()
        || locked.seed_set_id != inputs.seed_set_id
        || inputs.seeds != locked.seeds
        || (scenario_filter.is_empty() && !scenarios.keys().eq(inputs.scenarios.keys()))
        || inputs
            .scenarios
            .iter()
            .any(|(key, s)| scenarios.get(key) != Some(&s.sha256))
        || inputs
            .profiles
            .iter()
            .any(|p| profiles.get(&p.config.name) != Some(&p.sha256))
    {
        return Err(RunError::new(format!(
            "input drift from locked {name} suite"
        )));
    }
    if tier == SuiteTier::Smoke && scenario_filter.is_empty() {
        inputs.scenarios.retain(|_, s| s.manifest.dag().is_some());
    }
    if inputs.scenarios.is_empty()
        || inputs
            .scenarios
            .values()
            .any(|s| s.manifest.dag().is_none())
    {
        return Err(RunError::new("experiments require Stage 2 DAG scenarios"));
    }
    if let Some(seeds) = seeds {
        if seeds.iter().any(|seed| !inputs.seeds.contains(seed)) {
            return Err(RunError::new("unlocked experiment seed"));
        }
        inputs.seeds = seeds.to_vec();
    }
    Ok(inputs)
}

fn replay(
    scenario: &ScenarioManifest,
    profile: &LoadedLinkProfile,
    seed: u64,
    arm: Arm,
) -> Result<JsonValue, RunError> {
    let run = || {
        let trial = Trial::new(arm);
        let result = run_single_seed_inner(
            scenario,
            &profile.config,
            seed,
            None,
            Some(Experiment::Shards(&trial)),
            #[cfg(test)]
            false,
        )?;
        if !result.safety.all_passed() {
            return Err(RunError::new("shard experiment safety invariant failure"));
        }
        let measurements = report::measurements(&trial, scenario, &result)?;
        Ok((result, measurements))
    };
    let first = run()?;
    if run()? != first {
        return Err(RunError::new("shard experiment replay mismatch"));
    }
    Ok(first.1)
}

pub(crate) fn execute(args: &ExperimentArgs) -> Result<(), RunError> {
    let inputs = locked_dag_inputs(args.tier, &args.scenarios, args.seeds.as_deref(), args.jobs)?;
    let workloads = inputs
        .scenarios
        .values()
        .map(|s| args.shape.workload(&s.manifest))
        .collect::<Result<Vec<_>, _>>()?;
    let mut tasks = Vec::new();
    for scenario in &workloads {
        for profile in &inputs.profiles {
            for &seed in &inputs.seeds {
                tasks.push((scenario, profile, seed));
            }
        }
    }
    let pairs = run_parallel_tasks(tasks.len(), args.jobs, |i| {
        let (scenario, profile, seed) = tasks[i];
        let run = |arm| {
            replay(scenario, profile, seed, arm).map_err(|err| {
                RunError::new(format!(
                    "{} / {} / seed {seed}: {err}",
                    scenario.name, profile.config.name
                ))
            })
        };
        let dag = scenario.dag().expect("validated experiment dataset");
        let control = run(args.control)?;
        let candidate = run(args.candidate)?;
        if args.control.recovery.is_some() {
            recovery::verify_pair(&control, &candidate)?;
        }
        Ok(report::object([
            ("scenario", JsonValue::string(&scenario.name)),
            ("depth", JsonValue::uint(dag.depth as u64)),
            ("fan_out", JsonValue::uint(dag.fan_out as u64)),
            ("leaf_count", JsonValue::uint(dag.leaf_count as u64)),
            ("profile", JsonValue::string(&profile.config.name)),
            ("seed", JsonValue::uint(seed)),
            ("control", control),
            ("candidate", candidate),
        ]))
    })?;
    let json = report::experiment(args, &inputs, pairs)
        .to_canonical_pretty()
        .map_err(|err| RunError::new(err.to_string()))?;
    fs::write(&args.output, json).map_err(|err| {
        RunError::new(format!(
            "failed to write '{}': {err}",
            args.output.display()
        ))
    })?;
    println!(
        "{}: {} paired direct/tor trials with replay ({}) -> {}",
        args.tier.label(),
        tasks.len(),
        args.factor,
        args.output.display()
    );
    Ok(())
}
