use std::collections::BTreeSet;
use std::path::PathBuf;

use collective_storage::shard_index::{HintKind, IndexLayout};
use collective_storage::{CutHeuristic, PartitionConfig, RootPolicy};

use crate::cli::{CliCommand, CliError, parse_jobs_value, parse_seed_list, take_flag_value};
use crate::config::{DatasetSpec, EditTargetSpec, ScenarioManifest};
use crate::recovery::{Config, Options};
use crate::runner::RunError;
use crate::suite::SuiteTier;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Arm {
    pub cuts: PartitionConfig,
    pub implicit: bool,
    pub index: IndexLayout,
    pub hint: HintKind,
    pub recovery: Option<Config>,
}

impl Arm {
    pub fn control(target: u64) -> Self {
        Self {
            cuts: PartitionConfig::new(1024, target, 4 * 1024 * 1024),
            implicit: false,
            index: IndexLayout::Flat,
            hint: HintKind::None,
            recovery: None,
        }
    }

    /// Change exactly one input, not a bundle of tuned presets.
    pub fn vary(mut self, factor: &str) -> Result<Self, CliError> {
        match factor {
            "implicit" => self.implicit = true,
            "multi-root" => self.cuts.root_policy = RootPolicy::PackSiblings,
            "content-defined" => self.cuts.heuristic = CutHeuristic::ContentDefined,
            "paged" => self.index = IndexLayout::Paged,
            "bloom" => self.hint = HintKind::Bloom,
            "prefix" => self.hint = HintKind::MerklePrefix,
            _ => match factor.split_once('=') {
                Some(("target", n)) => {
                    let size = target_bytes(n)?;
                    if size == self.cuts.target_bytes {
                        return Err(CliError::new("target must differ from the control"));
                    }
                    self.cuts.target_bytes = size;
                }
                Some(("overlap", n)) => {
                    self.cuts.max_overlap_bytes =
                        n.parse().ok().filter(|v| *v > 0).ok_or_else(|| {
                            CliError::new("overlap requires a positive byte limit")
                        })?;
                }
                _ => return Err(CliError::new(format!("unknown --vary factor '{factor}'"))),
            },
        }
        Ok(self)
    }
}

fn target_bytes(raw: &str) -> Result<u64, CliError> {
    raw.parse()
        .ok()
        .filter(|v| (1024..=4 * 1024 * 1024).contains(v))
        .ok_or_else(|| CliError::new("target must be in 1024..=4194304 bytes"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shape {
    Locked,
    Deep,
    Wide,
}

impl Shape {
    /// Alternate tree shapes are diagnostics, not locked suite results. Keep
    /// leaf positions and all event targets identical in both arms.
    pub fn workload(self, source: &ScenarioManifest) -> Result<ScenarioManifest, RunError> {
        let mut workload = source.clone();
        if self == Self::Locked {
            return Ok(workload);
        }
        let DatasetSpec::Dag(dag) = &mut workload.dataset else {
            return Err(RunError::new("shape probes require a DAG"));
        };
        if dag.sharing.is_some()
            || !(2..=256).contains(&dag.leaf_count)
            || source
                .edits
                .iter()
                .any(|e| matches!(e.target, EditTargetSpec::SubtreePrefix(_)))
        {
            return Err(RunError::new(
                "--shape requires 2..=256 unshared leaves and no subtree edits",
            ));
        }
        (dag.depth, dag.fan_out) = if self == Self::Deep {
            (8, 2)
        } else {
            (1, dag.leaf_count)
        };
        Ok(workload)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ExperimentArgs {
    pub(super) tier: SuiteTier,
    pub(super) shape: Shape,
    pub(super) factor: String,
    pub(super) control: Arm,
    pub(super) candidate: Arm,
    pub(super) scenarios: Vec<String>,
    pub(super) seeds: Option<Vec<u64>>,
    pub(super) jobs: usize,
    pub(super) output: PathBuf,
}

impl ExperimentArgs {
    pub(crate) fn parse(command: &str, items: &[String]) -> Result<CliCommand, CliError> {
        if items.iter().any(|s| matches!(s.as_str(), "-h" | "--help")) {
            return Ok(CliCommand::Help);
        }
        let tier = match items.first().map(String::as_str) {
            Some("smoke") => SuiteTier::Smoke,
            Some("full") => SuiteTier::Full,
            Some("holdout") => SuiteTier::Holdout,
            _ => {
                return Err(CliError::new(format!(
                    "{command} requires smoke, full, or holdout"
                )));
            }
        };
        let mut scenarios = Vec::new();
        let mut seeds = None;
        let mut jobs = 1;
        let mut shape = Shape::Locked;
        let mut target = 32768;
        let mut factor = None;
        let mut output = None;
        let mut seen = BTreeSet::new();
        let mut recovery = (command == "recovery-experiment").then(Options::default);
        let mut idx = 1;
        while idx < items.len() {
            let token = items[idx].as_str();
            let (flag, inline) = token
                .split_once('=')
                .map_or((token, None), |(f, v)| (f, Some(v)));
            if flag != "--scenario" && !seen.insert(flag) {
                return Err(CliError::new(format!("duplicate {flag}")));
            }
            let value = take_flag_value(items, &mut idx, inline, flag)?;
            match flag {
                "--scenario" | "--seeds" if tier == SuiteTier::Holdout => {
                    return Err(CliError::new("holdout requires the complete locked gate"));
                }
                "--scenario" => scenarios.push(value),
                "--seeds" => {
                    let selected = parse_seed_list(&value)?;
                    if selected.iter().any(|s| !tier.default_seeds().contains(s)) {
                        return Err(CliError::new(
                            "only locked seeds from this tier are allowed",
                        ));
                    }
                    seeds = Some(selected);
                }
                "--jobs" => jobs = parse_jobs_value(&value)?,
                "--shape" if recovery.is_none() => {
                    shape = match value.as_str() {
                        "deep" => Shape::Deep,
                        "wide" => Shape::Wide,
                        _ => return Err(CliError::new("--shape requires deep or wide")),
                    }
                }
                "--target-bytes" if recovery.is_none() => target = target_bytes(&value)?,
                "--vary" if recovery.is_none() => factor = Some(value),
                "--output" => output = Some(PathBuf::from(value)),
                _ if let Some(options) = &mut recovery => options.set(flag, &value)?,
                _ => {
                    return Err(CliError::new(format!(
                        "unknown shard-experiment option '{flag}'"
                    )));
                }
            }
            idx += 1;
        }
        if shape != Shape::Locked && (tier != SuiteTier::Full || scenarios.len() != 1) {
            return Err(CliError::new("--shape requires full with one --scenario"));
        }
        let mut control = Arm::control(target);
        let (factor, candidate) = if let Some(options) = recovery {
            let (full, hybrid) = options.pair()?;
            control.recovery = Some(full);
            (
                "full_copy_vs_hybrid".to_owned(),
                Arm {
                    recovery: Some(hybrid),
                    ..control
                },
            )
        } else {
            let factor = factor.ok_or_else(|| CliError::new("missing --vary factor"))?;
            let candidate = control.vary(&factor)?;
            (factor, candidate)
        };
        Ok(CliCommand::ShardExperiment(Box::new(Self {
            tier,
            shape,
            candidate,
            control,
            factor,
            scenarios,
            seeds,
            jobs,
            output: output.ok_or_else(|| CliError::new("missing --output path"))?,
        })))
    }
}
