//! FSX-11: change one filesystem policy, never the shard experiment's
//! cutting or protection rule. No results enter the scorecard comparator.

mod inputs;
mod reads;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::path::Path;

use collective_sim::HostConfig;

use super::{Error, Json, Report, hash, object, ready};
use crate::experiment::copies::{self, Cluster};
use crate::filesystem::{COHORT, Links, PROFILES};
use crate::scorecard::{SIMULATOR_VERSION, nearest_rank_u64};
use inputs::{Publication, Step};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Factor {
    ChunkTarget,
    Chunker,
    InlineCutoff,
    FileIndex,
    Directory,
}

impl Factor {
    pub(super) const ALL: [Self; 5] = [
        Self::ChunkTarget,
        Self::Chunker,
        Self::InlineCutoff,
        Self::FileIndex,
        Self::Directory,
    ];

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::ChunkTarget => "chunk-target",
            Self::Chunker => "chunker",
            Self::InlineCutoff => "inline-cutoff",
            Self::FileIndex => "file-index",
            Self::Directory => "directory",
        }
    }

    pub(crate) fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|factor| factor.name() == name)
    }
}

#[derive(PartialEq)]
struct Run {
    json: Json,
    completed: bool,
    summary: String,
}

fn percentiles(samples: &[u64], scheduled: usize) -> Json {
    if samples.len() != scheduled {
        return Json::Null;
    }
    object([
        ("p50", Json::opt_uint(nearest_rank_u64(samples, 50))),
        ("p95", Json::opt_uint(nearest_rank_u64(samples, 95))),
    ])
}

fn run(
    seed: u64,
    config: &HostConfig,
    steps: &[Step],
    publication: &Publication,
) -> Result<Run, Error> {
    let first = publication.snapshots.first().ok_or("empty publication")?;
    if steps.len() != publication.snapshots.len() {
        return Err("incomplete filesystem edit history".into());
    }
    let scheduled = steps.len() - 1;
    let (mut cluster, warmup) =
        Cluster::start(seed, config, scheduled, first.root.cid(), &first.objects)?;
    let (initial, _) = cluster.covering(first.root.cid(), &first.objects)?;
    let mut failure = warmup.elapsed_ns.is_none().then_some("warmup");
    let mut changes = Vec::new();
    let mut sent = Vec::new();
    let mut times = Vec::new();
    let mut edits = Vec::new();
    let mut summary = String::new();
    for (number, (step, snapshot)) in steps.iter().zip(&publication.snapshots).enumerate().skip(1) {
        if failure.is_some() {
            write!(summary, " {}=not-started", step.id)?;
            edits.push(object([
                ("edition", Json::string(step.id)),
                ("status", Json::string("parent_not_converged")),
                ("shards_changed_per_edit", Json::Null),
                ("bytes_sent_per_edit", Json::Null),
                ("edit_propagation_time_ns", Json::Null),
            ]));
            continue;
        }
        let root = snapshot.root.cid();
        let window = cluster.edit(number, root, &snapshot.objects)?;
        let (covering, added) = cluster.covering(root, &snapshot.objects)?;
        changes.push(added);
        if let (Some(ns), Some(bytes)) = (window.elapsed_ns, window.bytes_to_target) {
            times.push(ns);
            sent.push(bytes);
            write!(summary, " {}={added}sh/{bytes}B/{ns}ns", step.id)?;
        } else {
            failure = Some(step.id);
            write!(summary, " {}=failed", step.id)?;
        }
        edits.push(object([
            ("edition", Json::string(step.id)),
            (
                "status",
                Json::string(if failure.is_none() {
                    "converged"
                } else {
                    "failed"
                }),
            ),
            ("shards_changed_per_edit", Json::uint(added)),
            (
                "bytes_sent_per_edit",
                Json::opt_uint(window.bytes_to_target),
            ),
            (
                "edit_propagation_time_ns",
                Json::opt_uint(window.elapsed_ns),
            ),
            ("covering", covering),
            ("window", window.observations),
        ]));
    }
    let (after, failed) = reads::after_edits(
        &mut cluster,
        publication,
        &steps[..=changes.len()],
        failure.is_none(),
    )?;
    failure = failure.or(failed);
    if let Some(phase) = failure {
        write!(summary, " failed_at={phase}")?;
    }
    let completed = failure.is_none();
    let json = object([
        ("completed", Json::Bool(completed)),
        ("failed_at", failure.map_or(Json::Null, Json::string)),
        ("initial_covering", initial),
        ("warmup", warmup.observations),
        (
            "edit_summary",
            object([
                ("scheduled", Json::uint(scheduled as u64)),
                ("converged", Json::uint(times.len() as u64)),
                ("shards_changed_per_edit", percentiles(&changes, scheduled)),
                ("bytes_sent_per_edit", percentiles(&sent, scheduled)),
                ("edit_propagation_time_ns", percentiles(&times, scheduled)),
            ]),
        ),
        ("edits", Json::Array(edits)),
        ("after_edits", after),
        ("run", cluster.finish()),
    ]);
    Ok(Run {
        json,
        completed,
        summary,
    })
}

pub(crate) fn execute(factor: Factor, seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    measure(&prepare(factor)?, seeds, &Links::load()?)?.finish(output)
}

pub(super) struct Prepared {
    factor: Factor,
    fixture: inputs::Fixture,
}

pub(super) fn prepare(factor: Factor) -> Result<Prepared, Error> {
    let fixture = ready(inputs::build(factor))
        .map_err(|e| format!("{}: {e}; comparison-only, ineligible", factor.name()))?;
    Ok(Prepared { factor, fixture })
}

pub(super) fn measure(
    Prepared { factor, fixture }: &Prepared,
    seeds: &[u64],
    links: &Links,
) -> Result<Report, Error> {
    let [control, candidate] = &fixture.arms;
    let workload = object([
        ("filesystem", fixture.workload()),
        ("cohort", Json::string(COHORT)),
        ("network", copies::parameters(fixture.steps.len() - 1)),
    ]);
    let hash = hash(&workload)?;
    let mut text = format!(
        "Filesystem shard pairs: {} {hash} (replay checked, not scored)\n\
         Per edit: new shards / honest TX bytes / time to target\n",
        factor.name()
    );
    let mut pairs = Vec::new();
    for (name, _) in PROFILES {
        let (_, config) = links.broadband(name, copies::BUDGET)?;
        for &seed in seeds {
            let mut replay = |label, publication: &Publication| -> Result<Run, Error> {
                let one = || {
                    run(seed, &config, &fixture.steps, publication)
                        .map_err(|e| format!("{name} seed {seed} {label}: {e}"))
                };
                let first = one()?;
                if one()? != first {
                    return Err(format!("{name} seed {seed} {label}: shard replay mismatch").into());
                }
                let status = if first.completed {
                    "complete"
                } else {
                    "failed"
                };
                writeln!(text, "{name} {seed} {label} {status}{}", first.summary)?;
                Ok(first)
            };
            let a = replay("control", control)?;
            let b = replay("candidate", candidate)?;
            pairs.push(object([
                ("profile", Json::string(name)),
                ("seed", Json::uint(seed)),
                ("completed", Json::Bool(a.completed && b.completed)),
                ("control", a.json),
                ("candidate", b.json),
            ]));
        }
    }
    Ok(Report {
        summary: text,
        passed: true,
        json: object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("filesystem_shard_experiment")),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("factor", Json::string(factor.name())),
            ("comparison", Json::string("single_factor")),
            ("shards_changed_unit", Json::string("shards")),
            ("fixture_sha256", Json::string(hash)),
            ("workload", workload),
            ("link_profiles_sha256", links.hashes()),
            (
                "seeds",
                Json::Array(seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("duplicate_seed_trace_check", Json::Bool(true)),
            ("control", control.json()),
            ("candidate", candidate.json()),
            ("pairs", Json::Array(pairs)),
        ]),
    })
}
