//! FSX-18. Collection never makes a selection. The renderer has no producer:
//! it must check a complete sealed Smoke run or Full and both protected runs.

pub(in crate::filesystem::corpus) mod archive;
mod observe;
#[cfg(test)]
mod tests;
mod verdict;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use collective_fs::draft::catalog::Layout;
use collective_fs::draft::directory::MAX_ENTRIES;
use collective_fs::draft::file::{FileSchema, MAX_FILE_BYTES, MAX_FILE_PARTS};
use collective_fs::draft::file_index::Grouping;

use super::observations::{field, list, number, text};
use super::{
    Batch, Case, Corpus, Error, Factor, Json, Links, PROFILES, Protected, Trial, Workload, copies,
    directories, hash, inputs, object, reads, seed_list, shards, validate_draws,
};
use crate::cli::{CliCommand, CliError, parse_bounded_seeds, parse_jobs_value, take_flag_value};
use crate::compare::{FULL_ADR_MIN_SEEDS, WILCOXON_ALPHA};
use crate::config::sha256_hex;
use crate::evidence::{code_revision, save};
use crate::filesystem::corpus::chunks::Algorithm;
use crate::filesystem::corpus::graph::Profile;
use crate::filesystem::corpus::manifests::Manifest;
use crate::filesystem::corpus::{MIB, combined, sizes};
use crate::suite::{SuiteTier, validate_holdout_seeds};
use archive::Archive;

const MINIMUM: f64 = 0.1;
const DIRECTORY_LIMIT: u64 = 1;
const FILE_LIMIT: u64 = 2;
const LAYOUTS: [&str; 5] = [
    "flat",
    "ordered-indexed",
    "adaptive-indexed",
    "ordered-adaptive",
    "adaptive-adaptive",
];

#[derive(Clone, Debug, PartialEq, Eq)]
enum Task {
    Smoke,
    Full,
    Holdout(Protected),
    Verdict(PathBuf),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    dir: PathBuf,
    task: Task,
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        if items.iter().any(|s| matches!(s.as_str(), "-h" | "--help")) {
            return Ok(CliCommand::Help);
        }
        let Some(tier @ ("smoke" | "full" | "holdout" | "verdict")) =
            items.first().map(String::as_str)
        else {
            return Err(CliError::new(
                "expected adaptive smoke, full, holdout or verdict",
            ));
        };
        let mut seen = BTreeSet::new();
        let (mut dir, mut output, mut extra) = (None, None, None);
        let mut jobs = 1;
        let mut i = 1;
        while let Some(token) = items.get(i) {
            let (flag, inline) = token
                .split_once('=')
                .map_or((token.as_str(), None), |(f, v)| (f, Some(v)));
            if !seen.insert(flag) {
                return Err(CliError::new(format!("duplicate {flag}")));
            }
            let value = take_flag_value(items, &mut i, inline, flag)?;
            match flag {
                "--run-dir" => dir = Some(PathBuf::from(value)),
                "--output" if tier == "verdict" => output = Some(PathBuf::from(value)),
                "--extra-seeds" if tier == "holdout" => {
                    let seeds = parse_bounded_seeds(&value, flag, FULL_ADR_MIN_SEEDS)?;
                    fresh(&seeds)?;
                    extra = Some(seeds);
                }
                "--jobs" if tier == "holdout" => jobs = parse_jobs_value(&value)?,
                _ => {
                    return Err(CliError::new(format!(
                        "invalid adaptive {tier} option '{flag}'"
                    )));
                }
            }
            i += 1;
        }
        let dir = dir.ok_or_else(|| CliError::new("missing --run-dir"))?;
        let task = match tier {
            "smoke" => Task::Smoke,
            "full" => Task::Full,
            "holdout" => Task::Holdout(Protected {
                frozen_full: dir.join("full/manifest.json"),
                extra: extra.ok_or_else(|| CliError::new("holdout requires --extra-seeds"))?,
                jobs,
            }),
            _ => Task::Verdict(output.ok_or_else(|| CliError::new("verdict requires --output"))?),
        };
        Ok(CliCommand::AdaptiveFilesystem(Self { dir, task }))
    }

    pub(crate) fn execute(&self) -> Result<(), Error> {
        let smoke = self.task == Task::Smoke
            || (matches!(self.task, Task::Verdict(_)) && self.dir.join("smoke").is_dir());
        let links = Links::load()?;
        let revision = code_revision(!smoke)?;
        let plan = plan(&revision, &links, smoke)?;
        let archive = Archive::open(
            &self.dir,
            &plan,
            matches!(self.task, Task::Smoke | Task::Full),
        )?;
        let check = || -> Result<(), Error> {
            if code_revision(!smoke)? != revision || Links::load()?.hashes() != links.hashes() {
                return Err("filesystem inputs changed during evaluation".into());
            }
            Ok(())
        };
        match &self.task {
            Task::Smoke | Task::Full => {
                let batch = if smoke { Batch::Smoke } else { Batch::Full };
                archive.collect(batch, &links, &check)?;
            }
            Task::Holdout(gate) => {
                let full = archive.load(Batch::Full, &links)?;
                archive.replay(&full, Some(&mut producer(Batch::Full, &links)))?;
                check()?;
                let protected = archive.protect(&full, Some(gate))?;
                check()?;
                protected.collect(Batch::Locked, &links, &check)?;
                protected.collect(Batch::Unseen(&gate.extra), &links, &check)?;
            }
            Task::Verdict(output) => {
                let (batches, ordinary) = if smoke {
                    (vec![archive.load(Batch::Smoke, &links)?], Json::Null)
                } else {
                    let full = archive.load(Batch::Full, &links)?;
                    archive.replay(&full, None)?;
                    let protected = archive.protect(&full, None)?;
                    let locked = protected.load(Batch::Locked, &links)?;
                    let unseen = protected.load(Batch::Unseen(&protected.extra), &links)?;
                    (vec![full, locked, unseen], protected.ordinary)
                };
                let result = verdict::render(&plan, &batches, ordinary)?;
                check()?;
                save(output, &result.to_canonical_pretty()?)?;
                println!(
                    "FSX-18 integration: {}",
                    text(field(&result, "integration")?, "status")?
                );
            }
        }
        Ok(())
    }
}

pub(in crate::filesystem::corpus) fn fresh(extra: &[u64]) -> Result<(), CliError> {
    // Already published as holdout_unseen in fsx-13/comparison.json and
    // adr-0020/holdout.json. Those draws are replay inputs, not fresh seeds.
    const SPENT: [u64; 40] = [
        91059, 94688, 93947, 95498, 92665, 95905, 94926, 95676, 97767, 93854, 95993, 99218, 95070,
        91084, 98687, 92441, 93162, 90479, 90353, 95953, 93316, 97438, 92962, 96460, 98388, 98202,
        91069, 92768, 98442, 92531, 95134, 91996, 90857, 98910, 98199, 96772, 98898, 98460, 96258,
        96819,
    ];
    validate_holdout_seeds(extra).map_err(|e| CliError::new(e.to_string()))?;
    if extra.len() != FULL_ADR_MIN_SEEDS || extra.iter().any(|s| SPENT.contains(s)) {
        return Err(CliError::new("supply 20 fresh, unpublished Holdout seeds"));
    }
    validate_draws(extra)
}

fn trials(smoke: bool) -> impl Iterator<Item = Trial> {
    [
        Trial::Files(Case::Combined),
        Trial::Files(Case::Batch),
        Trial::Files(Case::Catalogs),
        Trial::Files(Case::Manifests),
        Trial::Files(Case::PersonalWeb { tiny: false }),
    ]
    .into_iter()
    .chain(Trial::all().filter(move |trial| {
        *trial != Trial::Files(Case::Combined) && !(smoke && trial.diagnostic())
    }))
}

fn fixed(target: usize, schema: FileSchema) -> Profile {
    Profile::Sizes(
        super::super::chunks::Policy {
            algorithm: Algorithm::Fixed,
            target,
            ..combined::GEAR
        },
        schema,
    )
}

impl Trial {
    fn policies(self) -> Result<Vec<Profile>, Error> {
        use FileSchema::{Inline16KiB, V1};
        use Layout::{Adaptive, Flat, Ordered, Prefix};
        let trees = [Some(Grouping::Fixed), Some(Grouping::Anchored)].map(Profile::Trees);
        Ok(match self {
            Self::Files(Case::Sizes) => sizes::profiles()?,
            Self::Files(Case::Trees) => vec![Profile::Trees(None), trees[0], trees[1]],
            Self::Files(Case::Combined) => combined::MATRIX.into(),
            Self::Files(Case::Batch) => vec![combined::REFERENCE, combined::ADAPTIVE],
            Self::Files(Case::Catalogs) => [Flat, Ordered, Adaptive].map(Profile::Catalog).into(),
            Self::Files(Case::Manifests) => [Manifest::Flat, Manifest::Indexed, Manifest::Adaptive]
                .map(|m| Profile::Combined(Ordered, m))
                .into(),
            Self::Files(Case::PersonalWeb { .. }) => vec![Profile::Flat, combined::ADAPTIVE],
            Self::Files(_) => return Err("unplanned filesystem policy".into()),
            Self::Directory(_) => [Flat, Ordered, Prefix].map(Profile::Catalog).into(),
            Self::Shards(Factor::Directory) => [Ordered, Prefix].map(Profile::Catalog).into(),
            Self::Shards(Factor::FileIndex) => trees.into(),
            Self::Shards(Factor::ChunkTarget) => vec![fixed(MIB, V1), fixed(MIB / 4, V1)],
            Self::Shards(Factor::Chunker) => {
                vec![fixed(MIB / 4, V1), Profile::Sizes(combined::GEAR, V1)]
            }
            Self::Shards(Factor::InlineCutoff) => vec![fixed(MIB, V1), fixed(MIB, Inline16KiB)],
        })
    }
}

pub(in crate::filesystem::corpus) fn policy(smoke: bool) -> Result<Json, Error> {
    let mut layouts = BTreeMap::new();
    for trial in trials(smoke) {
        let ids = trial.policies()?.into_iter().map(|p| Json::string(p.id()));
        layouts.insert(trial.name(), Json::Array(ids.collect()));
    }
    Ok(object([
        ("version", Json::string("fsx-18-v1")),
        ("layouts", Json::Object(layouts)),
        ("flat_directory_names", Json::uint(MAX_ENTRIES as u64)),
        ("flat_part_occurrences", Json::uint(MAX_FILE_PARTS as u64)),
        ("flat_file_bytes", Json::uint(MAX_FILE_BYTES)),
        ("gear_inline_bytes", Json::uint(combined::CUTOFF as u64)),
        (
            "history",
            Json::string("same-policy public root and exact reachable CID-to-byte map"),
        ),
        ("fault_phase", Json::string("one_shot")),
        (
            "failure_schedules",
            Json::Object(
                trials(smoke)
                    .filter_map(|trial| {
                        let Trial::Files(case) = trial else {
                            return None;
                        };
                        Some((
                            trial.name(),
                            Json::Array(faults(case).iter().copied().map(Json::string).collect()),
                        ))
                    })
                    .collect(),
            ),
        ),
        ("retrieval_graph", Json::string(combined::ADAPTIVE.id())),
        ("retrieval", reads::retrieval_policy()),
        ("shards", copies::parameters(3)),
        ("extra_calls_per_directory", Json::uint(DIRECTORY_LIMIT)),
        ("extra_file_metadata_calls", Json::uint(FILE_LIMIT)),
        ("minimum_relative_reduction", Json::float(MINIMUM)),
        ("wilcoxon_alpha", Json::float(WILCOXON_ALPHA)),
        ("primaries", verdict::primaries()),
    ]))
}

fn plan(revision: &str, links: &Links, smoke: bool) -> Result<Json, Error> {
    let policy = policy(smoke)?;
    Ok(object([
        ("kind", Json::string("filesystem_adaptive")),
        ("schema_version", Json::uint(1)),
        ("smoke", Json::Bool(smoke)),
        ("inputs", inputs(revision, &links.hashes())?),
        ("policy_sha256", Json::string(hash(&policy)?)),
        ("policy", policy),
    ]))
}

/// In request order, independent of call grouping and retry counts.
fn faults(case: Case) -> &'static [&'static str] {
    match case {
        Case::Combined => &["not_found", "not_found", "corrupt_bytes"],
        Case::Batch => &[
            "not_found",
            "corrupt_bytes",
            "corrupt_bytes",
            "not_found",
            "corrupt_bytes",
            "drop_first_attempt",
            "cancel_after_1ms",
        ],
        Case::Manifests => &[
            "not_found",
            "not_found",
            "corrupt_bytes",
            "drop_first_attempt",
            "corrupt_bytes",
        ],
        Case::Catalogs => &[
            "not_found",
            "corrupt_bytes",
            "drop_first_attempt",
            "not_found",
            "corrupt_bytes",
            "drop_first_attempt",
        ],
        Case::PersonalWeb { .. } => &[
            "not_found",
            "not_found",
            "corrupt_bytes",
            "drop_first_attempt",
        ],
        _ => &[],
    }
}

#[derive(Clone, Copy)]
struct Slot {
    trial: Trial,
    profile: &'static str,
    seed: u64,
}

enum Prepared {
    Files(Corpus),
    Directory(Workload),
    Shards(shards::Prepared),
}

/// All profiles and policies see the same logical draw. Keep at most one
/// fixture resident, and do not even build it for already completed cases.
fn producer<'a>(
    batch: Batch<'a>,
    links: &'a Links,
) -> impl FnMut(Slot) -> Result<Json, Error> + 'a {
    let mut cached = None;
    move |Slot {
              trial,
              profile,
              seed,
          }| {
        let varies =
            matches!(batch, Batch::Locked | Batch::Unseen(_)) && matches!(trial, Trial::Files(_));
        let key = (trial, varies.then_some(seed));
        if cached.as_ref().is_none_or(|(old, _)| *old != key) {
            drop(cached.take());
            let draw = batch.draw(trial, seed)?;
            let fixture = match trial {
                Trial::Files(case) => Prepared::Files(Corpus::adaptive(case, draw)?),
                Trial::Directory(case) => Prepared::Directory(Workload::generate_with(case, draw)?),
                Trial::Shards(factor) => Prepared::Shards(shards::prepare(factor)?),
            };
            cached = Some((key, fixture));
        }
        let links = links.only(profile)?;
        let report = match (trial, &cached.as_ref().ok_or("missing fixture")?.1) {
            (Trial::Files(case), Prepared::Files(corpus)) => {
                reads::adaptive(case, seed, corpus.clone(), &links)?
            }
            (Trial::Directory(case), Prepared::Directory(workload)) => {
                directories::measure(case, directories::ALL_LAYOUTS, &[seed], workload, &links)?
            }
            (Trial::Shards(_), Prepared::Shards(fixture)) => {
                shards::measure(fixture, &[seed], &links)?
            }
            _ => return Err("mismatched filesystem fixture".into()),
        };
        Ok(report.json)
    }
}
