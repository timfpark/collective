//! FSX-13a. One supplemental report at a time, with no layout verdict.
//! Only the network seed varies on Full. Protected file trials generate a
//! new oracle per pair, never per policy, transport, operation or replay.

pub(crate) mod adaptive;
pub(super) mod observations;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::env::consts::{ARCH, OS};
use std::fs;
use std::path::Path;

use super::shards::Factor;
use super::{
    Case, Corpus, DATA_SEED, Draw, Error, Json, PUBLISHER_BUDGET, READER_BUDGET, REQUEST_SEED,
    Report, VERSION, Workload, directories, hash, object, reads, shards,
};
use crate::cli::CliError;
use crate::compare::{DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED};
use crate::config::sha256_hex;
use crate::evidence::{
    Evidence, MAX_RECORD_BYTES, Protected, UNSEEN, clean_revision, save, verify_freeze,
};
use crate::experiment::copies;
use crate::filesystem::{COHORT, Links, PROFILES};
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::SuiteTier;
use observations::Observations;

const MAX_RAW_BYTES: usize = 128 << 20;

pub(super) fn protected_draw(seed: u64) -> Result<Draw, CliError> {
    let data = seed.checked_mul(2).ok_or_else(|| {
        CliError::new(format!(
            "filesystem seed {seed} overflows the paired corpus draw"
        ))
    })?;
    Ok(Draw {
        data,
        request: data + 1,
        paired: vec![seed],
    })
}

pub(crate) fn validate_draws(extra: &[u64]) -> Result<(), CliError> {
    let mut used = BTreeSet::from([DATA_SEED, REQUEST_SEED]);
    for &seed in SuiteTier::Holdout.default_seeds().iter().chain(extra) {
        let draw = protected_draw(seed)?;
        if !used.insert(draw.data) || !used.insert(draw.request) {
            return Err(CliError::new("overlapping filesystem corpus draws"));
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trial {
    Files(Case),
    Directory(Case),
    Shards(Factor),
}

impl Trial {
    fn all() -> impl Iterator<Item = Self> {
        [
            Self::Files(Case::Sizes),
            Self::Files(Case::Trees),
            Self::Files(Case::Combined),
            Self::Directory(Case::Quick),
        ]
        .into_iter()
        .chain(Factor::ALL.map(Self::Shards))
        .chain([Self::Directory(Case::Million)])
    }

    fn name(self) -> String {
        match self {
            Self::Files(case) => case.name().into(),
            Self::Directory(case) => format!("directory-{}", case.name()),
            Self::Shards(factor) => format!("shards-{}", factor.name()),
        }
    }

    fn diagnostic(self) -> bool {
        self == Self::Directory(Case::Million)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Batch<'a> {
    Smoke,
    Full,
    Locked,
    Unseen(&'a [u64]),
}

impl<'a> Batch<'a> {
    fn id(self) -> &'static str {
        match self {
            Self::Smoke => SuiteTier::Smoke.default_seed_set_id(),
            Self::Full => SuiteTier::Full.default_seed_set_id(),
            Self::Locked => SuiteTier::Holdout.default_seed_set_id(),
            Self::Unseen(_) => UNSEEN,
        }
    }

    fn seeds(self) -> &'a [u64] {
        match self {
            Self::Smoke => SuiteTier::Smoke.default_seeds(),
            Self::Full => SuiteTier::Full.default_seeds(),
            Self::Locked => SuiteTier::Holdout.default_seeds(),
            Self::Unseen(seeds) => seeds,
        }
    }

    fn selected(self, trial: Trial) -> &'a [u64] {
        let seeds = self.seeds();
        if trial.diagnostic() {
            std::slice::from_ref(seeds.iter().min().expect("validated nonempty batch"))
        } else {
            seeds
        }
    }

    fn draw(self, trial: Trial, seed: u64) -> Result<Draw, CliError> {
        if matches!(self, Self::Locked | Self::Unseen(_)) && matches!(trial, Trial::Files(_)) {
            protected_draw(seed)
        } else {
            Ok(Draw {
                paired: self.selected(trial).to_vec(),
                ..Draw::default()
            })
        }
    }

    fn filename(self, trial: Trial, seed: u64) -> String {
        format!("filesystem-{}-{}-{seed}.json", self.id(), trial.name())
    }

    fn raw_names(self) -> impl Iterator<Item = String> + 'a {
        Trial::all().flat_map(move |trial| {
            self.selected(trial)
                .iter()
                .map(move |&seed| self.filename(trial, seed))
        })
    }

    fn trial(
        self,
        trial: Trial,
        links: &Links,
        raw_dir: Option<&Path>,
        generate: impl Fn(Case, Draw) -> Result<Workload, Error>,
    ) -> Result<Json, Error> {
        let seeds = self.selected(trial);
        let profiles = links.hashes();
        let mut observations = Observations::default();
        let mut record = |seed, report: Result<Report, Error>| -> Result<(), Error> {
            let report =
                report.map_err(|e| format!("{} {} seed {seed}: {e}", self.id(), trial.name()))?;
            if !report.passed {
                return Err(format!("{} seed {seed}: {}", trial.name(), report.summary).into());
            }
            let raw = report.json.to_canonical_pretty()?;
            if raw.len() > MAX_RAW_BYTES {
                return Err(format!("{} seed {seed}: raw report too large", trial.name()).into());
            }
            observations.record(
                trial,
                seed,
                &profiles,
                &report.json,
                sha256_hex(raw.as_bytes()),
            )?;
            if let Some(dir) = raw_dir {
                save(&dir.join(self.filename(trial, seed)), &raw)?;
            }
            Ok(())
        };
        // Share immutable inputs, never mutable simulator or cache state.
        match trial {
            Trial::Files(case) => {
                let prepare = |seed| -> Result<Corpus, Error> {
                    let draw = self.draw(trial, seed)?;
                    Corpus::checked(case, generate(case, draw)?)
                        .map_err(|e| format!("{} seed {seed}: {e}", case.name()).into())
                };
                let shared = (self == Self::Full)
                    .then(|| prepare(seeds[0]))
                    .transpose()?;
                for &seed in seeds {
                    let corpus = match &shared {
                        Some(corpus) => corpus.clone(),
                        None => prepare(seed)?,
                    };
                    record(seed, reads::measure(case, &[seed], corpus, links))?;
                }
            }
            Trial::Directory(case) => {
                let workload = generate(case, self.draw(trial, seeds[0])?)?;
                for &seed in seeds {
                    let report = directories::measure(
                        case,
                        directories::ALL_LAYOUTS,
                        &[seed],
                        &workload,
                        links,
                    );
                    record(seed, report)?;
                }
            }
            Trial::Shards(factor) => {
                let fixture = shards::prepare(factor)?;
                for &seed in seeds {
                    record(seed, shards::measure(&fixture, &[seed], links))?;
                }
            }
        }
        observations.finish(trial, seeds)
    }

    fn measure(self, links: &Links, raw_dir: Option<&Path>) -> Result<Json, Error> {
        let mut trials = BTreeMap::new();
        for trial in Trial::all() {
            let results = self.trial(trial, links, raw_dir, Workload::generate_with)?;
            trials.insert(trial.name(), results);
        }
        Ok(object([
            ("seed_set_id", Json::string(self.id())),
            ("seeds", seed_list(self.seeds())),
            ("trials", Json::Object(trials)),
        ]))
    }
}

pub(super) fn seed_list(seeds: &[u64]) -> Json {
    Json::Array(seeds.iter().copied().map(Json::uint).collect())
}

fn inputs(revision: &str, profiles: &Json) -> Result<Json, Error> {
    let build = if cfg!(debug_assertions) {
        "cargo build --locked -p collective-sim-cli"
    } else {
        "cargo build --locked --release -p collective-sim-cli"
    };
    Ok(object([
        ("git_commit", Json::string(revision)),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
        ("build_command", Json::string(build)),
        ("os", Json::string(OS)),
        ("arch", Json::string(ARCH)),
        (
            "executable_sha256",
            Json::string(sha256_hex(&fs::read(std::env::current_exe()?)?)),
        ),
        ("corpus", Json::string(VERSION)),
        ("data_seed", Json::uint(DATA_SEED)),
        ("request_seed", Json::uint(REQUEST_SEED)),
        ("protected_file_draw", Json::string("2*s,2*s+1")),
        ("cohort", Json::string(COHORT)),
        ("link_profiles_sha256", profiles.clone()),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        (
            "bootstrap_resamples",
            Json::uint(DEFAULT_BOOTSTRAP_RESAMPLES as u64),
        ),
        (
            "resource_bounds",
            object([
                ("supplemental_workers", Json::uint(1)),
                ("passes_per_arm", Json::uint(2)),
                ("million_seeds_per_batch", Json::uint(1)),
                ("publisher_bytes", Json::uint(PUBLISHER_BUDGET)),
                ("reader_bytes", Json::uint(READER_BUDGET)),
                ("shard_host_bytes", Json::uint(copies::BUDGET)),
                ("max_raw_report_bytes", Json::uint(MAX_RAW_BYTES as u64)),
                ("max_record_bytes", Json::uint(MAX_RECORD_BYTES)),
            ]),
        ),
    ]))
}

fn freeze(inputs: &Json, full: Json) -> Result<String, Error> {
    object([
        ("schema_version", Json::uint(1)),
        ("kind", Json::string("filesystem_full")),
        (
            "command",
            Json::string("collective-sim-cli filesystem-experiment full --output <full>"),
        ),
        ("inputs", inputs.clone()),
        ("full_adr_sha256", Json::string(hash(&full)?)),
        ("full_adr", full),
    ])
    .to_canonical_pretty()
    .map_err(Into::into)
}

// Reject malformed or incompatible records before paying for a Full replay.
// The self-digest is not authority: every observation must still reproduce.
fn preflight(previous: &[u8], inputs: &Json) -> Result<(), Error> {
    use observations::field;

    let record = Json::parse(std::str::from_utf8(previous)?)?;
    let full = field(&record, "full_adr")?;
    let trials = field(full, "trials")?;
    if field(full, "seed_set_id")?.as_str() != Some(Batch::Full.id())
        || field(full, "seeds")? != &seed_list(Batch::Full.seeds())
        || trials
            .as_object()
            .is_none_or(|map| map.len() != Trial::all().count())
        || previous != freeze(inputs, full.clone())?.as_bytes()
    {
        return Err("invalid frozen filesystem Full record or changed inputs".into());
    }
    for trial in Trial::all() {
        let result = field(trials, &trial.name())?;
        let seeds = Batch::Full.selected(trial);
        if field(result, "seeds")? != &seed_list(seeds)
            || field(result, "runs")?
                .as_array()
                .is_none_or(|rows| rows.len() != seeds.len())
        {
            return Err(format!("incomplete frozen Full trial: {}", trial.name()).into());
        }
    }
    Ok(())
}

fn collect(
    args: &Evidence,
    inputs: &Json,
    mut run: impl FnMut(Batch<'_>, Option<&Path>) -> Result<Json, Error>,
    ordinary: impl FnOnce(&Protected) -> Result<Json, Error>,
) -> Result<String, Error> {
    let raw = args.raw_dir.as_deref();
    let Some(gate) = &args.protected else {
        args.check_paths(Batch::Full.raw_names())?;
        return freeze(inputs, run(Batch::Full, raw)?);
    };
    let unseen = Batch::Unseen(&gate.extra);
    args.check_paths(Batch::Locked.raw_names().chain(unseen.raw_names()))?;
    let previous = gate.read_full()?;
    preflight(&previous, inputs)?;
    verify_freeze(&previous, &freeze(inputs, run(Batch::Full, None)?)?)?;

    let scorecard = ordinary(gate)?;
    let locked = run(Batch::Locked, raw)?;
    let fresh = run(unseen, raw)?;
    let extra = gate
        .extra
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let command = format!(
        "collective-sim-cli filesystem-experiment holdout --frozen-full <full> \
         --extra-seeds {extra} --jobs {} --output <holdout>",
        gate.jobs
    );
    Ok(object([
        ("schema_version", Json::uint(1)),
        ("kind", Json::string("filesystem_holdout")),
        ("command", Json::string(command)),
        ("inputs", inputs.clone()),
        ("frozen_full_sha256", Json::string(sha256_hex(&previous))),
        ("default_scorecard", scorecard),
        ("holdout", locked),
        ("holdout_unseen", fresh),
    ])
    .to_canonical_pretty()?)
}

pub(crate) fn execute(args: &Evidence) -> Result<(), Error> {
    let revision = clean_revision()?;
    let links = Links::load()?;
    let record = collect(
        args,
        &inputs(&revision, &links.hashes())?,
        |batch, dir| {
            let results = batch.measure(&links, dir)?;
            if clean_revision()? != revision {
                return Err("inputs changed during the filesystem gate".into());
            }
            Ok(results)
        },
        Protected::ordinary_suites,
    )?;
    if record.len() as u64 > MAX_RECORD_BYTES {
        return Err("filesystem evidence exceeds the record size limit".into());
    }
    save(&args.output, &record)?;
    println!("Filesystem evidence saved; no layout verdict or change to defaults.");
    Ok(())
}
