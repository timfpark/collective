//! SCM-4: the machine companion, never a simulator clock or scorecard input.
//! Keep the oracle in this process. The two measured arms are private entry
//! points of the same locked release binary, not dependencies of this crate.

mod driver;
mod process;
mod report;
mod resources;
mod run;
#[cfg(test)]
mod tests;
mod wire;

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use collective_fs::draft::membership::Limits;

use super::super::operations::{self, Phase, Step};
use super::super::{Archive, Draw, GENERATOR, Generation, Member, Objects, PAGE, Population};
use super::{Arm, CONTROL, Error, FULL, Json, STRESS, check, hash, object, workload};
use crate::cli::{CliCommand, CliError, take_flag_value};
use crate::config::sha256_hex;
use crate::evidence::{code_revision, publish};
use crate::filesystem::corpus::benchmark::{cancel, measure};
use crate::filesystem::corpus::build_fingerprint;
use crate::suite::SuiteTier;

const SMOKE: &[u32] = &[0, 1, 2, 8, 9, 1_000];
const LARGE_CATALOG: usize = 1 << 30;

fn elapsed(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).expect("bounded trial duration")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Host,
    Standalone,
}

impl Mode {
    fn label(self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::Standalone => "standalone",
        }
    }
}

impl Arm {
    fn label(self) -> &'static str {
        match self {
            Self::Eight => "control",
            Self::Catalog => "catalog",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    mode: String,
    owner: PathBuf,
    probe: Option<PathBuf>,
    hardware: String,
    rustc: String,
    output: PathBuf,
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        if items.iter().any(|s| matches!(s.as_str(), "-h" | "--help")) {
            return Ok(CliCommand::Help);
        }
        let Some(mode @ ("smoke" | "full" | "stress")) = items.first().map(String::as_str) else {
            return Err(CliError::new(
                "expected membership-benchmark smoke, full or stress",
            ));
        };
        let mut values = BTreeMap::new();
        let mut i = 1;
        while let Some(item) = items.get(i) {
            let (key, inline) = item
                .split_once('=')
                .map_or((item.as_str(), None), |(k, v)| (k, Some(v)));
            if !matches!(
                key,
                "--owner" | "--heap-probe" | "--hardware" | "--rustc" | "--output"
            ) {
                return Err(CliError::new(
                    "unknown membership-benchmark option; trials and budgets are fixed",
                ));
            }
            let value = take_flag_value(items, &mut i, inline, key)?;
            if value.starts_with('-')
                || value.trim().is_empty()
                || value.contains(char::is_control)
                || (matches!(key, "--hardware" | "--rustc") && value.len() > 160)
                || values.insert(key, value).is_some()
            {
                return Err(CliError::new(format!("invalid or duplicate {key}")));
            }
            i += 1;
        }
        let probe = values.remove("--heap-probe").map(PathBuf::from);
        let mut required = |key: &str| {
            values
                .remove(key)
                .ok_or_else(|| CliError::new(format!("missing {key}")))
        };
        Ok(CliCommand::MembershipBenchmark(Self {
            mode: mode.into(),
            owner: required("--owner")?.into(),
            probe,
            hardware: required("--hardware")?,
            rustc: required("--rustc")?,
            output: required("--output")?.into(),
        }))
    }

    fn idle(&self) -> Duration {
        if self.mode == "smoke" {
            Duration::from_millis(10)
        } else {
            Duration::from_secs(60)
        }
    }

    fn pause(&self) -> Duration {
        if self.mode == "smoke" {
            Duration::from_millis(10)
        } else {
            Duration::from_secs(1)
        }
    }

    pub(crate) fn execute(mut self) -> Result<(), Error> {
        if cfg!(debug_assertions) {
            return Err("membership-benchmark requires locked release builds".into());
        }
        if self.output.try_exists()? {
            return Err("use a new temporary output file".into());
        }
        cancel::install()?;
        self.owner = self.owner.canonicalize()?;
        self.probe = self.probe.map(fs::canonicalize).transpose()?;
        let owner_hash = sha256_hex(&fs::read(&self.owner)?);
        let probe_hash = self
            .probe
            .as_ref()
            .map(fs::read)
            .transpose()?
            .map(|v| sha256_hex(&v));
        let (counts, seeds) = match self.mode.as_str() {
            "smoke" => (SMOKE, &SuiteTier::Smoke.default_seeds()[..2]),
            "full" => (FULL, SuiteTier::Full.default_seeds()),
            "stress" => (STRESS, &SuiteTier::Smoke.default_seeds()[..1]),
            _ => unreachable!("parsed mode"),
        };
        let revision = code_revision(self.mode != "smoke")?;
        let build = build_fingerprint()?;
        let mut results = Vec::new();
        let mut identities = Vec::new();
        let mut failed = false;
        let mut markdown = report::heading(&self, &revision, seeds);
        for &requested in counts {
            let (work, setup) = measure::time(|| Fixture::new(requested, seeds))?;
            identities.push(work.identity.clone());
            let mut modes = Vec::new();
            for mode in [Mode::Host, Mode::Standalone] {
                let mut trials = Vec::new();
                for (i, &seed) in seeds.iter().enumerate() {
                    for arm in order(requested, i) {
                        let case = Case {
                            args: &self,
                            work: &work,
                            mode,
                            arm,
                            seed,
                        };
                        let first = run::trial(case, Limits::default())?;
                        let retry = case.stress()
                            && first.failure.is_none()
                            && first.stop == Some("catalog_budget");
                        trials.push(first);
                        if retry {
                            trials.push(run::trial(
                                case,
                                Limits {
                                    catalog_bytes: LARGE_CATALOG,
                                    ..Limits::default()
                                },
                            )?);
                        }
                    }
                }
                failed |= trials.iter().any(|t| t.failure.is_some());
                modes.push(report::summarize(
                    mode,
                    requested,
                    seeds,
                    &trials,
                    &mut markdown,
                )?);
            }
            results.push(object([
                ("requested", Json::uint(requested.into())),
                ("synthetic_metadata", Json::uint(requested.into())),
                ("fixture_setup", setup.json()),
                ("workload", work.identity),
                ("modes", Json::Array(modes)),
            ]));
        }
        let plan = report::plan(&self, counts, seeds, &identities)?;
        let plan_hash = hash(&plan)?;
        report::footnotes(&mut markdown, &plan_hash, &owner_hash, &identities)?;
        let document = object([
            ("kind", Json::string("membership_benchmark")),
            ("schema_version", Json::uint(1)),
            ("qualification", Json::string("advisory")),
            ("qualifies", Json::Bool(false)),
            (
                "outcome",
                Json::string(if failed { "failed" } else { "inconclusive" }),
            ),
            ("revision", Json::string(revision)),
            ("hardware", Json::string(&self.hardware)),
            ("rustc", Json::string(&self.rustc)),
            ("build", build),
            ("owner_sha256", Json::string(owner_hash)),
            (
                "heap_probe_sha256",
                probe_hash.map_or(Json::Null, Json::string),
            ),
            ("plan_sha256", Json::string(plan_hash)),
            ("plan", plan),
            ("populations", Json::Array(results)),
        ]);
        publish(&self.output, &document.to_canonical_compact()?, "scm4")?;
        print!("{markdown}");
        if failed {
            return Err(
                "membership trial failed; inspect failed attempts in temporary evidence".into(),
            );
        }
        Ok(())
    }
}

fn order(n: u32, index: usize) -> impl Iterator<Item = Arm> {
    let mut arms = [Arm::Eight, Arm::Catalog];
    if index % 2 == 1 {
        arms.reverse();
    }
    arms.into_iter()
        .filter(move |&a| a == Arm::Catalog || n <= CONTROL)
}

struct Fixture {
    population: Population,
    phases: Vec<Phase>,
    notices: Member,
    shared: Objects,
    identity: Json,
}

impl Fixture {
    fn new(requested: u32, seeds: &[u64]) -> Result<Self, Error> {
        let population = Population::new(
            requested,
            Draw {
                paired: seeds.to_vec(),
                ..Draw::default()
            },
        )?;
        let Generation::Complete(fixture) = population.generate(requested)? else {
            return Err("incomplete membership fixture".into());
        };
        let inputs = fixture.as_object().ok_or("missing fixture")?;
        let notices = population.make(Archive::Notices)?;
        notices.materialize()?;
        let shared = if requested == 2 {
            population.member(0)?.materialize()?.objects
        } else {
            Objects::new()
        };
        let mut phases = workload::phases(&population)?;
        if STRESS.contains(&requested) {
            phases.clear();
        }
        let schedule = Json::Array(phases.iter().cloned().map(Phase::json).collect());
        let identity = object([
            ("generator", Json::string(GENERATOR)),
            ("data_seed", Json::uint(population.draw.data)),
            ("request_seed", Json::uint(population.draw.request)),
            ("fixture_sha256", Json::string(hash(&fixture)?)),
            ("input_sha256", inputs["input_sha256"].clone()),
            ("operations_sha256", inputs["operations_sha256"].clone()),
            ("schedule_sha256", Json::string(hash(&schedule)?)),
            (
                "pressure_cache_bytes",
                Json::opt_uint(if requested == 2 {
                    let town = population.member(0)?;
                    Some(town.inline[&town.root].len() as u64)
                } else {
                    None
                }),
            ),
            ("synthetic_metadata", Json::uint(requested.into())),
            ("verified_joins", Json::uint(0)),
        ]);
        Ok(Self {
            population,
            phases,
            notices,
            shared,
            identity,
        })
    }
}

#[derive(Clone, Copy)]
struct Case<'a> {
    args: &'a Args,
    work: &'a Fixture,
    mode: Mode,
    arm: Arm,
    seed: u64,
}

impl Case<'_> {
    fn count(self) -> u32 {
        self.work.population.count
    }

    fn stress(self) -> bool {
        STRESS.contains(&self.count())
    }
}
