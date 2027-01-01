//! Matched transport trials, never scorecard inputs. The direct replay is
//! shared across the six pairs in a case; Tor is a separate, multi-factor
//! reference. A checkpoint is one complete case and seed, not simulator state.

mod attribution;
mod inputs;
mod report;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use super::report::count;
use super::{Replay, SCENARIO, replay};
use crate::cli::{CliCommand, CliError, parse_bounded_seeds, take_flag_value};
use crate::config::sha256_hex;
use crate::experiment::{locked_dag_inputs, object};
use crate::json::JsonValue as Json;
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::{DEFAULT_FULL_ADR_SEEDS, DEFAULT_PR_SMOKE_SEEDS, SuiteTier};
use inputs::{Arm, CASES, FACTORS, Trial};

pub(super) use inputs::freeze_demand;
pub(super) use report::{check_fixture, measurements};

pub(super) type Error = Box<dyn std::error::Error + Send + Sync>;

pub(super) fn digest(value: &Json) -> Result<Json, Error> {
    Ok(Json::string(sha256_hex(
        value.to_canonical_compact()?.as_bytes(),
    )))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    cases: Vec<&'static str>,
    factors: Vec<&'static str>,
    seeds: Vec<u64>,
    output: Option<PathBuf>,
    dir: Option<PathBuf>,
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        let mut args = Self {
            cases: CASES.to_vec(),
            factors: FACTORS.to_vec(),
            seeds: DEFAULT_PR_SMOKE_SEEDS.to_vec(),
            output: None,
            dir: None,
        };
        let mut seen = BTreeSet::new();
        let mut i = 0;
        while let Some(item) = items.get(i) {
            let (flag, inline) = item
                .split_once('=')
                .map_or((item.as_str(), None), |(k, v)| (k, Some(v)));
            if matches!(flag, "--help" | "-h") {
                return Ok(CliCommand::Help);
            }
            if !seen.insert(flag) {
                return Err(CliError::new(format!("duplicate {flag}")));
            }
            let value = take_flag_value(items, &mut i, inline, flag)?;
            if inline.is_none() && value.starts_with('-') {
                return Err(CliError::new(format!("missing {flag} value")));
            }
            match flag {
                "--case" | "--vary" => {
                    let choices = if flag == "--case" {
                        &mut args.cases
                    } else {
                        &mut args.factors
                    };
                    choices.retain(|&name| name == value);
                    if choices.is_empty() {
                        return Err(CliError::new(format!(
                            "unknown sensitivity {flag} '{value}'"
                        )));
                    }
                }
                "--seeds" => {
                    args.seeds = parse_bounded_seeds(&value, flag, DEFAULT_FULL_ADR_SEEDS.len())?;
                    args.seeds.sort_unstable();
                }
                "--output" => args.output = Some(value.into()),
                "--run-dir" => args.dir = Some(value.into()),
                _ => {
                    return Err(CliError::new(format!(
                        "unknown sensitivity option '{flag}'"
                    )));
                }
            }
            i += 1;
        }
        let development = args
            .seeds
            .iter()
            .all(|s| DEFAULT_PR_SMOKE_SEEDS.contains(s));
        let extended = args.dir.is_some()
            && args
                .seeds
                .iter()
                .all(|s| DEFAULT_FULL_ADR_SEEDS.contains(s));
        if !development && !extended {
            return Err(CliError::new(
                "use seeds 1000..=1004 or, with --run-dir, 10000..=10019",
            ));
        }
        Ok(CliCommand::SensitivityExperiment(args))
    }

    pub(crate) fn execute(&self) -> Result<(), Error> {
        if let Some(path) = &self.output
            && path.try_exists()?
        {
            return Err(format!("output '{}' already exists", path.display()).into());
        }
        let inputs = locked_dag_inputs(SuiteTier::Smoke, &[SCENARIO.to_owned()], None, 1)?;
        let source = &inputs.scenarios[SCENARIO];
        let [direct, tor] = inputs.profiles.as_slice() else {
            return Err("missing calibrated controls".into());
        };
        let control = Arm::control(source, direct)?;
        let reference = Arm::control(source, tor)?;
        let mut arms = BTreeMap::new();
        for &name in &self.factors {
            arms.insert(name, control.vary(name)?);
        }
        let mut parameters = BTreeMap::from([
            ("direct".to_owned(), control.parameters()?),
            ("tor".to_owned(), reference.parameters()?),
        ]);
        for (&name, arm) in &arms {
            parameters.insert(name.to_owned(), arm.parameters()?);
        }
        let settings = object([
            (
                "source_profiles_sha256",
                object([
                    ("direct", Json::string(&direct.sha256)),
                    ("tor", Json::string(&tor.sha256)),
                ]),
            ),
            ("parameters", Json::Object(parameters)),
        ]);
        let settings_hash = digest(&settings)?;
        let build = Json::string(sha256_hex(&fs::read(std::env::current_exe()?)?));
        if let Some(dir) = &self.dir {
            fs::create_dir_all(dir)?;
        }
        let mut runs = Vec::new();
        for &case in &self.cases {
            for &seed in &self.seeds {
                let trial = Trial::new(source, case, seed)?;
                let key = object([
                    ("build_sha256", build.clone()),
                    (
                        "input_sha256",
                        digest(&Json::Array(vec![
                            settings_hash.clone(),
                            trial.fixed.clone(),
                        ]))?,
                    ),
                    ("fixed", trial.fixed.clone()),
                ]);
                let path = self
                    .dir
                    .as_ref()
                    .map(|dir| dir.join(format!("{case}-{seed}.json")));
                let row = checkpoint("sensitivity", path.as_deref(), &settings, key, || {
                    report::run(&trial, &control, &reference, &arms)
                })
                .map_err(|err| format!("sensitivity {case} seed {seed}: {err}"))?;
                if self.output.is_some() {
                    runs.push(row);
                }
            }
        }
        if let Some(path) = &self.output {
            crate::evidence::save(path, &document("sensitivity", &settings, runs)?)?;
        }
        Ok(())
    }
}

fn document(kind: &str, settings: &Json, runs: Vec<Json>) -> Result<String, Error> {
    Ok(object([
        ("kind", Json::string(format!("{kind}_experiment"))),
        ("schema_version", Json::uint(1)),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
        ("observation_parity", Json::Bool(true)),
        ("settings", settings.clone()),
        ("runs", Json::Array(runs)),
    ])
    .to_canonical_compact()?)
}

pub(super) fn checkpoint(
    kind: &str,
    path: Option<&Path>,
    settings: &Json,
    key: Json,
    run: impl FnOnce() -> Result<Json, Error>,
) -> Result<Json, Error> {
    const LIMIT: u64 = 256 * 1024;
    let seal = |result: Json| -> Result<Json, Error> {
        let hash = digest(&Json::Array(vec![key.clone(), result.clone()]))?;
        Ok(object([
            ("key", key.clone()),
            ("result", result),
            ("record_sha256", hash),
        ]))
    };
    if let Some(path) = path
        && path.try_exists()?
    {
        let mut bytes = String::new();
        File::open(path)?
            .take(LIMIT + 1)
            .read_to_string(&mut bytes)?;
        if bytes.len() as u64 > LIMIT {
            return Err(format!("oversized {kind} checkpoint").into());
        }
        let saved = Json::parse(&bytes)?;
        let fields = saved
            .as_object()
            .and_then(|o| o.get("runs"))
            .and_then(Json::as_array)
            .and_then(|rows| rows.first())
            .and_then(Json::as_object)
            .ok_or_else(|| format!("invalid {kind} checkpoint"))?;
        if fields.get("key") != Some(&key) {
            return Err(format!("stale inputs or mixed-build {kind} checkpoint").into());
        }
        let row = seal(
            fields
                .get("result")
                .ok_or_else(|| format!("missing {kind} result"))?
                .clone(),
        )?;
        if document(kind, settings, vec![row.clone()])? != bytes {
            return Err(format!("damaged {kind} checkpoint").into());
        }
        println!("Reused {}", path.display());
        return Ok(row);
    }
    let row = seal(run()?)?;
    if let Some(path) = path {
        let bytes = document(kind, settings, vec![row.clone()])?;
        if bytes.len() as u64 > LIMIT {
            return Err(format!("{kind} checkpoint exceeds size limit").into());
        }
        let mut file =
            tempfile::NamedTempFile::new_in(path.parent().ok_or("missing run directory")?)?;
        file.write_all(bytes.as_bytes())?;
        file.as_file().sync_all()?;
        file.persist_noclobber(path)?;
    }
    Ok(row)
}
