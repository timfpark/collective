//! HE-10: freeze the trial before the first observation. Only independently
//! replayed cells are resumable; never checkpoint live simulation state.

mod calibration;
pub(super) mod reads;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::cli::{CliCommand, CliError, parse_bounded_seeds, take_flag_value};
use crate::evidence::{bounded_read, publish};
use crate::read_sim::PROFILES;
use crate::suite::DEFAULT_PR_SMOKE_SEEDS;

use super::plan::MAX_STEPS;
use super::{Error, Json, Links, SIMULATOR_VERSION, object, plan, sha256_hex, time};
use calibration::{Calibration, Trial};

const MANIFEST: &str = "manifest.json";
const REPORT: &str = "report.json";
const PENDING: &str = ".scale-pending-";
const MAX_RECORD: u64 = 16 << 10;
const MAX_REPORT: u64 = 1 << 20;
const MAX_CPU_US: u64 = 60_000_000;
const MAX_RSS: u64 = 384 << 20;

fn field<'a>(json: &'a Json, key: &str) -> Result<&'a Json, Error> {
    json.as_object()
        .and_then(|map| map.get(key))
        .ok_or_else(|| format!("missing scale field {key}").into())
}

fn number(json: &Json, key: &str) -> Result<u64, Error> {
    field(json, key)?
        .as_u64()
        .ok_or_else(|| format!("invalid scale counter {key}").into())
}

fn digest(json: &Json) -> Result<Json, Error> {
    Ok(Json::string(sha256_hex(
        json.to_canonical_compact()?.as_bytes(),
    )))
}

fn build_hash() -> Result<Json, Error> {
    let mut file = File::open(std::env::current_exe()?)?;
    let mut hash = Sha256::new();
    let mut buffer = [0; 8192];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            return Ok(Json::string(format!("{:x}", hash.finalize())));
        }
        hash.update(&buffer[..n]);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    dir: PathBuf,
    seeds: Option<Vec<u64>>,
    check: bool,
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        let mut dir = None;
        let mut seeds = None;
        let mut check = false;
        let mut seen = BTreeSet::new();
        let mut i = 0;
        while let Some(item) = items.get(i) {
            let (flag, inline) = item
                .split_once('=')
                .map_or((item.as_str(), None), |(k, v)| (k, Some(v)));
            if !seen.insert(flag) {
                return Err(CliError::new(format!("duplicate {flag}")));
            }
            match flag {
                "--help" | "-h" => return Ok(CliCommand::Help),
                "--check" if inline.is_none() => check = true,
                "--run-dir" => {
                    let path = take_flag_value(items, &mut i, inline, flag)?;
                    if inline.is_none() && path.starts_with('-') {
                        return Err(CliError::new("missing --run-dir path"));
                    }
                    dir = Some(path.into());
                }
                "--seeds" => {
                    let value = take_flag_value(items, &mut i, inline, flag)?;
                    let mut selected =
                        parse_bounded_seeds(&value, flag, DEFAULT_PR_SMOKE_SEEDS.len())?;
                    if !selected.iter().all(|s| DEFAULT_PR_SMOKE_SEEDS.contains(s)) {
                        return Err(CliError::new("scale seeds must be in 1000..=1004"));
                    }
                    selected.sort_unstable();
                    seeds = Some(selected);
                }
                _ => return Err(CliError::new(format!("unknown scale option '{flag}'"))),
            }
            i += 1;
        }
        Ok(CliCommand::ScaleExperiment(Self {
            dir: dir.ok_or_else(|| CliError::new("missing --run-dir"))?,
            seeds,
            check,
        }))
    }

    pub(crate) fn execute(&self) -> Result<(), Error> {
        let ((), usage) = time(|| self.run())?;
        eprintln!(
            "scale-experiment process: {}",
            usage.json().to_canonical_compact()?
        );
        Ok(())
    }

    fn run(&self) -> Result<(), Error> {
        let links = Links::load()?;
        let (trials, inputs) = calibration::trials()?;
        if !self.check {
            fs::create_dir_all(&self.dir)?;
        }
        let mut files = BTreeSet::new();
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| "invalid scale filename")?;
            if !entry.file_type()?.is_file() {
                return Err(format!("not a regular scale file: {name}").into());
            }
            if !(name.starts_with(PENDING) && name.ends_with(".partial")) {
                files.insert(name);
                if files.len()
                    > 2 + DEFAULT_PR_SMOKE_SEEDS.len()
                        * PROFILES.len()
                        * (trials.len() + reads::CASES.len())
                {
                    return Err("too many scale evidence files".into());
                }
            }
        }
        let manifest = self.dir.join(MANIFEST);
        let existing = if files.remove(MANIFEST) {
            Some(bounded_read(&manifest, MAX_RECORD)?)
        } else if self.check || !files.is_empty() {
            return Err("missing scale manifest".into());
        } else {
            None
        };
        let seeds = match (&self.seeds, &existing) {
            (Some(seeds), _) => seeds.clone(),
            (None, Some(text)) => manifest_seeds(&Json::parse(text)?)?,
            (None, None) => DEFAULT_PR_SMOKE_SEEDS.to_vec(),
        };
        let recipe = object([
            ("kind", Json::string("scale_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            (
                "seeds",
                Json::Array(seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("link_profiles_sha256", links.hashes()),
            ("he09", inputs),
            ("he09_limits", plan::limits()),
            ("model", calibration::policy()),
            (
                "generator",
                Json::string("synthetic-dag-leaf-v1/he10-archive-v1"),
            ),
            (
                "sparse_reads",
                object(reads::CASES.map(|(id, cell)| (id, cell.recipe()))),
            ),
            ("max_steps_per_read_pass", Json::uint(MAX_STEPS)),
            ("max_cpu_us_per_replayed_cell", Json::uint(MAX_CPU_US)),
            ("max_process_rss_bytes", Json::uint(MAX_RSS)),
        ]);
        let bytes = recipe.to_canonical_pretty()?;
        if bytes.len() as u64 > MAX_RECORD {
            return Err("oversized scale manifest".into());
        }
        if let Some(saved) = existing {
            if bytes != saved {
                return Err("incompatible or damaged scale manifest".into());
            }
        } else {
            publish(&manifest, &bytes, PENDING)?;
        }
        let key = object([
            ("manifest_sha256", digest(&recipe)?),
            ("build_sha256", build_hash()?),
        ]);
        let sealed = files.remove(REPORT);
        if self.check && !sealed {
            return Err("incomplete scale experiment: no report".into());
        }
        let mut cells = BTreeMap::new();
        let mut missing = Vec::new();
        for (profile, _) in PROFILES {
            for &seed in &seeds {
                for id in trials.keys().copied().chain(reads::CASES.map(|(id, _)| id)) {
                    let slot = Slot { profile, seed, id };
                    let name = slot.name();
                    if files.remove(&name) {
                        let row = slot.load(&self.dir.join(&name), &key)?;
                        cells.insert(slot, row);
                    } else if sealed {
                        return Err(format!("incomplete scale report: missing {name}").into());
                    } else {
                        missing.push(slot);
                    }
                }
            }
        }
        if let Some(name) = files.first() {
            return Err(format!("unexpected scale evidence: {name}").into());
        }
        for slot in missing {
            let name = slot.name();
            let (row, usage) =
                time(|| slot.run(&links, &trials)).map_err(|e| format!("{name}: {e}"))?;
            if usage
                .cpu_us
                .ok_or("scale experiment requires CPU counters")?
                > MAX_CPU_US
                || usage
                    .peak_after
                    .ok_or("scale experiment requires RSS counters")?
                    > MAX_RSS
            {
                return Err(format!(
                    "scale resource limit exceeded in {name}: {}",
                    usage.json().to_canonical_compact()?
                )
                .into());
            }
            publish(&self.dir.join(&name), &slot.seal(&key, &row)?, PENDING)?;
            println!("Completed {name}");
            cells.insert(slot, row);
        }
        let report = report(&key, &seeds, &trials, &cells)?.to_canonical_pretty()?;
        if report.len() as u64 > MAX_REPORT {
            return Err("oversized scale report".into());
        }
        let path = self.dir.join(REPORT);
        if sealed {
            if bounded_read(&path, MAX_REPORT)? != report {
                return Err("damaged scale report or calibration replay divergence".into());
            }
        } else {
            publish(&path, &report, PENDING)?;
        }
        println!("Scale experiment complete: {} replayed cells", cells.len());
        Ok(())
    }
}

fn manifest_seeds(input: &Json) -> Result<Vec<u64>, Error> {
    let items = field(input, "seeds")?
        .as_array()
        .ok_or("invalid scale seeds")?;
    let seeds: Vec<_> = items.iter().filter_map(Json::as_u64).collect();
    if seeds.is_empty()
        || seeds.len() != items.len()
        || !seeds.is_sorted_by(|a, b| a < b)
        || !seeds.iter().all(|s| DEFAULT_PR_SMOKE_SEEDS.contains(s))
    {
        return Err("invalid or out-of-range scale seeds".into());
    }
    Ok(seeds)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Slot {
    profile: &'static str,
    seed: u64,
    id: &'static str,
}

impl Slot {
    fn name(self) -> String {
        format!("{}-{}-{}.json", self.profile, self.seed, self.id)
    }

    fn run(self, links: &Links, trials: &BTreeMap<&str, Trial>) -> Result<Json, Error> {
        if let Some(trial) = trials.get(self.id) {
            return trial.exact(links, self.profile, self.seed);
        }
        let (_, reads) = reads::CASES
            .into_iter()
            .find(|(id, _)| *id == self.id)
            .ok_or("unknown scale cell")?;
        let first = reads.run(links, self.profile, self.seed)?;
        if first != reads.run(links, self.profile, self.seed)? {
            return Err("scale read replay divergence".into());
        }
        Ok(first)
    }

    fn seal(self, key: &Json, row: &Json) -> Result<String, Error> {
        let payload = object([
            ("key", key.clone()),
            ("cell", Json::string(self.name())),
            ("result", row.clone()),
        ]);
        let record =
            object([("sha256", digest(&payload)?), ("payload", payload)]).to_canonical_pretty()?;
        if record.len() as u64 > MAX_RECORD {
            return Err("oversized scale checkpoint".into());
        }
        Ok(record)
    }

    fn load(self, path: &Path, key: &Json) -> Result<Json, Error> {
        let bytes = bounded_read(path, MAX_RECORD)?;
        let saved = Json::parse(&bytes)?;
        let row = field(field(&saved, "payload")?, "result")?;
        if self.seal(key, row)? != bytes {
            return Err(
                format!("damaged, stale or mixed-build scale cell: {}", self.name()).into(),
            );
        }
        Ok(row.clone())
    }
}

fn report(
    key: &Json,
    seeds: &[u64],
    trials: &BTreeMap<&str, Trial>,
    cells: &BTreeMap<Slot, Json>,
) -> Result<Json, Error> {
    let mut profiles = BTreeMap::new();
    let mut schedules = BTreeMap::new();
    for (profile, _) in PROFILES {
        let mut calibration = Calibration::default();
        let mut runs = Vec::new();
        for &seed in seeds {
            let mut exact = BTreeMap::new();
            let mut sparse = BTreeMap::new();
            for (&slot, row) in cells {
                if slot.profile != profile || slot.seed != seed {
                    continue;
                }
                let identity = if trials.contains_key(slot.id) {
                    exact.insert(slot.id, row.clone());
                    field(row, "root_cid")?
                } else {
                    sparse.insert(slot.id.into(), row.clone());
                    field(row, "schedule_sha256")?
                };
                if schedules
                    .insert((seed, slot.id), identity)
                    .is_some_and(|old| old != identity)
                {
                    return Err(format!("unmatched scale inputs: {}", slot.name()).into());
                }
            }
            calibration.compare(seed, trials, &exact)?;
            runs.push(object([
                ("seed", Json::uint(seed)),
                (
                    "he09",
                    Json::Object(
                        exact
                            .into_iter()
                            .map(|(id, row)| (id.into(), row))
                            .collect(),
                    ),
                ),
                ("sparse_reads", Json::Object(sparse)),
            ]));
        }
        profiles.insert(
            profile.into(),
            object([
                ("exact_runs", Json::Array(runs)),
                ("calibration", calibration.finish(profile)),
            ]),
        );
    }
    Ok(object([
        ("kind", Json::string("scale_experiment_report")),
        ("schema_version", Json::uint(1)),
        ("key", key.clone()),
        ("exact_replay_matched", Json::Bool(true)),
        ("profiles", Json::Object(profiles)),
    ]))
}
