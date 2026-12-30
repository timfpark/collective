//! A slot commits only after two fresh simulations agree. No timers, stores,
//! host state or partially completed pass are inputs to a subsequent run.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};

use crate::cli::{CliCommand, CliError, parse_bounded_seeds, take_flag_value};
use crate::config::sha256_hex;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::read_sim::{COHORT, Links, PROFILES};
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::DEFAULT_FULL_ADR_SEEDS;

use super::{BUDGET, Error, INTERVAL, MAX_STEPS, MINUTE_NS, PERIODS, PROVIDERS, run};

const SCENARIO: &str = "synthetic-calendar-90d-v1";
const MANIFEST: &str = "manifest.json";
const PENDING: &str = ".calendar-pending-";
const MAX_PAIR_BYTES: u64 = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    dir: PathBuf,
    seeds: Vec<u64>,
    partition: Range<usize>,
    check: bool,
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        let mut dir = None;
        let mut seeds = vec![DEFAULT_FULL_ADR_SEEDS[0]];
        let mut partition = None;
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
                    dir = Some(PathBuf::from(path));
                }
                "--seeds" => {
                    let value = take_flag_value(items, &mut i, inline, flag)?;
                    seeds = parse_bounded_seeds(&value, flag, DEFAULT_FULL_ADR_SEEDS.len())?;
                    if !seeds.iter().all(|s| DEFAULT_FULL_ADR_SEEDS.contains(s)) {
                        return Err(CliError::new("calendar seeds must be in 10000..=10019"));
                    }
                    seeds.sort_unstable();
                }
                "--partition" => partition = Some(take_flag_value(items, &mut i, inline, flag)?),
                _ => return Err(CliError::new(format!("unknown calendar option '{flag}'"))),
            }
            i += 1;
        }
        let count = seeds.len() * PROFILES.len();
        let partition = match partition {
            None => 0..count,
            Some(_) if check => return Err(CliError::new("--check requires the whole run")),
            Some(value) => {
                let invalid = || {
                    CliError::new(format!(
                        "expected --partition I/N with 1 <= I <= N <= {count}"
                    ))
                };
                let (i, n) = value.split_once('/').ok_or_else(invalid)?;
                let i = i.parse::<usize>().map_err(|_| invalid())?;
                let n = n.parse::<usize>().map_err(|_| invalid())?;
                if i == 0 || i > n || n > count {
                    return Err(invalid());
                }
                (i - 1) * count / n..i * count / n
            }
        };
        Ok(CliCommand::CalendarExperiment(Self {
            dir: dir.ok_or_else(|| CliError::new("missing --run-dir"))?,
            seeds,
            partition,
            check,
        }))
    }

    fn config(&self, links: &Links) -> Json {
        let times = PERIODS.map(|(name, start, end)| {
            let ns = [start, end].map(|t| Json::uint(t * MINUTE_NS));
            (name.to_owned(), Json::Array(ns.into()))
        });
        object([
            ("scenario", Json::string(SCENARIO)),
            (
                "recipe_sha256",
                Json::string(sha256_hex(include_bytes!("schedule.rs"))),
            ),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            (
                "seeds",
                Json::Array(self.seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("cohort", Json::string(COHORT)),
            ("link_profiles_sha256", links.hashes()),
            ("budget_bytes", Json::uint(BUDGET)),
            ("max_steps", Json::uint(MAX_STEPS)),
            ("sample_interval_ns", Json::uint(INTERVAL * MINUTE_NS)),
            ("periods_ns", Json::Object(times.into())),
        ])
    }

    pub(crate) fn execute(&self) -> Result<(), Error> {
        let links = Links::load()?;
        let build = sha256_hex(&fs::read(std::env::current_exe()?)?);
        let config = self.config(&links);
        let config_hash = digest(&config)?;
        let slots: Vec<_> = self
            .seeds
            .iter()
            .flat_map(|&seed| {
                PROFILES.map(|(profile, _)| {
                    (seed, profile, format!("{SCENARIO}-{profile}-{seed}.json"))
                })
            })
            .collect();
        if !self.check {
            fs::create_dir_all(&self.dir)?;
        }
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name
                .to_str()
                .ok_or("unexpected calendar evidence filename")?;
            if !entry.file_type()?.is_file()
                || !(name == MANIFEST
                    || slots.iter().any(|(_, _, file)| file == name)
                    || name.starts_with(PENDING) && name.ends_with(".partial"))
            {
                return Err(format!("unexpected or duplicate calendar evidence: {name}").into());
            }
        }

        let manifest = self.dir.join(MANIFEST);
        let sealed = manifest.try_exists()?;
        let mut pairs = Vec::new();
        let mut pending = Vec::new();
        for (index, (seed, profile, file)) in slots.iter().enumerate() {
            let key = object([
                ("scenario", Json::string(SCENARIO)),
                ("profile", Json::string(*profile)),
                ("seed", Json::uint(*seed)),
                ("build_sha256", Json::string(&build)),
                ("config_sha256", Json::string(&config_hash)),
            ]);
            let path = self.dir.join(file);
            if path.try_exists()? {
                pairs.push(load_pair(&path, key)?);
            } else if self.check || sealed {
                return Err(format!("incomplete calendar run: missing {file}").into());
            } else {
                pairs.push(Json::Null);
                if self.partition.contains(&index) {
                    pending.push((index, key, path));
                }
            }
        }

        // Validate *all* existing evidence before adding anything to a run.
        for (index, key, path) in pending {
            let (seed, profile, _) = slots[index];
            let (_, network) = links.broadband(profile, BUDGET)?;
            let first = run(seed, &network)?;
            if first != run(seed, &network)? {
                return Err(format!("calendar replay mismatch: {profile} seed {seed}").into());
            }
            pairs[index] = record(key, first)?;
            publish(&path, &pairs[index].to_canonical_pretty()?)?;
            println!("Completed {SCENARIO} {profile} seed {seed}");
        }
        let completed = pairs.iter().filter(|p| !p.is_null()).count();
        if completed != slots.len() {
            println!(
                "Calendar checkpoint: {completed}/{} pairs; no complete manifest",
                slots.len()
            );
            return Ok(());
        }
        let (by_seed, _) = pairs.as_chunks::<{ PROFILES.len() }>();
        for [direct, tor] in by_seed {
            let direct = field(direct, "result")?;
            let tor = field(tor, "result")?;
            if field(direct, "schedule_sha256")? != field(tor, "schedule_sha256")? {
                return Err("calendar differs across link profiles".into());
            }
        }
        let report = object([
            ("kind", Json::string("calendar_experiment")),
            ("schema_version", Json::uint(1)),
            ("build_sha256", Json::string(build)),
            ("config_sha256", Json::string(config_hash)),
            ("config", config),
            ("pairs", Json::Array(pairs)),
        ])
        .to_canonical_pretty()?;
        if sealed {
            if bounded_read(&manifest, 1 << 20)? != report {
                return Err("calendar manifest does not match the complete run".into());
            }
        } else if self.check {
            return Err("incomplete calendar run: no manifest".into());
        } else {
            publish(&manifest, &report)?;
        }
        println!("Calendar complete: {completed} replayed pairs");
        Ok(())
    }
}

fn field<'a>(value: &'a Json, name: &str) -> Result<&'a Json, Error> {
    value
        .as_object()
        .and_then(|o| o.get(name))
        .ok_or_else(|| format!("missing calendar field {name}").into())
}

fn count(value: &Json, name: &str) -> Result<u64, Error> {
    field(value, name)?
        .as_u64()
        .ok_or_else(|| format!("invalid calendar counter {name}").into())
}

fn digest(value: &Json) -> Result<String, Error> {
    Ok(sha256_hex(value.to_canonical_compact()?.as_bytes()))
}

fn load_pair(path: &Path, key: Json) -> Result<Json, Error> {
    let bytes = bounded_read(path, MAX_PAIR_BYTES)?;
    let saved = Json::parse(&bytes)?;
    if field(&saved, "key")? != &key {
        return Err(format!("stale or mixed-build calendar pair: {}", path.display()).into());
    }
    let expected = record(key, field(&saved, "result")?.clone())?;
    if expected.to_canonical_pretty()? != bytes {
        return Err(format!("damaged calendar pair: {}", path.display()).into());
    }
    Ok(expected)
}

fn record(key: Json, result: Json) -> Result<Json, Error> {
    let check_hash = |value: &Json, name| -> Result<(), Error> {
        if !field(value, name)?.as_str().is_some_and(|s| {
            s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        }) {
            return Err(format!("invalid calendar digest {name}").into());
        }
        Ok(())
    };
    check_hash(&result, "schedule_sha256")?;
    check_hash(&result, "trace_sha256")?;
    if count(&result, "trace_events")? == 0 || !(1..=MAX_STEPS).contains(&count(&result, "steps")?)
    {
        return Err("invalid calendar trace length".into());
    }
    let mut tx = 0u128;
    let mut rx = 0u128;
    for (name, start, end) in PERIODS {
        let period = field(field(&result, "periods")?, name)?;
        check_hash(period, "observations_sha256")?;
        let attempts = u128::from(count(period, "verified")?)
            + u128::from(count(period, "unreachable")?)
            + u128::from(count(period, "timed_out")?);
        if attempts != u128::from((end - start) / INTERVAL) * PROVIDERS.len() as u128 {
            return Err(format!("incomplete calendar observations: {name}").into());
        }
        tx += u128::from(count(period, "tx_bytes")?);
        rx += u128::from(count(period, "rx_bytes")?);
    }
    if tx != u128::from(count(&result, "total_tx_bytes")?)
        || rx != u128::from(count(&result, "total_rx_bytes")?)
    {
        return Err("calendar period traffic does not reconcile".into());
    }
    let hash = digest(&Json::Array(vec![key.clone(), result.clone()]))?;
    Ok(object([
        ("key", key),
        ("result", result),
        ("pair_sha256", Json::string(hash)),
    ]))
}

fn bounded_read(path: &Path, limit: u64) -> Result<String, Error> {
    let mut text = String::new();
    File::open(path)?
        .take(limit + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > limit {
        return Err("oversized calendar evidence".into());
    }
    Ok(text)
}

fn publish(path: &Path, contents: &str) -> Result<(), Error> {
    let mut file = tempfile::Builder::new()
        .prefix(PENDING)
        .suffix(".partial")
        .tempfile_in(path.parent().ok_or("missing evidence directory")?)?;
    file.write_all(contents.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path)?;
    Ok(())
}
