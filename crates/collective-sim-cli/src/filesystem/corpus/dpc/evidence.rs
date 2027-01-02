//! One atomic, self-checking slot per arm/profile/seed. A Full seal binds all
//! slots in canonical order. Protected collection first reproduces it without
//! consulting the Full cache.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::super::gate::adaptive::{archive, fresh};
use super::super::gate::observations::field;
use super::super::gate::{protected_draw, seed_list};
use super::super::{Draw, build_fingerprint, compression};
use super::{
    Arm, BOUNDS, BUDGET, CODECS, COPIES, EDIT_S, Files, HOSTS, INITIAL_S, Inputs, Json, P95_NS,
    P95_PERCENT, Policy, REPAIR_S, Result, Trial, USEFUL_PERCENT, WIDTH, count, hash, local,
    network, object, report, review,
};
use crate::cli::{CliCommand, CliError, parse_bounded_seeds, parse_jobs_value, take_flag_value};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, FULL_ADR_MIN_SEEDS, WILCOXON_ALPHA,
};
use crate::config::sha256_hex;
use crate::evidence::{MAX_RECORD_BYTES, Protected, code_revision, verify_freeze};
use crate::read_sim::{COHORT, Links, PROFILES};
use crate::runner::RunError;
use crate::suite::{SuiteTier, run_parallel_tasks};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Args {
    Local {
        arm: Arm,
        hardware: String,
        output: PathBuf,
    },
    Collect {
        dir: PathBuf,
        tier: SuiteTier,
        jobs: usize,
        protected: Option<Protected>,
    },
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> std::result::Result<CliCommand, CliError> {
        if items.iter().any(|s| matches!(s.as_str(), "-h" | "--help")) {
            return Ok(CliCommand::Help);
        }
        let mode = items.first().map(String::as_str);
        let tier = match mode {
            Some("smoke") => Some(SuiteTier::Smoke),
            Some("full") => Some(SuiteTier::Full),
            Some("holdout") => Some(SuiteTier::Holdout),
            Some("--local") => None,
            _ => {
                return Err(CliError::new(
                    "expected dpc-experiment smoke, full, holdout or --local",
                ));
            }
        };
        let protected = tier == Some(SuiteTier::Holdout);
        let (mut dir, mut output, mut hardware, mut frozen, mut extra) =
            (None, None, None, None, None);
        let mut arm = None;
        let mut jobs = 1;
        let mut seen = BTreeSet::new();
        let mut i = 1;
        while let Some(token) = items.get(i) {
            let (flag, inline) = token
                .split_once('=')
                .map_or((token.as_str(), None), |(k, v)| (k, Some(v)));
            if !seen.insert(flag) {
                return Err(CliError::new(format!("duplicate {flag}")));
            }
            let value = take_flag_value(items, &mut i, inline, flag)?;
            match flag {
                "--run-dir" if tier.is_some() => dir = Some(PathBuf::from(value)),
                "--jobs" if tier.is_some() => jobs = parse_jobs_value(&value)?,
                "--output" if tier.is_none() => output = Some(PathBuf::from(value)),
                "--arm" if tier.is_none() => {
                    arm = Some(
                        Arm::matrix()
                            .find(|a| a.id() == value)
                            .ok_or_else(|| CliError::new("unknown DPC-5 --arm ID; see --help"))?,
                    );
                }
                "--hardware" if tier.is_none() => {
                    if value.len() > 160
                        || value.trim().is_empty()
                        || value.starts_with('-')
                        || value.contains(char::is_control)
                    {
                        return Err(CliError::new("expected short public hardware description"));
                    }
                    hardware = Some(value);
                }
                "--frozen-full" if protected => frozen = Some(PathBuf::from(value)),
                "--extra-seeds" if protected => {
                    let seeds = parse_bounded_seeds(&value, flag, FULL_ADR_MIN_SEEDS)?;
                    fresh(&seeds)?;
                    extra = Some(seeds);
                }
                _ => return Err(CliError::new(format!("invalid DPC-5 option '{flag}'"))),
            }
            i += 1;
        }
        let args = if let Some(tier) = tier {
            let protected = if protected {
                Some(Protected {
                    frozen_full: frozen
                        .ok_or_else(|| CliError::new("holdout requires --frozen-full"))?,
                    extra: extra.ok_or_else(|| CliError::new("holdout requires --extra-seeds"))?,
                    jobs,
                })
            } else {
                None
            };
            Self::Collect {
                dir: dir.ok_or_else(|| CliError::new("missing --run-dir"))?,
                tier,
                jobs,
                protected,
            }
        } else {
            Self::Local {
                arm: arm.ok_or_else(|| CliError::new("--local requires --arm <id>"))?,
                hardware: hardware.ok_or_else(|| CliError::new("missing --hardware"))?,
                output: output.ok_or_else(|| CliError::new("missing --output"))?,
            }
        };
        Ok(CliCommand::DpcExperiment(args))
    }

    pub(crate) fn execute(&self) -> Result<()> {
        let (dir, tier, jobs, protected) = match self {
            Self::Local {
                arm,
                hardware,
                output,
            } => return local::run(*arm, hardware, output),
            Self::Collect {
                dir,
                tier,
                jobs,
                protected,
            } => (dir, *tier, *jobs, protected),
        };
        let run = Run {
            revision: code_revision(tier != SuiteTier::Smoke)?,
            links: Links::load()?,
            jobs,
        };
        if let Some(gate) = protected {
            let frozen = gate.read_full()?;
            let previous = Json::parse(std::str::from_utf8(&frozen)?)?;
            let full = SuiteTier::Full.default_seeds();
            if field(&previous, "plan")? != &run.plan("full", full)? {
                return Err("not a matching DPC-5 Full record".into());
            }
            let replay = run.collect(&dir.join("replay"), "full", full, true)?;
            verify_freeze(&frozen, &replay)?;
            let lock = object([
                ("frozen_full_sha256", Json::string(sha256_hex(&frozen))),
                ("extra_seeds", seed_list(&gate.extra)),
                ("ordinary_suites", gate.ordinary_suites()?),
                ("security_review", review()),
                ("recommendation", Json::string("blocked")),
            ]);
            archive::require(
                &dir.join("protected.json"),
                &lock.to_canonical_pretty()?,
                true,
            )?;
            run.collect(&dir.join("locked"), "locked", tier.default_seeds(), false)?;
            run.collect(&dir.join("unseen"), "unseen", &gate.extra, false)?;
        } else {
            run.collect(
                &dir.join(tier.label()),
                tier.label(),
                tier.default_seeds(),
                false,
            )?;
        }
        Ok(())
    }
}

struct Run {
    revision: String,
    links: Links,
    jobs: usize,
}

impl Run {
    fn plan(&self, tier: &str, seeds: &[u64]) -> Result<Json> {
        Ok(object([
            ("version", Json::string("dpc5-flat-4k-1mib-v1")),
            ("tier", Json::string(tier)),
            ("revision", Json::string(&self.revision)),
            ("build", build_fingerprint()?),
            ("profiles", self.links.hashes()),
            ("cohort", Json::string(COHORT)),
            ("seeds", seed_list(seeds)),
            ("passes", Json::uint(2)),
            (
                "matrix",
                Json::Array(Arm::matrix().map(Arm::json).collect()),
            ),
            ("leaf_before_encryption", compression::limits()),
            (
                "private_content",
                Json::string(
                    "only synthetic single-source leaf; no keys, dictionaries or mixed trust",
                ),
            ),
            ("metadata_compression", Json::string("none")),
            (
                "envelopes",
                Json::string("DPC-4 HPKE Base/HKDF-SHA256/ChaCha20Poly1305; full scan"),
            ),
            ("hosts", count(HOSTS)),
            ("budget_per_host", Json::uint(BUDGET)),
            ("object_cap", count(BOUNDS.max_raw_object_bytes)),
            ("copies", count(COPIES)),
            (
                "placement",
                Json::string("0 -> 1,2; readers 3,4; lose 0; 1 -> empty 3; restore offline to 5"),
            ),
            ("copy_width", count(WIDTH)),
            (
                "fault",
                Json::string("drop first prepend pull by host 1 plus personal-web schedule"),
            ),
            (
                "deadlines_s",
                object([
                    ("import", Json::uint(INITIAL_S)),
                    ("edit", Json::uint(EDIT_S)),
                    ("repair", Json::uint(REPAIR_S)),
                ]),
            ),
            ("latency_allowance_percent", Json::uint(P95_PERCENT)),
            ("latency_allowance_ns", Json::uint(P95_NS)),
            (
                "vetoes",
                Json::Array(
                    [
                        "input_or_replay_drift",
                        "data_or_pin_loss",
                        "scope_or_protection_failure",
                        "literal_disclosure",
                        "resource_limit",
                        "missed_deadline",
                        "extra_request",
                        "dense_expansion",
                        "p95_regression",
                    ]
                    .map(Json::string)
                    .into(),
                ),
            ),
            (
                "primaries",
                Json::string(
                    "blog and mixed separately: retained and one-shot sender bytes vs same protection",
                ),
            ),
            ("minimum_percent", Json::uint(USEFUL_PERCENT)),
            ("bootstrap_resamples", count(DEFAULT_BOOTSTRAP_RESAMPLES)),
            ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
            ("wilcoxon_alpha", Json::float(WILCOXON_ALPHA)),
            ("local_limits", local::limits()),
            ("security_review", review()),
            ("recommendation", Json::string("blocked")),
        ]))
    }

    fn collect(&self, dir: &Path, tier: &str, seeds: &[u64], replay: bool) -> Result<String> {
        let plan = self.plan(tier, seeds)?;
        let manifest = dir.join("manifest.json");
        let filling = !manifest.try_exists()?;
        let mut names = BTreeSet::from(["plan.json".to_owned(), "manifest.json".to_owned()]);
        for arm in Arm::matrix() {
            for (profile, _) in PROFILES {
                for seed in seeds {
                    names.insert(filename(arm, profile, *seed));
                }
            }
        }
        let path = dir.join("plan.json");
        if !path.try_exists()? {
            archive::inventory(dir, &BTreeSet::new(), filling)?;
        }
        archive::inventory(dir, &names, filling)?;
        archive::require(&path, &plan.to_canonical_pretty()?, filling)?;
        let archive = Slots {
            dir,
            filling,
            replay,
            plan_hash: hash(&plan)?,
        };
        let mut panels = report::Panels::default();
        let mut hashes = BTreeMap::new();
        let mut fixtures = Vec::new();
        let protected = matches!(tier, "locked" | "unseen");
        for batch in seeds.chunks(if protected { 1 } else { seeds.len() }) {
            let draw = if protected {
                protected_draw(batch[0])?
            } else {
                Draw::default()
            };
            let input = Arc::new(Inputs::new(false, draw)?);
            fixtures.push(input.fingerprint.clone());
            for codec in CODECS {
                let graphs = input.public(codec)?;
                for private in [false, true] {
                    let policy = Policy { codec, private };
                    let files = Files::build(&input, &graphs, policy)?;
                    for arm in
                        Arm::matrix().filter(|a| a.codec == codec && a.policy().private == private)
                    {
                        let trial = Arc::new(Trial::build(arm, &input, &files, false)?);
                        let results =
                            run_parallel_tasks(batch.len() * PROFILES.len(), self.jobs, |i| {
                                let seed = batch[i / PROFILES.len()];
                                let profile = PROFILES[i % PROFILES.len()].0;
                                let name = filename(arm, profile, seed);
                                archive
                                    .slot(&trial, &self.links, profile, seed, &name)
                                    .map(|(value, digest)| (name.clone(), profile, value, digest))
                                    .map_err(|e| RunError::new(format!("{name}: {e}")))
                            })?;
                        for (name, profile, value, digest) in results {
                            hashes.insert(name, Json::string(digest));
                            panels.entry((arm.id(), profile)).or_default().push(value);
                        }
                        println!("DPC-5 {tier} {}: {} slots", arm.id(), hashes.len());
                    }
                }
            }
        }
        let seal = object([
            ("kind", Json::string("dpc_experiment")),
            ("schema_version", Json::uint(1)),
            ("plan", plan),
            ("fixtures", Json::Array(fixtures)),
            ("slots", Json::Object(hashes)),
            ("profiles", report::summarize(&panels, seeds, tier)?),
            ("security_review", review()),
            ("recommendation", Json::string("blocked")),
        ])
        .to_canonical_pretty()?;
        if code_revision(tier != "smoke")? != self.revision
            || self.links.hashes() != Links::load()?.hashes()
            || seal.len() as u64 > MAX_RECORD_BYTES
        {
            return Err("DPC-5 inputs changed or evidence limit exceeded".into());
        }
        archive::require(&manifest, &seal, filling)?;
        println!(
            "DPC-5 {tier} {}: {}; recommendation blocked",
            manifest.display(),
            sha256_hex(seal.as_bytes())
        );
        Ok(seal)
    }
}

fn filename(arm: Arm, profile: &str, seed: u64) -> String {
    format!("{}-{profile}-{seed}.json", arm.id())
}

struct Slots<'a> {
    dir: &'a Path,
    filling: bool,
    replay: bool,
    plan_hash: String,
}

impl Slots<'_> {
    fn slot(
        &self,
        trial: &Arc<Trial>,
        links: &Links,
        profile: &str,
        seed: u64,
        name: &str,
    ) -> Result<(report::Observation, String)> {
        let path = self.dir.join(name);
        let key = object([
            ("plan_sha256", Json::string(&self.plan_hash)),
            ("profile", Json::string(profile)),
            ("seed", Json::uint(seed)),
            ("fixture", trial.input.fingerprint.clone()),
            ("storage_sha256", Json::string(hash(&trial.storage)?)),
            ("slot", Json::string(name)),
        ]);
        let present = path.try_exists()?;
        if !present && !self.filling {
            return Err("incomplete sealed DPC-5 run".into());
        }
        let raw = if present && !self.replay {
            archive::read(&path, MAX_RECORD_BYTES)?
        } else {
            let (_, config) = links.broadband(profile, BUDGET)?;
            let transport = PROFILES
                .iter()
                .find(|(name, _)| *name == profile)
                .ok_or("invalid profile")?
                .1;
            let pass = || network::run(trial, &config, transport, seed);
            let first = pass()?;
            if first != pass()? {
                return Err("DPC-5 trace or measurement replay drift".into());
            }
            let record = object([
                ("arm", trial.arm.json()),
                ("storage", trial.storage.clone()),
                ("observation", first),
                ("security_review", review()),
                ("recommendation", Json::string("blocked")),
            ]);
            archive::encode(key.clone(), record)?
        };
        let saved = Json::parse(&raw)?;
        let record = archive::decode(&raw, &saved, &key)?;
        if field(record, "storage")? != &trial.storage
            || field(record, "arm")? != &trial.arm.json()
            || field(record, "security_review")? != &review()
            || field(record, "recommendation")? != &Json::string("blocked")
        {
            return Err("mixed DPC-5 slot".into());
        }
        let value = report::Observation::read(trial, seed, field(record, "observation")?)?;
        if !present {
            archive::publish(&path, &raw)?;
        } else if self.replay {
            archive::require(&path, &raw, false)?;
        }
        Ok((value, sha256_hex(raw.as_bytes())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filesystem::corpus::dpc::{Codec, Recipients};

    #[test]
    fn resume_requires_matching_whole_slots_and_never_refills_a_seal() -> Result<()> {
        let input = Arc::new(Inputs::new(true, Draw::default())?);
        let arm = Arm {
            codec: Codec::None,
            recipients: Recipients::Public,
        };
        let files = Files::build(&input, &input.public(arm.codec)?, arm.policy())?;
        let trial = Arc::new(Trial::build(arm, &input, &files, false)?);
        let links = Links::from_dir(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles"),
        )?;
        let dir = tempfile::tempdir()?;
        let mut slots = Slots {
            dir: dir.path(),
            filling: true,
            replay: false,
            plan_hash: "original".into(),
        };
        let name = filename(arm, "tor", 1001);
        let read = |slots: &Slots| slots.slot(&trial, &links, "tor", 1001, &name);
        let digest = read(&slots)?.1;
        slots.filling = false;
        assert_eq!(read(&slots)?.1, digest);
        slots.plan_hash = "changed".into();
        assert!(read(&slots).is_err());
        slots.plan_hash = "original".into();
        std::fs::write(dir.path().join(&name), b"{")?;
        assert!(read(&slots).is_err());
        std::fs::remove_file(dir.path().join(&name))?;
        assert!(read(&slots).is_err());
        Ok(())
    }
}
