//! ADR 0020 B3 acceptance only. A protected run must first reproduce the
//! entire frozen Full record, including the hash of every B2 observation.
//! Ordinary suites check the existing floors, not the supplemental fixture.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::report::{self, Report};
use super::{Error, scoring};
use crate::cli::{CliCommand, CliError, parse_jobs_value, parse_seed_list, take_flag_value};
use crate::compare::{
    CompareOptions, FULL_ADR_MIN_SEEDS, ParsedScorecardReport, StatisticalClassification as Class,
    ThresholdsConfig, compare_scorecards,
};
use crate::config::sha256_hex;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::{SuiteRunOptions, SuiteTier, run_suite, validate_holdout_seeds};

const UNSEEN: &str = "holdout-unseen";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Evidence {
    output: PathBuf,
    raw_dir: Option<PathBuf>,
    protected: Option<Protected>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Protected {
    frozen_full: PathBuf,
    extra: Vec<u64>,
    jobs: usize,
}

impl Evidence {
    pub fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        if items.iter().any(|s| matches!(s.as_str(), "-h" | "--help")) {
            return Ok(CliCommand::Help);
        }
        let holdout = items[0] == "holdout";
        let mut output = None;
        let mut raw_dir = None;
        let mut frozen = None;
        let mut extra = None;
        let mut jobs = 1;
        let mut seen = BTreeSet::new();
        let mut i = 1;
        while let Some(item) = items.get(i) {
            let (flag, inline) = item
                .split_once('=')
                .map_or((item.as_str(), None), |(k, v)| (k, Some(v)));
            if !seen.insert(flag) {
                return Err(CliError::new(format!("duplicate {flag}")));
            }
            let value = take_flag_value(items, &mut i, inline, flag)?;
            match flag {
                "--output" => output = Some(PathBuf::from(value)),
                "--raw-dir" => raw_dir = Some(PathBuf::from(value)),
                "--frozen-full" if holdout => frozen = Some(PathBuf::from(value)),
                "--extra-seeds" if holdout => extra = Some(parse_seed_list(&value)?),
                "--jobs" if holdout => jobs = parse_jobs_value(&value)?,
                _ => {
                    return Err(CliError::new(format!(
                        "invalid bootstrap evidence option '{flag}'"
                    )));
                }
            }
            i += 1;
        }
        let output = output.ok_or_else(|| CliError::new("missing --output"))?;
        let protected = if holdout {
            let frozen_full =
                frozen.ok_or_else(|| CliError::new("holdout requires --frozen-full"))?;
            if frozen_full == output {
                return Err(CliError::new("cannot overwrite the frozen Full record"));
            }
            let extra = extra.ok_or_else(|| CliError::new("holdout requires --extra-seeds"))?;
            validate_holdout_seeds(&extra).map_err(|e| CliError::new(e.to_string()))?;
            if extra.len() != FULL_ADR_MIN_SEEDS
                || extra
                    .iter()
                    .any(|s| SuiteTier::Holdout.default_seeds().contains(s))
            {
                return Err(CliError::new(
                    "supply 20 new seeds disjoint from the locked Holdout",
                ));
            }
            Some(Protected {
                frozen_full,
                extra,
                jobs,
            })
        } else {
            None
        };
        Ok(CliCommand::BootstrapEvidence(Self {
            output,
            raw_dir,
            protected,
        }))
    }

    fn run(
        &self,
        tier: SuiteTier,
        id: &str,
        seeds: &[u64],
        revision: &str,
    ) -> Result<Report, Error> {
        let report = report::measure(tier, id, seeds, Some(revision))?;
        if let Some(dir) = &self.raw_dir
            && !(tier == SuiteTier::Full && self.protected.is_some())
        {
            save(&dir.join(format!("bootstrap-{id}.json")), &report.raw)?;
        }
        print!("{}", report.summary);
        Ok(report)
    }

    pub fn execute(&self) -> Result<(), Error> {
        if self.output.try_exists()? {
            return Err(
                format!("evidence output '{}' already exists", self.output.display()).into(),
            );
        }
        if let Some(dir) = &self.raw_dir {
            if !dir.is_dir() {
                return Err(format!("expected an existing --raw-dir '{}'", dir.display()).into());
            }
            let ids: &[_] = if self.protected.is_some() {
                &[SuiteTier::Holdout.default_seed_set_id(), UNSEEN]
            } else {
                &[SuiteTier::Full.default_seed_set_id()]
            };
            for id in ids {
                let path = dir.join(format!("bootstrap-{id}.json"));
                if path == self.output || path.try_exists()? {
                    return Err(
                        format!("need an unused raw report path '{}'", path.display()).into(),
                    );
                }
            }
        }
        let revision = clean_revision()?;
        let tier = SuiteTier::Full;
        let full = self.run(
            tier,
            tier.default_seed_set_id(),
            tier.default_seeds(),
            &revision,
        )?;
        let frozen = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("bootstrap_full")),
            ("git_commit", Json::string(&revision)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("workload", report::workload()),
            ("conditions", report::conditions()),
            ("analysis", scoring::analysis()),
            ("safety_and_replay_passed", Json::Bool(true)),
            ("full_adr", full.snapshot),
        ])
        .to_canonical_pretty()?;
        let Some(gate) = &self.protected else {
            save(&self.output, &frozen)?;
            println!("Full frozen; no adoption verdict before the protected gate.");
            return Ok(());
        };
        let previous = fs::read(&gate.frozen_full).map_err(|e| {
            format!(
                "cannot read frozen Full '{}': {e}",
                gate.frozen_full.display()
            )
        })?;
        verify_freeze(&previous, &frozen)?;

        let tier = SuiteTier::Holdout;
        validate_holdout_seeds(tier.default_seeds())?;
        let thresholds_text = fs::read_to_string("scorecard/thresholds.json")?;
        let thresholds = ThresholdsConfig::parse_str(&thresholds_text)?;
        let smoke = floors(SuiteTier::Smoke, gate.jobs, &thresholds)?;
        let ordinary_full = floors(SuiteTier::Full, gate.jobs, &thresholds)?;
        let ordinary_holdout = floors(tier, gate.jobs, &thresholds)?;
        let locked = self.run(
            tier,
            tier.default_seed_set_id(),
            tier.default_seeds(),
            &revision,
        )?;
        let unseen = self.run(tier, UNSEEN, &gate.extra, &revision)?;
        if clean_revision()? != revision {
            return Err("revision changed during the bootstrap gate".into());
        }
        let (decision, reason) = verdict([&full.classes, &locked.classes, &unseen.classes]);
        let record = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("bootstrap_acceptance")),
            ("git_commit", Json::string(revision)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("frozen_full_sha256", Json::string(sha256_hex(&previous))),
            ("analysis", scoring::analysis()),
            ("safety_and_replay_passed", Json::Bool(true)),
            ("holdout", locked.snapshot),
            ("holdout_unseen", unseen.snapshot),
            (
                "default_scorecard",
                object([
                    (
                        "thresholds_sha256",
                        Json::string(sha256_hex(thresholds_text.as_bytes())),
                    ),
                    ("pr_smoke", smoke),
                    ("full_adr", ordinary_full),
                    ("holdout", ordinary_holdout),
                ]),
            ),
            ("verdict", Json::string(decision)),
            ("reason", Json::string(&reason)),
        ]);
        save(&self.output, &record.to_canonical_pretty()?)?;
        println!("Bootstrap simulation: {decision}. {reason}");
        Ok(())
    }
}

fn save(path: &Path, contents: &str) -> Result<(), Error> {
    File::create_new(path)
        .and_then(|mut file| file.write_all(contents.as_bytes()))
        .map_err(|e| format!("cannot save new evidence '{}': {e}", path.display()).into())
}

// A later evidence-only commit must not invalidate the frozen code revision.
fn clean_revision() -> Result<String, Error> {
    let git = |args: &[&str]| -> Result<String, Error> {
        let result = Command::new("git")
            .args(["--no-pager", "--no-optional-locks"])
            .args(args)
            .args([
                "--",
                "crates",
                "Cargo.toml",
                "Cargo.lock",
                "rust-toolchain.toml",
                "scenarios",
                "scorecard/baselines",
                "scorecard/thresholds.json",
            ])
            .output()?;
        if !result.status.success() {
            return Err(format!(
                "git {} failed; run evidence from the repository root",
                args[0]
            )
            .into());
        }
        Ok(String::from_utf8(result.stdout)?.trim().to_owned())
    };
    if !git(&["status", "--porcelain"])?.is_empty() {
        return Err("bootstrap evidence requires committed code and scorecard inputs".into());
    }
    let revision = git(&["log", "-1", "--format=%H"])?;
    if revision.is_empty() {
        return Err("cannot identify the bootstrap code revision".into());
    }
    Ok(revision)
}

fn verify_freeze(previous: &[u8], replay: &str) -> Result<(), Error> {
    if previous != replay.as_bytes() {
        return Err("frozen Full record differs from replay; refusing to run Holdout".into());
    }
    Ok(())
}

fn verdict(batches: [&BTreeMap<&str, Class>; 3]) -> (&'static str, String) {
    for (tier, batch) in ["full_adr", "holdout", "holdout_unseen"]
        .into_iter()
        .zip(batches)
    {
        for &profile in SuiteTier::Full.required_profiles() {
            let class = batch.get(profile).copied().unwrap_or(Class::NotApplicable);
            match class {
                Class::Improved => {}
                Class::InsufficientSeeds | Class::NotApplicable => {
                    return (
                        "inconclusive",
                        format!("{tier}/{profile}: incomplete evidence; retain hints only"),
                    );
                }
                Class::Regressed | Class::Noise => {
                    return (
                        "reject",
                        format!(
                            "{tier}/{profile}: no confirmed practical completion gain; retain hints only"
                        ),
                    );
                }
            }
        }
    }
    ("accept", "Verified-page gains confirmed on each profile and all active floors passed. B2 simulation only; no default change.".into())
}

fn floors(tier: SuiteTier, jobs: usize, thresholds: &ThresholdsConfig) -> Result<Json, Error> {
    let label = tier.label();
    let baseline = fs::read_to_string(format!("scorecard/baselines/{label}.json"))?;
    let suite = run_suite(
        tier,
        &SuiteRunOptions {
            scenarios_dir: &Path::new("scenarios").join(label),
            profiles_dir: Path::new("scenarios/profiles"),
            scenario_filter: &[],
            seeds_override: None,
            extra_seeds: None,
            seed_set_id_override: None,
            jobs,
        },
    )?;
    let raw = suite.to_canonical_json()?;
    let comparison = compare_scorecards(
        &ParsedScorecardReport::parse_str(&baseline)?,
        &ParsedScorecardReport::parse_str(&raw)?,
        thresholds,
        CompareOptions::default(),
    )?;
    if !comparison.passed || !suite.all_safety_invariants_passed {
        return Err(format!(
            "reject: {label} scorecard failed; retain hints only: {}",
            comparison.collect_failure_messages().join("; ")
        )
        .into());
    }
    let rows = &comparison.metric_rows;
    let changes = rows
        .iter()
        .filter(|r| matches!(r.classification, Class::Improved | Class::Regressed))
        .map(|r| {
            object([
                ("scenario", Json::string(&r.scenario)),
                ("profile", Json::string(&r.profile)),
                ("metric", Json::string(&r.metric)),
                ("classification", Json::string(r.classification.as_str())),
                ("unit", Json::string(r.unit.as_str())),
                ("baseline", Json::opt_float(r.baseline_median)),
                ("candidate", Json::opt_float(r.candidate_median)),
                ("floor", Json::float(r.floor)),
            ])
        });
    println!("Ordinary {label}: {} active floors passed", rows.len());
    Ok(object([
        ("passed", Json::Bool(comparison.passed)),
        ("active_stage", Json::uint(comparison.active_stage)),
        ("seed_set_id", Json::string(&comparison.seed_set_id)),
        (
            "seeds",
            Json::Array(comparison.seeds.iter().copied().map(Json::uint).collect()),
        ),
        ("metric_rows", Json::uint(rows.len() as u64)),
        ("significant_changes", Json::Array(changes.collect())),
        (
            "warning_rows",
            Json::uint(rows.iter().filter(|r| r.seed_breach_warning).count() as u64),
        ),
        (
            "profile_checks",
            Json::uint(comparison.invariant_checks.len() as u64),
        ),
        (
            "scenario_manifest_sha256",
            Json::string(comparison.candidate_scenario_sha256.clone()),
        ),
        (
            "link_profile_sha256",
            Json::string(comparison.candidate_profile_sha256.clone()),
        ),
        (
            "baseline_sha256",
            Json::string(sha256_hex(baseline.as_bytes())),
        ),
        ("output_sha256", Json::string(sha256_hex(raw.as_bytes()))),
        (
            "comparison_sha256",
            Json::string(sha256_hex(comparison.to_canonical_json()?.as_bytes())),
        ),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::parse_cli_args;

    #[test]
    fn protected_gate_requires_frozen_full_and_disjoint_complete_batches() {
        let parse = |tier, option, value| {
            parse_cli_args([
                "bootstrap-experiment",
                tier,
                "--output",
                "result.json",
                "--frozen-full",
                "full.json",
                option,
                value,
            ])
        };
        assert!(parse("full", "--extra-seeds", "96000..=96019").is_err());
        assert!(parse("holdout", "--seeds", "96000..=96019").is_err());
        for overlapping in [
            "1000..=1019",
            "10000..=10019",
            "90000..=90019",
            "96000..=96018",
        ] {
            assert!(parse("holdout", "--extra-seeds", overlapping).is_err());
        }
        assert!(parse("holdout", "--extra-seeds", "96000..=96019").is_ok());
        assert!(
            parse_cli_args([
                "bootstrap-experiment",
                "holdout",
                "--output",
                "result.json",
                "--extra-seeds",
                "96000..=96019"
            ])
            .is_err()
        );
    }

    #[test]
    fn no_profile_or_held_out_batch_can_be_averaged_away() {
        let good = BTreeMap::from([
            ("direct", Class::Improved),
            ("tor", Class::Improved),
            ("dual", Class::Improved),
        ]);
        let mut partial = good.clone();
        partial.remove("dual");
        assert_eq!(verdict([&partial, &good, &good]).0, "inconclusive");
        partial.insert("dual", Class::Noise);
        assert_eq!(verdict([&good, &partial, &good]).0, "reject");
        assert_eq!(verdict([&good, &good, &partial]).0, "reject");
        assert_eq!(verdict([&good, &good, &good]).0, "accept");
    }
}
