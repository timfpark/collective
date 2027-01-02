//! Bounded evidence files and common Full and protected gates for supplemental
//! experiments. Ordinary suites check their own floors, not these observations.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::cli::{CliError, parse_bounded_seeds, parse_jobs_value, take_flag_value};
use crate::compare::{
    CompareOptions, FULL_ADR_MIN_SEEDS, ParsedScorecardReport, StatisticalClassification as Class,
    ThresholdsConfig, compare_scorecards,
};
use crate::config::sha256_hex;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::suite::{SuiteRunOptions, SuiteTier, run_suite, validate_holdout_seeds};

type Error = Box<dyn std::error::Error + Send + Sync>;

pub(crate) const UNSEEN: &str = "holdout-unseen";
pub(crate) const MAX_RECORD_BYTES: u64 = 16 << 20;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Evidence {
    pub output: PathBuf,
    pub raw_dir: Option<PathBuf>,
    pub protected: Option<Protected>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Protected {
    pub frozen_full: PathBuf,
    pub extra: Vec<u64>,
    pub jobs: usize,
}

impl Evidence {
    pub fn parse(items: &[String]) -> Result<Self, CliError> {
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
                "--extra-seeds" if holdout => {
                    extra = Some(parse_bounded_seeds(&value, flag, FULL_ADR_MIN_SEEDS)?);
                }
                "--jobs" if holdout => jobs = parse_jobs_value(&value)?,
                _ => {
                    return Err(CliError::new(format!("invalid evidence option '{flag}'")));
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
        Ok(Self {
            output,
            raw_dir,
            protected,
        })
    }

    pub fn check_paths(&self, raw_names: impl IntoIterator<Item = String>) -> Result<(), Error> {
        if self.output.try_exists()? {
            return Err(
                format!("evidence output '{}' already exists", self.output.display()).into(),
            );
        }
        let name = self
            .output
            .file_name()
            .ok_or("expected an output filename")?;
        let parent = self.output.parent().ok_or("missing output parent")?;
        let output = parent.join(".").canonicalize()?.join(name);
        if let Some(dir) = &self.raw_dir {
            if !dir.is_dir() {
                return Err(format!("expected an existing --raw-dir '{}'", dir.display()).into());
            }
            let dir = dir.canonicalize()?;
            for name in raw_names {
                let path = dir.join(name);
                if path == output || path.try_exists()? {
                    return Err(
                        format!("need an unused raw report path '{}'", path.display()).into(),
                    );
                }
            }
        }
        Ok(())
    }
}

impl Protected {
    pub fn read_full(&self) -> Result<Vec<u8>, Error> {
        let mut bytes = Vec::new();
        File::open(&self.frozen_full)
            .and_then(|file| file.take(MAX_RECORD_BYTES + 1).read_to_end(&mut bytes))
            .map_err(|e| {
                format!(
                    "cannot read frozen Full '{}': {e}",
                    self.frozen_full.display()
                )
            })?;
        if bytes.len() as u64 > MAX_RECORD_BYTES {
            return Err("frozen Full record exceeds the size limit".into());
        }
        Ok(bytes)
    }

    pub fn ordinary_suites(&self) -> Result<Json, Error> {
        let tier = SuiteTier::Holdout;
        validate_holdout_seeds(tier.default_seeds())?;
        let thresholds_text = fs::read_to_string("scorecard/thresholds.json")?;
        let thresholds = ThresholdsConfig::parse_str(&thresholds_text)?;
        Ok(object([
            (
                "thresholds_sha256",
                Json::string(sha256_hex(thresholds_text.as_bytes())),
            ),
            (
                "pr_smoke",
                floors(SuiteTier::Smoke, self.jobs, &thresholds)?,
            ),
            ("full_adr", floors(SuiteTier::Full, self.jobs, &thresholds)?),
            ("holdout", floors(tier, self.jobs, &thresholds)?),
        ]))
    }
}

pub(crate) fn save(path: &Path, contents: &str) -> Result<(), Error> {
    File::create_new(path)
        .and_then(|mut file| file.write_all(contents.as_bytes()))
        .map_err(|e| format!("cannot save new evidence '{}': {e}", path.display()).into())
}

pub(crate) fn bounded_read(path: &Path, limit: u64) -> Result<String, Error> {
    let mut text = String::new();
    File::open(path)?
        .take(limit + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > limit {
        return Err(format!("oversized evidence: {}", path.display()).into());
    }
    Ok(text)
}

pub(crate) fn publish(path: &Path, contents: &str, pending: &str) -> Result<(), Error> {
    let mut file = tempfile::Builder::new()
        .prefix(pending)
        .suffix(".partial")
        .tempfile_in(path.parent().ok_or("missing evidence directory")?)?;
    file.write_all(contents.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path)?;
    Ok(())
}

// A later evidence-only commit must not invalidate the frozen code revision.
pub(crate) fn clean_revision() -> Result<String, Error> {
    code_revision(true)
}

pub(crate) fn code_revision(require_clean: bool) -> Result<String, Error> {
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
    let dirty = !git(&["status", "--porcelain"])?.is_empty();
    if dirty && require_clean {
        return Err("evidence requires committed code and scorecard inputs".into());
    }
    let revision = git(&["log", "-1", "--format=%H"])?;
    if revision.is_empty() {
        return Err("cannot identify the code revision".into());
    }
    Ok(if dirty {
        format!("{revision}-dirty")
    } else {
        revision
    })
}

pub(crate) fn verify_freeze(previous: &[u8], replay: &str) -> Result<(), Error> {
    if previous != replay.as_bytes() {
        return Err("frozen Full record differs from replay; refusing to run Holdout".into());
    }
    Ok(())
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
            "reject: {label} scorecard failed: {}",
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
}
