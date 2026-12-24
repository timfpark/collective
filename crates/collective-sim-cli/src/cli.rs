//! Command-line argument parsing for `collective-sim-cli`.

use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;

/// Maximum seeds expanded by a single `--seeds start..=end` range token to
/// guard against accidental multi-million allocations.
const MAX_RANGE_SEEDS: u64 = 10_000;

/// Parsed top-level CLI command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CliCommand {
    Run(RunArgs),
    Smoke(SmokeArgs),
    Compare(CompareArgs),
    Help,
    Version,
}

/// Arguments for `collective-sim-cli run`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunArgs {
    pub scenario: PathBuf,
    pub profile: PathBuf,
    pub seeds: Vec<u64>,
    pub output: Option<PathBuf>,
    pub seed_set_id: Option<String>,
}

/// Arguments for `collective-sim-cli smoke`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SmokeArgs {
    pub scenarios_dir: PathBuf,
    pub profiles_dir: PathBuf,
    pub seeds: Option<Vec<u64>>,
    pub seed_set_id: Option<String>,
    pub output: Option<PathBuf>,
}

/// Arguments for `collective-sim-cli compare`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompareArgs {
    pub baseline: PathBuf,
    pub candidate: PathBuf,
    pub thresholds: PathBuf,
    pub markdown_out: Option<PathBuf>,
    pub json_out: Option<PathBuf>,
    pub allow_rebaseline_audit: bool,
}

/// CLI argument parsing error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CliError {
    pub message: String,
}

impl CliError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CliError {}

/// Render usage help text for `collective-sim-cli`.
#[must_use]
pub fn usage_text() -> &'static str {
    "Usage:\n  \
     collective-sim-cli run --scenario <path> --profile <path> --seeds <list> [--output <json>] [--seed-set-id <id>]\n  \
     collective-sim-cli smoke [--scenarios-dir <dir>] [--profiles-dir <dir>] [--seeds <list>] [--seed-set-id <id>] [--output <json>]\n  \
     collective-sim-cli compare --baseline <path> --candidate <path> --thresholds <path> [--markdown-out <path>] [--json-out <path>] [--allow-rebaseline-audit]\n\n\
     Run options:\n  \
       --scenario <path>          Path to versioned JSON scenario manifest (required)\n  \
       --profile <path>           Path to versioned JSON network link profile config (required)\n  \
       --seeds <list>             Comma-separated unique u64 seeds or start..=end ranges (required)\n  \
       --output <json>            Optional output path for ADR 0008 canonical JSON scorecard\n  \
       --seed-set-id <id>         Optional provenance seed set identifier\n\n\
     Smoke options:\n  \
       --scenarios-dir <dir>      Directory of PR smoke scenario manifests (default: scenarios/smoke)\n  \
       --profiles-dir <dir>       Directory holding direct.json and tor.json (default: scenarios/profiles)\n  \
       --seeds <list>             Optional seed list override (defaults to manifest seeds or 1000..=1004)\n  \
       --seed-set-id <id>         Optional provenance seed set identifier override\n  \
       --output <json>            Optional output path for combined canonical JSON scorecard\n\n\
     Compare options:\n  \
       --baseline <path>          Path to authoritative baseline canonical JSON (required)\n  \
       --candidate <path>         Path to candidate canonical JSON (required)\n  \
       --thresholds <path>        Path to scorecard/thresholds.json (required)\n  \
       --markdown-out <path>      Optional output path for Markdown comparison table\n  \
       --json-out <path>          Optional output path for canonical JSON comparison record\n  \
       --allow-rebaseline-audit   Permit provenance drift for explicit re-baseline audits\n\n\
     Global options:\n  \
       -h, --help                 Show this help text\n  \
       -V, --version              Show binary version\n"
}

/// Parse CLI arguments (excluding `argv[0]`).
pub fn parse_cli_args<I, S>(args: I) -> Result<CliCommand, CliError>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let items: Vec<String> = args.into_iter().map(Into::into).collect();
    if items.is_empty() {
        return Err(CliError::new(format!(
            "missing subcommand\n\n{}",
            usage_text()
        )));
    }

    match items[0].as_str() {
        "-h" | "--help" | "help" => Ok(CliCommand::Help),
        "-V" | "--version" => Ok(CliCommand::Version),
        "run" => parse_run_args(&items[1..]),
        "smoke" => parse_smoke_args(&items[1..]),
        "compare" => parse_compare_args(&items[1..]),
        other => Err(CliError::new(format!(
            "unknown subcommand '{other}' (expected 'run', 'smoke', or 'compare')\n\n{}",
            usage_text()
        ))),
    }
}

fn take_flag_value(
    items: &[String],
    idx: &mut usize,
    inline_val: Option<&str>,
    name: &str,
) -> Result<String, CliError> {
    if let Some(val) = inline_val {
        if val.is_empty() {
            return Err(CliError::new(format!("{name} requires a non-empty value")));
        }
        Ok(val.to_owned())
    } else {
        *idx += 1;
        let Some(val) = items.get(*idx) else {
            return Err(CliError::new(format!("{name} requires a value")));
        };
        if val.is_empty() {
            return Err(CliError::new(format!("{name} requires a non-empty value")));
        }
        Ok(val.clone())
    }
}

fn parse_run_args(items: &[String]) -> Result<CliCommand, CliError> {
    let mut scenario: Option<PathBuf> = None;
    let mut profile: Option<PathBuf> = None;
    let mut seeds_raw: Option<String> = None;
    let mut output: Option<PathBuf> = None;
    let mut seed_set_id: Option<String> = None;

    let mut idx = 0;
    while idx < items.len() {
        let token = items[idx].as_str();
        if token == "-h" || token == "--help" {
            return Ok(CliCommand::Help);
        }

        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (token, None),
        };

        match flag {
            "--scenario" => {
                if scenario.is_some() {
                    return Err(CliError::new("--scenario specified more than once"));
                }
                scenario = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--scenario",
                )?));
            }
            "--profile" => {
                if profile.is_some() {
                    return Err(CliError::new("--profile specified more than once"));
                }
                profile = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--profile",
                )?));
            }
            "--seeds" => {
                if seeds_raw.is_some() {
                    return Err(CliError::new("--seeds specified more than once"));
                }
                seeds_raw = Some(take_flag_value(items, &mut idx, inline_val, "--seeds")?);
            }
            "--output" => {
                if output.is_some() {
                    return Err(CliError::new("--output specified more than once"));
                }
                output = Some(PathBuf::from(take_flag_value(
                    items, &mut idx, inline_val, "--output",
                )?));
            }
            "--seed-set-id" => {
                if seed_set_id.is_some() {
                    return Err(CliError::new("--seed-set-id specified more than once"));
                }
                seed_set_id = Some(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--seed-set-id",
                )?);
            }
            unknown => {
                return Err(CliError::new(format!(
                    "unknown argument '{unknown}' for 'run'\n\n{}",
                    usage_text()
                )));
            }
        }
        idx += 1;
    }

    let scenario = scenario.ok_or_else(|| CliError::new("missing required flag --scenario"))?;
    let profile = profile.ok_or_else(|| CliError::new("missing required flag --profile"))?;
    let seeds_raw = seeds_raw.ok_or_else(|| CliError::new("missing required flag --seeds"))?;
    let seeds = parse_seed_list(&seeds_raw)?;

    Ok(CliCommand::Run(RunArgs {
        scenario,
        profile,
        seeds,
        output,
        seed_set_id,
    }))
}

fn parse_smoke_args(items: &[String]) -> Result<CliCommand, CliError> {
    let mut scenarios_dir: Option<PathBuf> = None;
    let mut profiles_dir: Option<PathBuf> = None;
    let mut seeds_raw: Option<String> = None;
    let mut seed_set_id: Option<String> = None;
    let mut output: Option<PathBuf> = None;

    let mut idx = 0;
    while idx < items.len() {
        let token = items[idx].as_str();
        if token == "-h" || token == "--help" {
            return Ok(CliCommand::Help);
        }

        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (token, None),
        };

        match flag {
            "--scenarios-dir" => {
                if scenarios_dir.is_some() {
                    return Err(CliError::new("--scenarios-dir specified more than once"));
                }
                scenarios_dir = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--scenarios-dir",
                )?));
            }
            "--profiles-dir" => {
                if profiles_dir.is_some() {
                    return Err(CliError::new("--profiles-dir specified more than once"));
                }
                profiles_dir = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--profiles-dir",
                )?));
            }
            "--seeds" => {
                if seeds_raw.is_some() {
                    return Err(CliError::new("--seeds specified more than once"));
                }
                seeds_raw = Some(take_flag_value(items, &mut idx, inline_val, "--seeds")?);
            }
            "--seed-set-id" => {
                if seed_set_id.is_some() {
                    return Err(CliError::new("--seed-set-id specified more than once"));
                }
                seed_set_id = Some(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--seed-set-id",
                )?);
            }
            "--output" => {
                if output.is_some() {
                    return Err(CliError::new("--output specified more than once"));
                }
                output = Some(PathBuf::from(take_flag_value(
                    items, &mut idx, inline_val, "--output",
                )?));
            }
            unknown => {
                return Err(CliError::new(format!(
                    "unknown argument '{unknown}' for 'smoke'\n\n{}",
                    usage_text()
                )));
            }
        }
        idx += 1;
    }

    let seeds = match seeds_raw {
        Some(raw) => Some(parse_seed_list(&raw)?),
        None => None,
    };

    Ok(CliCommand::Smoke(SmokeArgs {
        scenarios_dir: scenarios_dir.unwrap_or_else(|| PathBuf::from("scenarios/smoke")),
        profiles_dir: profiles_dir.unwrap_or_else(|| PathBuf::from("scenarios/profiles")),
        seeds,
        seed_set_id,
        output,
    }))
}

fn parse_compare_args(items: &[String]) -> Result<CliCommand, CliError> {
    let mut baseline: Option<PathBuf> = None;
    let mut candidate: Option<PathBuf> = None;
    let mut thresholds: Option<PathBuf> = None;
    let mut markdown_out: Option<PathBuf> = None;
    let mut json_out: Option<PathBuf> = None;
    let mut allow_rebaseline_audit = false;

    let mut idx = 0;
    while idx < items.len() {
        let token = items[idx].as_str();
        if token == "-h" || token == "--help" {
            return Ok(CliCommand::Help);
        }

        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (token, None),
        };

        match flag {
            "--baseline" => {
                if baseline.is_some() {
                    return Err(CliError::new("--baseline specified more than once"));
                }
                baseline = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--baseline",
                )?));
            }
            "--candidate" => {
                if candidate.is_some() {
                    return Err(CliError::new("--candidate specified more than once"));
                }
                candidate = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--candidate",
                )?));
            }
            "--thresholds" => {
                if thresholds.is_some() {
                    return Err(CliError::new("--thresholds specified more than once"));
                }
                thresholds = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--thresholds",
                )?));
            }
            "--markdown-out" => {
                if markdown_out.is_some() {
                    return Err(CliError::new("--markdown-out specified more than once"));
                }
                markdown_out = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--markdown-out",
                )?));
            }
            "--json-out" => {
                if json_out.is_some() {
                    return Err(CliError::new("--json-out specified more than once"));
                }
                json_out = Some(PathBuf::from(take_flag_value(
                    items,
                    &mut idx,
                    inline_val,
                    "--json-out",
                )?));
            }
            "--allow-rebaseline-audit" => {
                if inline_val.is_some() {
                    return Err(CliError::new(
                        "--allow-rebaseline-audit does not take a value",
                    ));
                }
                allow_rebaseline_audit = true;
            }
            unknown => {
                return Err(CliError::new(format!(
                    "unknown argument '{unknown}' for 'compare'\n\n{}",
                    usage_text()
                )));
            }
        }
        idx += 1;
    }

    let baseline = baseline.ok_or_else(|| CliError::new("missing required flag --baseline"))?;
    let candidate = candidate.ok_or_else(|| CliError::new("missing required flag --candidate"))?;
    let thresholds =
        thresholds.ok_or_else(|| CliError::new("missing required flag --thresholds"))?;

    Ok(CliCommand::Compare(CompareArgs {
        baseline,
        candidate,
        thresholds,
        markdown_out,
        json_out,
        allow_rebaseline_audit,
    }))
}

/// Parse a comma-separated list of unique `u64` seeds (allowing inclusive
/// `start..=end` ranges).
pub fn parse_seed_list(raw: &str) -> Result<Vec<u64>, CliError> {
    let mut seeds = Vec::new();
    let mut seen = BTreeSet::new();

    for part in raw.split(',') {
        let token = part.trim();
        if token.is_empty() {
            return Err(CliError::new(format!(
                "invalid empty seed entry in --seeds '{raw}'"
            )));
        }
        if let Some((start_str, end_str)) = token.split_once("..=") {
            let start = start_str
                .trim()
                .parse::<u64>()
                .map_err(|_| CliError::new(format!("invalid seed range start in '{token}'")))?;
            let end = end_str
                .trim()
                .parse::<u64>()
                .map_err(|_| CliError::new(format!("invalid seed range end in '{token}'")))?;
            if start > end {
                return Err(CliError::new(format!(
                    "invalid seed range '{token}': start {start} > end {end}"
                )));
            }
            let span = end - start;
            if span >= MAX_RANGE_SEEDS {
                return Err(CliError::new(format!(
                    "seed range '{token}' exceeds maximum {MAX_RANGE_SEEDS} seeds per range"
                )));
            }
            for seed in start..=end {
                if !seen.insert(seed) {
                    return Err(CliError::new(format!("duplicate seed {seed} in --seeds")));
                }
                seeds.push(seed);
            }
        } else {
            let seed = token
                .parse::<u64>()
                .map_err(|_| CliError::new(format!("invalid u64 seed '{token}'")))?;
            if !seen.insert(seed) {
                return Err(CliError::new(format!("duplicate seed {seed} in --seeds")));
            }
            seeds.push(seed);
        }
    }

    if seeds.is_empty() {
        return Err(CliError::new("--seeds must specify at least one seed"));
    }

    Ok(seeds)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_run_flags_and_seed_ranges() {
        let cmd = parse_cli_args([
            "run",
            "--scenario",
            "smoke.json",
            "--profile=tor.json",
            "--seeds",
            "1000..=1002,2000",
            "--output",
            "out.json",
            "--seed-set-id=pr-smoke-v1",
        ])
        .expect("valid args");

        assert_eq!(
            cmd,
            CliCommand::Run(RunArgs {
                scenario: PathBuf::from("smoke.json"),
                profile: PathBuf::from("tor.json"),
                seeds: vec![1000, 1001, 1002, 2000],
                output: Some(PathBuf::from("out.json")),
                seed_set_id: Some("pr-smoke-v1".to_owned()),
            })
        );
    }

    #[test]
    fn parses_smoke_and_compare_flags() {
        let smoke_default = parse_cli_args(["smoke"]).expect("default smoke");
        assert_eq!(
            smoke_default,
            CliCommand::Smoke(SmokeArgs {
                scenarios_dir: PathBuf::from("scenarios/smoke"),
                profiles_dir: PathBuf::from("scenarios/profiles"),
                seeds: None,
                seed_set_id: None,
                output: None,
            })
        );

        let compare = parse_cli_args([
            "compare",
            "--baseline",
            "base.json",
            "--candidate=cand.json",
            "--thresholds",
            "thresholds.json",
            "--markdown-out",
            "diff.md",
            "--json-out=diff.json",
            "--allow-rebaseline-audit",
        ])
        .expect("valid compare args");
        assert_eq!(
            compare,
            CliCommand::Compare(CompareArgs {
                baseline: PathBuf::from("base.json"),
                candidate: PathBuf::from("cand.json"),
                thresholds: PathBuf::from("thresholds.json"),
                markdown_out: Some(PathBuf::from("diff.md")),
                json_out: Some(PathBuf::from("diff.json")),
                allow_rebaseline_audit: true,
            })
        );
    }

    #[test]
    fn rejects_duplicate_seeds_and_missing_required_flags() {
        assert!(parse_seed_list("1,2,1").is_err());
        assert!(parse_seed_list("5..=3").is_err());
        assert!(parse_seed_list("").is_err());
        assert!(parse_cli_args(["run", "--scenario", "a.json"]).is_err());
        assert!(parse_cli_args(["compare", "--baseline", "a.json"]).is_err());
        assert!(parse_cli_args(["unknown"]).is_err());
    }
}
