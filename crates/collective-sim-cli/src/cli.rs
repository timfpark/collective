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
     collective-sim-cli run --scenario <path> --profile <path> --seeds <list> [--output <json>] [--seed-set-id <id>]\n\n\
     Options:\n  \
       --scenario <path>      Path to versioned JSON scenario manifest (required)\n  \
       --profile <path>       Path to versioned JSON network link profile config (required)\n  \
       --seeds <list>         Comma-separated unique u64 seeds or start..=end ranges (required)\n  \
       --output <json>        Optional output path for ADR 0008 canonical JSON scorecard\n  \
       --seed-set-id <id>     Optional provenance seed set identifier\n  \
       -h, --help             Show this help text\n  \
       -V, --version          Show binary version\n"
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
        "-h" | "--help" | "help" => return Ok(CliCommand::Help),
        "-V" | "--version" => return Ok(CliCommand::Version),
        "run" => {}
        other => {
            return Err(CliError::new(format!(
                "unknown subcommand '{other}' (expected 'run')\n\n{}",
                usage_text()
            )));
        }
    }

    let mut scenario: Option<PathBuf> = None;
    let mut profile: Option<PathBuf> = None;
    let mut seeds_raw: Option<String> = None;
    let mut output: Option<PathBuf> = None;
    let mut seed_set_id: Option<String> = None;

    let mut idx = 1;
    while idx < items.len() {
        let token = items[idx].as_str();
        if token == "-h" || token == "--help" {
            return Ok(CliCommand::Help);
        }

        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (token, None),
        };

        let take_value = |idx: &mut usize, name: &str| -> Result<String, CliError> {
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
        };

        match flag {
            "--scenario" => {
                if scenario.is_some() {
                    return Err(CliError::new("--scenario specified more than once"));
                }
                scenario = Some(PathBuf::from(take_value(&mut idx, "--scenario")?));
            }
            "--profile" => {
                if profile.is_some() {
                    return Err(CliError::new("--profile specified more than once"));
                }
                profile = Some(PathBuf::from(take_value(&mut idx, "--profile")?));
            }
            "--seeds" => {
                if seeds_raw.is_some() {
                    return Err(CliError::new("--seeds specified more than once"));
                }
                seeds_raw = Some(take_value(&mut idx, "--seeds")?);
            }
            "--output" => {
                if output.is_some() {
                    return Err(CliError::new("--output specified more than once"));
                }
                output = Some(PathBuf::from(take_value(&mut idx, "--output")?));
            }
            "--seed-set-id" => {
                if seed_set_id.is_some() {
                    return Err(CliError::new("--seed-set-id specified more than once"));
                }
                seed_set_id = Some(take_value(&mut idx, "--seed-set-id")?);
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
    fn rejects_duplicate_seeds_and_missing_required_flags() {
        assert!(parse_seed_list("1,2,1").is_err());
        assert!(parse_seed_list("5..=3").is_err());
        assert!(parse_seed_list("").is_err());
        assert!(parse_cli_args(["run", "--scenario", "a.json"]).is_err());
        assert!(parse_cli_args(["unknown"]).is_err());
    }
}
