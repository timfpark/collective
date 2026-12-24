//! `collective-sim-cli`: deterministic simulation composition root and ADR 0008
//! Stage 1 scorecard runner wiring `collective-host` into `collective-sim`.

mod cli;
mod config;
mod json;
mod runner;
mod scorecard;

use std::env;
use std::fs;
use std::process::ExitCode;

use crate::cli::{CliCommand, RunArgs, parse_cli_args, usage_text};
use crate::config::{LoadedLinkProfile, LoadedScenario};
use crate::runner::run_scenario;

fn main() -> ExitCode {
    match parse_cli_args(env::args().skip(1)) {
        Ok(CliCommand::Help) => {
            print!("{}", usage_text());
            ExitCode::SUCCESS
        }
        Ok(CliCommand::Version) => {
            println!("collective-sim-cli {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Ok(CliCommand::Run(args)) => execute_run(&args),
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(2)
        }
    }
}

fn execute_run(args: &RunArgs) -> ExitCode {
    let scenario = match LoadedScenario::from_path(&args.scenario) {
        Ok(loaded) => loaded,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let profile = match LoadedLinkProfile::from_path(&args.profile) {
        Ok(loaded) => loaded,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let report = match run_scenario(
        &scenario,
        &profile,
        &args.seeds,
        args.seed_set_id.as_deref(),
    ) {
        Ok(report) => report,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    if let Some(output_path) = &args.output {
        match report.to_canonical_json() {
            Ok(canonical) => {
                if let Err(err) = fs::write(output_path, canonical.as_bytes()) {
                    eprintln!(
                        "error: failed to write canonical JSON output '{}': {err}",
                        output_path.display()
                    );
                    return ExitCode::FAILURE;
                }
            }
            Err(err) => {
                eprintln!("error: failed to serialize canonical JSON output: {err}");
                return ExitCode::FAILURE;
            }
        }
    }

    print!("{}", report.render_summary());

    if !report.all_safety_invariants_passed {
        eprintln!("error: one or more ADR 0008 zero-tolerance safety invariants failed");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
