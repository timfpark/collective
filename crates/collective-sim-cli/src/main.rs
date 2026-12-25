//! `collective-sim-cli`: deterministic simulation composition root and ADR 0008
//! scorecard runner wiring `collective-host` into `collective-sim` (ADRs 0005,
//! 0007, and 0008).
//!
//! `collective-sim-cli` (`kind = "binary"`, `runtime = "io"`) composes the
//! independent `collective-host` and `collective-sim` implementation crates
//! without depending on `runtime = "io"` or `runtime = "isolated"`
//! implementation crates.
//!
//! Core modules:
//! - `cli`: command-line argument parsing, seed-list/range expansion, and usage
//!   output for the `run`, `smoke`, and `compare` subcommands.
//! - `compare`: ADR 0008 Dimensions 1–4 scorecard comparison, provenance and
//!   unit/formula enforcement, suite-wide partial-dimension coverage,
//!   zero-tolerance safety-invariant checks, deterministic 95% paired ChaCha20
//!   bootstrap confidence intervals, Full ADR paired Wilcoxon signed-rank and
//!   diagnostic sign tests, separate `direct`/`tor`/`dual` floor evaluation,
//!   and Markdown diff reporting.
//! - `config`: versioned (`schema_version: 1`) JSON scenario manifest (including
//!   opt-in bounded `dag.sharing` configurations) and network link profile
//!   loader with SHA-256 provenance hashing.
//! - `dag_workload`: generic Stage 2 synthetic `DagNode` (`0x85`) Merkle DAG
//!   generator supporting unshared trees and acyclic intra-edition shared-leaf
//!   / shared-subtree DAG diamonds across `public`, `keyed`, and
//!   `keyed_envelope` modes.
//! - `fixture`: internal Stage 1 library workload fixture
//!   (`Collection` -> `Book` -> `Page`) in the unstable draft namespace
//!   (`0x80..=0xFE`) layered over `collective-host`'s schema-agnostic Merkle
//!   DAG APIs.
//! - `json`: self-contained RFC 8259 JSON parser and deterministic sorted-key
//!   canonical UTF-8 JSON serializer preserving exact 64-bit and 128-bit
//!   integer counters.
//! - `runner`: composition root wiring `collective-host::Host` instances into
//!   `collective-sim::Simulator` capabilities, executing single scenarios and
//!   the paired `direct`/`tor` PR smoke suite with duplicate-seed trace
//!   repeatability checks and runner-boundary no-op edit rejection.
//! - `scorecard`: ADR 0008 Dimension 1 (Opening Speed), Dimension 2
//!   (Durability), Dimension 3 (Hosting Cost), Dimension 4 (Edit Cost), and
//!   zero-tolerance safety-invariant scorer using exact integer arithmetic
//!   (`u64`/`u128`) and canonical sorted-key JSON output.
//! - `stage2`: zero-timer continuous durable-storage sampling, logical
//!   `U_corpus` vs. physical CID accounting, per-occurrence Merkle-path
//!   survival verification, control-vs.-payload wire telemetry, and Stage 2
//!   lifecycle timelines.

mod cli;
mod compare;
mod config;
mod dag_workload;
mod fixture;
#[cfg(test)]
mod fixture_tests;
mod json;
mod runner;
mod scorecard;
mod stage2;

use std::env;
use std::fs;
use std::process::ExitCode;

use crate::cli::{CliCommand, CompareArgs, RunArgs, SmokeArgs, parse_cli_args, usage_text};
use crate::compare::{CompareOptions, ParsedScorecardReport, ThresholdsConfig, compare_scorecards};
use crate::config::{LoadedLinkProfile, LoadedScenario};
use crate::runner::{run_scenario, run_smoke_suite};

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
        Ok(CliCommand::Smoke(args)) => execute_smoke(&args),
        Ok(CliCommand::Compare(args)) => execute_compare(&args),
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

fn execute_smoke(args: &SmokeArgs) -> ExitCode {
    let report = match run_smoke_suite(
        &args.scenarios_dir,
        &args.profiles_dir,
        args.seeds.as_deref(),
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
        eprintln!(
            "error: one or more ADR 0008 zero-tolerance safety or trace-determinism invariants failed"
        );
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

fn execute_compare(args: &CompareArgs) -> ExitCode {
    let baseline = match ParsedScorecardReport::from_path(&args.baseline, "baseline") {
        Ok(parsed) => parsed,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let candidate = match ParsedScorecardReport::from_path(&args.candidate, "candidate") {
        Ok(parsed) => parsed,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let thresholds = match ThresholdsConfig::from_path(&args.thresholds) {
        Ok(parsed) => parsed,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let comparison = match compare_scorecards(
        &baseline,
        &candidate,
        &thresholds,
        CompareOptions {
            allow_rebaseline_audit: args.allow_rebaseline_audit,
        },
    ) {
        Ok(report) => report,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let markdown = comparison.render_markdown();
    print!("{markdown}");

    if let Some(md_path) = &args.markdown_out
        && let Err(err) = fs::write(md_path, markdown.as_bytes())
    {
        eprintln!(
            "error: failed to write Markdown report '{}': {err}",
            md_path.display()
        );
        return ExitCode::FAILURE;
    }

    if let Some(json_path) = &args.json_out {
        match comparison.to_canonical_json() {
            Ok(canonical) => {
                if let Err(err) = fs::write(json_path, canonical.as_bytes()) {
                    eprintln!(
                        "error: failed to write JSON comparison report '{}': {err}",
                        json_path.display()
                    );
                    return ExitCode::FAILURE;
                }
            }
            Err(err) => {
                eprintln!("error: failed to serialize JSON comparison report: {err}");
                return ExitCode::FAILURE;
            }
        }
    }

    if !comparison.passed {
        for msg in comparison.collect_failure_messages() {
            eprintln!("error: {msg}");
        }
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
