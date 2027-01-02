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
//!   output for `run`, `smoke`, `full`, `holdout`, `shard-experiment`, `recovery-experiment`,
//!   `library-replay`, `filesystem-read`, `filesystem-corpus`, `membership-experiment`, `membership-benchmark`, `share-experiment`, `filesystem-experiment`, `directory-experiment`,
//!   `filesystem-benchmark`, `mount-benchmark`, `compression-experiment`, `filesystem-shard-experiment`, `bootstrap-experiment`, `reconnect-experiment`,
//!   `transfer-experiment`, `replica-experiment`, `storage-experiment`, `traffic-experiment`, `hosting-experiment`, `hosting-breakdown`, `inventory-experiment`, `scale-experiment`, `repair-experiment`, `coordination-experiment`, `absence-experiment`, `sensitivity-experiment`, `fairness-experiment`, `resilience-experiment`,
//!   `publication-experiment`, `catch-up-experiment`, `recipient-experiment`, `content-encryption-experiment`, `dpc-experiment`,
//!   `calendar-experiment`, `population-experiment`, `personal-web-experiment`, `compare`, `product-evidence`, `record`, and `history`.
//! - `bootstrap`: paired first-peer searches and verified library reads after churn.
//! - `reconnect`: verified returns to a known service with and without scoped updates.
//! - `milestone` (`src/milestone/`): ADR 0008 milestone snapshot recording
//!   (`record`) and deterministic `markdownlint-cli2`-clean `scorecard/HISTORY.md`
//!   progression ledger generation and `--check` drift verification (`history`).
//! - `compare` (`src/compare/`): ADR 0008 Dimensions 1–4 scorecard comparison,
//!   core types and constants (`mod.rs`), exact arbitrary-precision arithmetic
//!   and lossless paired deltas (`exact.rs`), shared threshold schema and
//!   coverage validation (`thresholds.rs`), canonical report parsing
//!   (`report_parser.rs`), per-dimension consistency validators
//!   (`report_validators.rs`), shared JSON extraction helpers
//!   (`json_helpers.rs`), deterministic 95% paired ChaCha20 bootstrap CIs and
//!   Full ADR paired Wilcoxon/sign tests (`stats.rs`), provenance, safety
//!   invariants, and per-profile floor orchestration (`engine.rs`), Markdown
//!   diff and canonical JSON rendering (`render.rs`), and separated unit tests
//!   (`tests/`).
//! - `config` (`src/config/`): versioned (`schema_version: 1`) JSON scenario
//!   manifest (`scenario`), honest/hostile host (`hosts`), reader workload
//!   (`workload`), Stage 2 synthetic DAG and opt-in bounded `dag.sharing`
//!   (`dag`), Stage 2 lifecycle (`stage2`), and network link profile
//!   (`profile`) loaders with SHA-256 provenance hashing.
//! - `dag_workload`: generic Stage 2 namespaced `DagNode` Merkle DAG
//!   generator supporting unshared trees and acyclic intra-edition shared-leaf
//!   / shared-subtree DAG diamonds across `public`, `keyed`, and
//!   `keyed_envelope` modes.
//! - `experiment`: isolated ADR 0014 paired shard trials over locked DAG suites.
//! - `evidence`: shared Full freeze, protected seed policy and ordinary suite checks.
//! - `filesystem`: supplemental verified reads and a layout-independent archive corpus.
//! - `recovery`: separate full-copy vs hybrid trials on fixed ADR 0015 cuts.
//! - `transfer`: paired shard admissions under source loss, optionally pipelined.
//! - `traffic`: whole-DAG request attribution, repair costs and transport sensitivity.
//! - `hosting`: matched whole-DAG storage, traffic and protocol-state measurements.
//! - `fixture`: internal Stage 1 library workload fixture
//!   (`Collection` -> `Book` -> `Page`) in the namespaced draft
//!   (`0x82`) layered over `collective-host`'s schema-agnostic Merkle
//!   DAG APIs.
//! - `library_replay`: opt-in reads of public and keyed library citations.
//! - `read_sim`: host and profile setup shared by supplemental read fixtures.
//! - `recipient`: opt-in offline grants, blind transfers and separate local benchmarks.
//! - `json`: self-contained RFC 8259 JSON parser and deterministic sorted-key
//!   canonical UTF-8 JSON serializer preserving exact 64-bit and 128-bit
//!   integer counters.
//! - `runner` (`src/runner/`): composition root wiring `collective-host::Host`
//!   instances into `collective-sim::Simulator` capabilities (`mod.rs`),
//!   per-read wire attribution (`wire.rs`), initial dataset publishing and
//!   reader workload scheduling (`workload.rs`), Stage 2 lifecycle scheduling
//!   (`lifecycle.rs`, including no-op edit rejection and the opt-in calendar), and
//!   separated runner unit tests (`tests/`).
//! - `scorecard` (`src/scorecard/`): ADR 0008 Dimension 1 (`opening_speed`),
//!   Dimension 2 (`durability`), Dimension 3 (`hosting_cost`, including
//!   edition-retirement diagnostics), Dimension 4 (`edit_cost`), exact integer
//!   summaries (`summaries`), multi-profile suite reporting (`suite_report`),
//!   terminal summary rendering (`render`), and zero-tolerance safety-invariant
//!   scoring with canonical sorted-key JSON output.
//! - `stage2` (`src/stage2/`): public Stage 2 telemetry data models and
//!   piecewise-constant storage integration (`mod.rs`), zero-timer live
//!   observer and `SamplingLocalStore` (`observer.rs`), flushed-durable
//!   Merkle-path survival verification and retirement orphan reconciliation
//!   (`survival.rs`), bounded exact post-departure redundancy placement search
//!   (`placement.rs`), opt-in whole-DAG replica timelines (`observer/replicas.rs`),
//!   durable storage attribution (`observer/storage.rs`), per-host load (`observer/fairness.rs`),
//!   and separated unit tests (`tests.rs`).
//! - `suite`: ADR 0008 `smoke`, `full`, and `holdout` suite orchestration with
//!   repeatable `--scenario` filtering, `--extra-seeds` holdout injection,
//!   duplicate-seed trace repeatability checks, and bounded `--jobs` parallel
//!   execution reassembled in canonical sorted order.

mod bootstrap;
mod cli;
mod compare;
mod config;
mod dag_workload;
mod evidence;
mod experiment;
mod filesystem;
mod fixture;
#[cfg(test)]
mod fixture_tests;
mod hosting;
mod json;
mod library_replay;
mod milestone;
mod read_sim;
#[cfg(feature = "recipient-trial")]
mod recipient;
mod reconnect;
mod recovery;
mod runner;
mod scorecard;
mod stage2;
mod suite;
mod traffic;
mod transfer;

use std::env;
use std::fs;
use std::path::Path;
use std::process::ExitCode;

use crate::cli::{
    CliCommand, CompareArgs, FullArgs, HistoryArgs, HoldoutArgs, RecordArgs, RunArgs, SmokeArgs,
    parse_cli_args, usage_text,
};
use crate::compare::{CompareOptions, ParsedScorecardReport, ThresholdsConfig, compare_scorecards};
use crate::config::{LoadedLinkProfile, LoadedScenario};
use crate::milestone::{HistoryOptions, RecordOptions, record_milestone, run_history_command};
use crate::runner::run_scenario_with_jobs;
use crate::suite::{SuiteRunOptions, run_full_suite, run_holdout_suite, run_smoke_suite};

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
        Ok(CliCommand::Full(args)) => execute_full(&args),
        Ok(CliCommand::Holdout(args)) => execute_holdout(&args),
        Ok(CliCommand::LibraryReplay { seeds, output }) => {
            finish_experiment(library_replay::execute(&seeds, output.as_deref()))
        }
        Ok(CliCommand::FilesystemRead { seeds, output }) => {
            finish_experiment(filesystem::execute(&seeds, output.as_deref()))
        }
        Ok(CliCommand::FilesystemCorpus { case, output }) => {
            finish_experiment(filesystem::corpus::execute(case, output.as_deref()))
        }
        Ok(CliCommand::MembershipCorpus {
            count,
            max_generated,
            output,
        }) => finish_experiment(filesystem::corpus::membership::execute(
            count,
            max_generated,
            output.as_deref(),
        )),
        Ok(CliCommand::MembershipExperiment(args)) => finish_experiment(args.execute()),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Ok(CliCommand::MembershipBenchmark(args)) => finish_experiment(args.execute()),
        Ok(CliCommand::ShareExperiment(args)) => finish_experiment(args.execute()),
        Ok(CliCommand::FilesystemBenchmark(args)) => finish_experiment(args.execute()),
        Ok(CliCommand::MountBenchmark(args)) => finish_experiment(args.execute()),
        #[cfg(feature = "dpc-trial")]
        Ok(CliCommand::DpcExperiment(args)) => finish_experiment(args.execute()),
        #[cfg(feature = "compression-trial")]
        Ok(CliCommand::CompressionExperiment {
            case,
            seeds,
            output,
        }) => finish_experiment(filesystem::corpus::compression::execute(
            case,
            &seeds,
            output.as_deref(),
        )),
        Ok(CliCommand::FilesystemExperiment {
            case,
            seeds,
            output,
        }) => finish_experiment(filesystem::corpus::reads::execute(
            case,
            &seeds,
            output.as_deref(),
        )),
        Ok(CliCommand::FilesystemEvidence(args)) => {
            finish_experiment(filesystem::corpus::gate::execute(&args))
        }
        Ok(CliCommand::AdaptiveFilesystem(args)) => finish_experiment(args.execute()),
        Ok(CliCommand::FilesystemShardExperiment {
            factor,
            seeds,
            output,
        }) => finish_experiment(filesystem::corpus::shards::execute(
            factor,
            &seeds,
            output.as_deref(),
        )),
        Ok(CliCommand::DirectoryExperiment {
            case,
            layouts,
            seeds,
            output,
        }) => finish_experiment(filesystem::corpus::directories::execute(
            case,
            layouts,
            &seeds,
            output.as_deref(),
        )),
        Ok(CliCommand::BootstrapExperiment { seeds, output }) => {
            finish_experiment(bootstrap::execute(&seeds, output.as_deref()))
        }
        Ok(CliCommand::BootstrapEvidence(args)) => {
            finish_experiment(bootstrap::execute_evidence(&args))
        }
        Ok(CliCommand::ReconnectExperiment {
            seeds,
            output,
            audit,
        }) => finish_experiment(reconnect::execute(&seeds, output.as_deref(), audit)),
        Ok(CliCommand::TransferExperiment {
            seeds,
            output,
            pipeline,
        }) => finish_experiment(transfer::execute(&seeds, output.as_deref(), pipeline)),
        Ok(CliCommand::ReplicaExperiment {
            seeds,
            output,
            diagnostics,
        }) => finish_experiment(stage2::replicas::execute(
            &seeds,
            output.as_deref(),
            diagnostics,
        )),
        Ok(CliCommand::StorageExperiment { seeds, output }) => {
            finish_experiment(stage2::storage::execute(&seeds, output.as_deref()))
        }
        Ok(CliCommand::TrafficExperiment { seeds, output }) => {
            finish_experiment(traffic::execute(&seeds, output.as_deref()))
        }
        Ok(CliCommand::HostingExperiment { seeds, output }) => {
            finish_experiment(hosting::execute(&seeds, output.as_deref()))
        }
        Ok(CliCommand::HostingBreakdown { output }) => {
            finish_experiment(traffic::repair::breakdown::execute(output.as_deref()))
        }
        Ok(CliCommand::InventoryExperiment { output }) => {
            finish_experiment(traffic::repair::inventory::execute(output.as_deref()))
        }
        Ok(CliCommand::ScaleExperiment(args)) => finish_experiment(args.execute()),
        Ok(CliCommand::PersonalWebExperiment { seeds, output }) => {
            finish_experiment(hosting::personal_web::execute(&seeds, output.as_deref()))
        }
        Ok(CliCommand::RepairExperiment { seeds, output }) => {
            finish_experiment(traffic::repair::execute(&seeds, output.as_deref()))
        }
        Ok(CliCommand::CoordinationExperiment { seeds, output }) => finish_experiment(
            traffic::repair::coordination::execute(seeds, output.as_deref()),
        ),
        Ok(CliCommand::AbsenceExperiment {
            seeds,
            run_dir,
            output,
        }) => finish_experiment(traffic::repair::absence::execute(
            seeds,
            run_dir.as_deref(),
            output.as_deref(),
        )),
        Ok(CliCommand::SensitivityExperiment(args)) => finish_experiment(args.execute()),
        Ok(CliCommand::FairnessExperiment { seeds, output }) => {
            finish_experiment(stage2::fairness::execute(&seeds, output.as_deref()))
        }
        Ok(CliCommand::ResilienceExperiment(args)) => finish_experiment(args.execute()),
        Ok(CliCommand::PublicationExperiment { output }) => {
            finish_experiment(filesystem::corpus::publication::execute(output.as_deref()))
        }
        Ok(CliCommand::CatchUpExperiment { output }) => finish_experiment(
            filesystem::corpus::publication::catch_up::execute(output.as_deref()),
        ),
        #[cfg(feature = "recipient-trial")]
        Ok(CliCommand::RecipientExperiment { mode, output }) => {
            finish_experiment(recipient::execute(mode, output.as_deref()))
        }
        Ok(CliCommand::ContentEncryptionExperiment { local, output }) => finish_experiment(
            filesystem::corpus::content::execute(local, output.as_deref()),
        ),
        Ok(CliCommand::CalendarExperiment(args)) => finish_experiment(args.execute()),
        Ok(CliCommand::PopulationExperiment { seeds, output }) => finish_experiment(
            runner::calendar::population::execute(&seeds, output.as_deref()),
        ),
        Ok(CliCommand::ShardExperiment(args)) => finish_experiment(experiment::execute(&args)),
        Ok(CliCommand::Compare(args)) => execute_compare(&args),
        Ok(CliCommand::ProductEvidence(args)) => finish_experiment(args.execute()),
        Ok(CliCommand::Record(args)) => execute_record(&args),
        Ok(CliCommand::History(args)) => execute_history(&args),
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(2)
        }
    }
}

fn finish_experiment(result: Result<(), impl std::fmt::Display>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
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

    let report = match run_scenario_with_jobs(
        &scenario,
        &profile,
        &args.seeds,
        args.seed_set_id.as_deref(),
        args.jobs,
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

fn finish_suite_report(
    report: Result<crate::scorecard::SuiteScorecardReport, crate::runner::RunError>,
    output: Option<&Path>,
) -> ExitCode {
    let report = match report {
        Ok(report) => report,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    if let Some(output_path) = output {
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

fn execute_smoke(args: &SmokeArgs) -> ExitCode {
    let options = SuiteRunOptions {
        scenarios_dir: &args.scenarios_dir,
        profiles_dir: &args.profiles_dir,
        scenario_filter: &args.scenarios,
        seeds_override: args.seeds.as_deref(),
        extra_seeds: None,
        seed_set_id_override: args.seed_set_id.as_deref(),
        jobs: args.jobs,
    };
    finish_suite_report(run_smoke_suite(&options), args.output.as_deref())
}

fn execute_full(args: &FullArgs) -> ExitCode {
    let options = SuiteRunOptions {
        scenarios_dir: &args.scenarios_dir,
        profiles_dir: &args.profiles_dir,
        scenario_filter: &args.scenarios,
        seeds_override: args.seeds.as_deref(),
        extra_seeds: None,
        seed_set_id_override: args.seed_set_id.as_deref(),
        jobs: args.jobs,
    };
    finish_suite_report(run_full_suite(&options), args.output.as_deref())
}

fn execute_holdout(args: &HoldoutArgs) -> ExitCode {
    let options = SuiteRunOptions {
        scenarios_dir: &args.scenarios_dir,
        profiles_dir: &args.profiles_dir,
        scenario_filter: &args.scenarios,
        seeds_override: args.seeds.as_deref(),
        extra_seeds: args.extra_seeds.as_deref(),
        seed_set_id_override: args.seed_set_id.as_deref(),
        jobs: args.jobs,
    };
    finish_suite_report(run_holdout_suite(&options), args.output.as_deref())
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

fn execute_record(args: &RecordArgs) -> ExitCode {
    let options = RecordOptions {
        id: args.id.clone(),
        title: args.title.clone(),
        suite: args.suite.clone(),
        baseline: args.baseline.clone(),
        previous: args.previous.clone(),
        thresholds: args.thresholds.clone(),
        out: args.out.clone(),
        adr: args.adr.clone(),
        pr: args.pr.clone(),
        rebaseline_id: args.rebaseline_id.clone(),
        definition_overrides: args.definition_overrides.clone(),
        amendment_overrides: args.amendment_overrides.clone(),
        milestone_amendment: args.milestone_amendment.clone(),
        notes: args.notes.clone(),
    };

    match record_milestone(&options) {
        Ok(summary) => {
            println!(
                "Recorded milestone '{}' (suite: {}, Stage {}, {} scenario(s), {} active metric(s), safety: {}, TARGET_MET: {}, PASS: {}, FLOOR_FAIL: {}) -> {}",
                summary.milestone_id,
                summary.suite,
                summary.active_stage,
                summary.scenarios_recorded,
                summary.active_metrics_recorded,
                if summary.safety_all_passed {
                    "PASS"
                } else {
                    "FAIL"
                },
                summary.target_met_count,
                summary.pass_count,
                summary.floor_fail_count,
                summary.out_path.display(),
            );
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn execute_history(args: &HistoryArgs) -> ExitCode {
    let options = HistoryOptions {
        records_dir: args.records_dir.clone(),
        thresholds: args.thresholds.clone(),
        out: args.out.clone(),
        check: args.check,
    };

    match run_history_command(&options) {
        Ok(outcome) => {
            if outcome.check_only {
                println!(
                    "Verified '{}' is in sync ({} milestone record(s), {} suite(s)).",
                    outcome.out_path.display(),
                    outcome.records_loaded,
                    outcome.suites_rendered,
                );
            } else {
                println!(
                    "Generated '{}' from {} milestone record(s) across {} suite(s).",
                    outcome.out_path.display(),
                    outcome.records_loaded,
                    outcome.suites_rendered,
                );
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
