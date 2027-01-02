//! Non-shipping ADR 0025 harness. Only generated synthetic workloads.

mod analysis;
mod engine;
mod report;
mod runner;
mod schedule;
mod stats;
mod telemetry;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod trial;
mod workload;

use std::io::{self, Write};
use std::process::ExitCode;

use schedule::{Case, Condition, repetitions};
use serde::Serialize;
use serde_json::json;

const USAGE: &str = "collective-storage-trial schedule | self-test <blog|small|media> <1..30> | analyze [--provisional-macos] < measurements.json
collective-storage-trial safety <machine> [--self-test]
collective-storage-trial run <machine> <blog|small|media> <1..30> <import|read|edit|release_gc> (warm | cold --cold-cache-cmd <linux-drop-caches|macos-purge|executable>)";

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), &'static str> {
    let args = std::env::args_os()
        .skip(1)
        .map(|arg| arg.into_string().map_err(|_| USAGE))
        .collect::<Result<Vec<_>, _>>()?;
    let words = args.iter().map(String::as_str).collect::<Vec<_>>();
    match words.as_slice() {
        ["schedule"] => emit(&json!({
            "schema_version": 1,
            "conditions": Condition::all().collect::<Vec<_>>(),
            "repetitions": repetitions(),
            "pair": ["protected", "diagnostic_control"],
        })),
        ["self-test", case, seed] => {
            let case = Case::parse(case).ok_or(USAGE)?;
            let seed = schedule::seed(seed).ok_or(USAGE)?;
            let result = runner::self_test(case, seed);
            emit(&result)?;
            if !result.passed() {
                return Err("in-memory storage trial failed");
            }
            Ok(())
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        ["run", ..] => trial::run(schedule::Run::parse(&words).ok_or(USAGE)?, &args),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        ["__measure"] => emit(&trial::worker()),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        ["safety", machine] | ["safety", machine, "--self-test"] => {
            let id = machine.parse().ok().filter(|&n| n > 0).ok_or(USAGE)?;
            trial::safety(id, &args)
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        ["__safety"] => engine::disk::safety::worker().map_err(|_| "safety worker failed"),
        ["analyze"] => {
            let input = serde_json::from_reader(io::stdin().lock()).map_err(
                |_| "invalid trial evidence; expected the version 1 measurements schema",
            )?;
            emit(&report::companion(input)?)
        }
        ["analyze", "--provisional-macos"] => {
            let input = serde_json::from_reader(io::stdin().lock()).map_err(
                |_| "invalid trial evidence; expected the version 1 measurements schema",
            )?;
            emit(&report::companion_with_scope(
                input,
                analysis::Scope::ProvisionalMacosApfs,
            )?)
        }
        ["--help"] => {
            println!("{USAGE}");
            Ok(())
        }
        _ => Err(USAGE),
    }
}

fn canonical(data: &impl Serialize) -> serde_json::Result<String> {
    let mut value = serde_json::to_value(data)?;
    value.sort_all_objects();
    serde_json::to_string(&value)
}

fn emit(data: &impl Serialize) -> Result<(), &'static str> {
    let json = canonical(data).map_err(|_| "could not encode trial report")?;
    writeln!(io::stdout().lock(), "{json}").map_err(|_| "could not write trial report")
}
