//! Non-shipping ADR 0025 harness. Only synthetic in-memory work runs here.

mod analysis;
mod engine;
mod report;
mod runner;
mod schedule;
mod stats;
mod telemetry;
mod workload;

use std::io::{self, Write};
use std::process::ExitCode;

use schedule::{Case, Condition, REPETITIONS, repetitions};
use serde::Serialize;
use serde_json::json;

const USAGE: &str = "collective-storage-trial schedule | self-test <blog|small|media> <1..30> | analyze < measurements.json";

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
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    match args
        .iter()
        .map(|arg| arg.to_str())
        .collect::<Vec<_>>()
        .as_slice()
    {
        [Some("schedule")] => emit(&json!({
            "schema_version": 1,
            "conditions": Condition::all().collect::<Vec<_>>(),
            "repetitions": repetitions(),
            "pair": ["protected", "diagnostic_control"],
        })),
        [Some("self-test"), Some(case), Some(seed)] => {
            let case = match *case {
                "blog" => Case::Blog,
                "small" => Case::Small,
                "media" => Case::Media,
                _ => return Err(USAGE),
            };
            let seed = seed.parse::<u8>().map_err(|_| USAGE)?;
            if !(1..=REPETITIONS).contains(&seed) {
                return Err(USAGE);
            }
            let result = runner::self_test(case, seed);
            emit(&result)?;
            if !result.passed() {
                return Err("in-memory storage trial failed");
            }
            Ok(())
        }
        [Some("analyze")] => {
            let input = serde_json::from_reader(io::stdin().lock()).map_err(
                |_| "invalid trial evidence; expected the version 1 measurements schema",
            )?;
            emit(&report::companion(input)?)
        }
        [Some("--help")] => {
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
