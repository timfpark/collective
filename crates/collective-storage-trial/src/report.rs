//! Version 1 disk evidence. No free-form hostnames, paths, log text, environment
//! strings or user data. A pair shares its entire experimental key by construction.

pub mod safety;

use serde::{Deserialize, Serialize};

use crate::analysis::{self, Analysis, Scope};
use crate::schedule::{Candidate, Condition, Repetition, Run, repetitions};
use crate::stats::{ANALYSIS_SEED, RESAMPLES};
use crate::telemetry::{LIMITS, Limits, Observation};
pub use safety::Safety;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    pub schema_version: u8,
    pub build: Build,
    pub machines: Vec<Machine>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Build {
    pub git_commit: [u8; 20],
    pub cargo_lock_sha256: [u8; 32],
    pub release: bool,
    pub rustc_version: [u32; 3],
    pub sqlite_version: [u32; 3],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rusqlite_version: Option<[u32; 3]>,
    pub redb_version: [u32; 3],
    pub libsodium_version: [u32; 3],
    /// Exact argv vectors, restricted to the harness vocabulary below.
    pub commands: Vec<Vec<String>>,
}

#[derive(Clone, Copy, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Platform {
    LinuxExt4,
    MacosApfs,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Architecture {
    Aarch64,
    X86_64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Host {
    /// Public trial-local number, not an OS name, serial number or network ID.
    pub machine: u32,
    pub platform: Platform,
    pub os_version: [u32; 3],
    pub architecture: Architecture,
    pub cores: u32,
    pub ram_bytes: u64,
    pub ssd_bytes: u64,
    pub starting_free_bytes: u64,
    pub filesystem_block_bytes: u64,
    pub mount_flags: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Machine {
    pub host: Host,
    pub safety: Vec<Safety>,
    pub series: Vec<Series>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Series {
    pub condition: Condition,
    pub candidate: Candidate,
    pub pairs: Vec<Pair>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Pair {
    pub seed: u8,
    pub input_sha256: [u8; 32],
    pub protected: Observation,
    pub diagnostic_control: Observation,
}

#[derive(Serialize)]
pub struct Report {
    schema_version: u8,
    record_kind: &'static str,
    limits: Limits,
    repetitions: Vec<Repetition>,
    analysis_seed: u64,
    bootstrap_resamples: usize,
    pub evidence: Evidence,
    pub analysis: Analysis,
}

fn public_command(argv: &[String]) -> bool {
    if let [bin, command, machine, extra @ ..] = argv
        && bin == "collective-storage-trial"
        && command == "safety"
    {
        return machine.parse::<u32>().is_ok_and(|n| n > 0)
            && (extra.is_empty() || extra == ["--self-test"]);
    }
    if let [bin, command, ..] = argv
        && bin == "collective-storage-trial"
        && command == "run"
    {
        return Run::parse(&argv[1..].iter().map(String::as_str).collect::<Vec<_>>()).is_some();
    }
    if let [bin, command, extra @ ..] = argv
        && bin == "collective-storage-trial"
        && command == "analyze"
    {
        return extra.is_empty() || extra == ["--provisional-macos"];
    }
    matches!(
        argv.first().map(String::as_str),
        Some("cargo" | "collective-storage-trial")
    ) && argv.iter().all(|word| {
        matches!(
            word.as_str(),
            "cargo"
                | "build"
                | "run"
                | "--locked"
                | "--release"
                | "-p"
                | "--"
                | "collective-storage-trial"
                | "schedule"
                | "analyze"
                | "--provisional-macos"
        )
    }) && (!argv.iter().any(|word| word == "--provisional-macos")
        || argv.iter().any(|word| word == "analyze"))
}

pub fn companion(evidence: Evidence) -> Result<Report, &'static str> {
    companion_with_scope(evidence, Scope::Full)
}

pub fn companion_with_scope(mut evidence: Evidence, scope: Scope) -> Result<Report, &'static str> {
    if evidence.schema_version != 1 || !evidence.build.commands.iter().all(|a| public_command(a)) {
        return Err("unsupported schema or non-public command in trial evidence");
    }
    let analysis = analysis::analyze_with_scope(&mut evidence, scope);
    Ok(Report {
        schema_version: 1,
        record_kind: "non_simulated_report",
        limits: LIMITS,
        repetitions: repetitions(),
        analysis_seed: ANALYSIS_SEED,
        bootstrap_resamples: RESAMPLES,
        evidence,
        analysis,
    })
}
