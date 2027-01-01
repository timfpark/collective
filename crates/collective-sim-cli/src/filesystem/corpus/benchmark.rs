//! FSX-12: one public layout per process. Reuse the simulation's control
//! and oracle, but never put real observations into a replay fingerprint.

pub(super) mod cancel;
mod cold;
pub(super) mod disk;
mod files;
mod fsx19;
pub(crate) mod measure;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::env::consts::{ARCH, OS};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use collective_fs::draft::catalog::Layout;
use collective_fs::draft::file::FileSchema;
use collective_fs::draft::file_index::Grouping;
use tempfile::NamedTempFile;

#[cfg(feature = "compression-trial")]
use super::compression::{self, Codec};
use super::graph::{Graph, Profile};
use super::{
    Case, DATA_SEED, Error, Json, PUBLISHER_BUDGET, REQUEST_SEED, VERSION, Workload, combined,
    directories, hash, identity, object, sizes,
};
use crate::cli::{CliCommand, CliError, take_flag_value};
use crate::filesystem::{COHORT, Links, PROFILES};
use crate::scorecard::SIMULATOR_VERSION;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Candidate {
    File(Profile),
    Directory(Layout),
    #[cfg(feature = "compression-trial")]
    Compression(Codec),
}

impl Candidate {
    fn select(case: Case, layout: &str) -> Result<Self, CliError> {
        match (case, layout) {
            (Case::Quick | Case::Million, "flat") => return Ok(Self::Directory(Layout::Flat)),
            (Case::Quick | Case::Million, "ordered") => {
                return Ok(Self::Directory(Layout::Ordered));
            }
            (Case::Quick | Case::Million, "prefix") => return Ok(Self::Directory(Layout::Prefix)),
            (Case::Quick | Case::Million, "adaptive") => {
                return Ok(Self::Directory(Layout::Adaptive));
            }
            (Case::Combined, "flat") => return Ok(Self::File(Profile::Flat)),
            (Case::Combined, "ordered") => return Ok(Self::File(combined::REFERENCE)),
            (Case::Combined, "adaptive") => return Ok(Self::File(combined::ADAPTIVE)),
            #[cfg(feature = "compression-trial")]
            (Case::PersonalWeb { .. }, name) => {
                return Codec::ALL
                    .into_iter()
                    .find(|codec| codec.name() == name)
                    .map(Self::Compression)
                    .ok_or_else(|| CliError::new("expected none, zstd, lz4 or brotli"));
            }
            (Case::Trees, "flat") => return Ok(Self::File(Profile::Trees(None))),
            (Case::Trees, "fixed") => return Ok(Self::File(Profile::Trees(Some(Grouping::Fixed)))),
            (Case::Trees, "anchored") => {
                return Ok(Self::File(Profile::Trees(Some(Grouping::Anchored))));
            }
            (Case::Sizes, _) => {
                for profile in sizes::profiles().map_err(|e| CliError::new(e.to_string()))? {
                    let Profile::Sizes(cut, schema) = profile else {
                        return Err(CliError::new("expected sizing profile"));
                    };
                    let name = if schema == FileSchema::V1 {
                        format!("{}-{}", cut.algorithm.name(), cut.target() / 1024)
                    } else {
                        format!("inline-{}", schema.inline_limit() / 1024)
                    };
                    if layout == name {
                        return Ok(Self::File(profile));
                    }
                }
            }
            _ => {}
        }
        Err(CliError::new(format!(
            "unknown {} benchmark layout",
            case.name()
        )))
    }

    fn policy(self) -> String {
        match self {
            Self::File(p) => p.id(),
            Self::Directory(layout) => directories::history::policy(layout),
            #[cfg(feature = "compression-trial")]
            Self::Compression(codec) => Profile::Compression(codec).id(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Benchmark {
    case: Case,
    layout: String,
    candidate: Candidate,
    hardware: String,
    rustc: String,
    repeats: usize,
    fsx19: Option<fsx19::Mode>,
    output: Option<PathBuf>,
}

impl Benchmark {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        let mut seen = BTreeSet::new();
        let (mut case, mut layout, mut hardware, mut rustc) = (None, None, None, None);
        let mut repeats = 5;
        let mut fsx19 = None;
        let mut output = None;
        let mut idx = 0;
        while let Some(token) = items.get(idx) {
            let (flag, inline) = token
                .split_once('=')
                .map_or((token.as_str(), None), |(f, v)| (f, Some(v)));
            if matches!(flag, "-h" | "--help") {
                return Ok(CliCommand::Help);
            }
            if !seen.insert(flag) {
                return Err(CliError::new(format!("duplicate {flag}")));
            }
            let value = take_flag_value(items, &mut idx, inline, flag)?;
            match flag {
                "--case" => {
                    case = Some(match value.as_str() {
                        "sizes" => Case::Sizes,
                        "trees" => Case::Trees,
                        "combined" => Case::Combined,
                        "quick" => Case::Quick,
                        "million" => Case::Million,
                        #[cfg(feature = "compression-trial")]
                        "personal-web-tiny" => Case::PersonalWeb { tiny: true },
                        #[cfg(feature = "compression-trial")]
                        "personal-web" => Case::PersonalWeb { tiny: false },
                        #[cfg(not(feature = "compression-trial"))]
                        "personal-web" | "personal-web-tiny" => {
                            return Err(CliError::new("build with --features compression-trial"));
                        }
                        _ => {
                            return Err(CliError::new(
                                "expected sizes, trees, combined, quick, million or a personal-web case",
                            ));
                        }
                    })
                }
                "--layout" => layout = Some(value),
                "--hardware" | "--rustc" => {
                    if value.len() > 160
                        || value.trim().is_empty()
                        || value.starts_with('-')
                        || value.contains(char::is_control)
                    {
                        return Err(CliError::new(format!(
                            "{flag} requires a short public description"
                        )));
                    }
                    if flag == "--hardware" {
                        hardware = Some(value);
                    } else {
                        rustc = Some(value);
                    }
                }
                "--repeats" => {
                    repeats = value
                        .parse()
                        .ok()
                        .filter(|n| (3..=9).contains(n))
                        .ok_or_else(|| CliError::new("--repeats must be in 3..=9"))?;
                }
                "--fsx-19" => {
                    fsx19 = Some(match value.as_str() {
                        "dry-run" => fsx19::Mode::DryRun,
                        "measure" => fsx19::Mode::Measure,
                        _ => return Err(CliError::new("expected --fsx-19 dry-run or measure")),
                    });
                }
                "--output" => output = Some(PathBuf::from(value)),
                _ => {
                    return Err(CliError::new(format!(
                        "unknown filesystem-benchmark option '{flag}'"
                    )));
                }
            }
            idx += 1;
        }
        let case = case.ok_or_else(|| CliError::new("missing --case"))?;
        let layout = layout.ok_or_else(|| CliError::new("missing --layout"))?;
        if let Some(mode) = fsx19 {
            if case != Case::Combined || repeats != fsx19::REPEATS {
                return Err(CliError::new(
                    "FSX-19 requires --case combined and five repeats",
                ));
            }
            if mode == fsx19::Mode::DryRun && output.is_some() {
                return Err(CliError::new("FSX-19 dry-run writes only to stdout"));
            }
        }
        Ok(CliCommand::FilesystemBenchmark(Self {
            case,
            candidate: Candidate::select(case, &layout)?,
            layout,
            hardware: hardware.ok_or_else(|| CliError::new("missing --hardware"))?,
            rustc: rustc.ok_or_else(|| CliError::new("missing --rustc"))?,
            repeats,
            fsx19,
            output,
        }))
    }

    pub(crate) fn execute(&self) -> Result<(), Error> {
        cancel::install()?;
        let mut profiles = BTreeMap::new();
        let links = Links::load()?;
        let plan = if let Some(mode) = self.fsx19 {
            let plan = fsx19::Plan::prepare(mode, self, &links)?;
            if mode == fsx19::Mode::DryRun {
                io::stdout().write_all(plan.json().to_canonical_pretty()?.as_bytes())?;
                return Ok(());
            }
            Some(plan)
        } else {
            None
        };
        cancel::check()?;
        for (name, _) in PROFILES {
            let (hash, _) = links.broadband(name, PUBLISHER_BUDGET)?;
            profiles.insert(
                name.into(),
                object([("link_profile_sha256", Json::string(hash))]),
            );
        }
        let ((workload, fingerprint), setup) = measure::time(|| {
            let workload = match self.candidate {
                #[cfg(feature = "compression-trial")]
                Candidate::Compression(_) => compression::inputs(self.case)?.0,
                _ => Workload::generate(self.case)?,
            };
            let fingerprint = hash(&workload.json(self.case))?;
            Ok((workload, fingerprint))
        })?;
        cancel::check()?;
        if plan.is_some() {
            fsx19::check_fixture(&fingerprint)?;
        }
        let mut proxies = disk::Proxies::default();
        let (results, failures) = match self.candidate {
            Candidate::File(profile) => files::run(
                &workload,
                profile,
                self.repeats,
                &mut proxies,
                plan.as_ref(),
            )
            .map(|json| (json, Vec::<String>::new())),
            Candidate::Directory(layout) => directories::benchmark::run(
                &workload,
                self.case,
                layout,
                self.repeats,
                &mut proxies,
            )
            .map(|json| (json, Vec::new())),
            #[cfg(feature = "compression-trial")]
            Candidate::Compression(codec) => {
                compression::local::run(&workload, self.case, codec, self.repeats)
            }
        }
        .map_err(|e| {
            format!(
                "{}: {e}; comparison-only, ineligible",
                self.candidate.policy()
            )
        })?;
        drop(workload);
        cancel::check()?;
        let proxies = proxies.run(self.repeats)?;
        cancel::check()?;
        if let Some(plan) = &plan {
            plan.check_revision()?;
        }
        let resources = if cfg!(any(target_os = "linux", target_os = "macos")) {
            "getrusage: process user + system us; peak RSS includes setup and prior operations, not isolated allocations"
        } else {
            "unsupported CPU and peak RSS on this OS"
        };
        let memory_only = matches!(self.case, Case::PersonalWeb { .. });
        let report = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("filesystem_benchmark")),
            ("command", Json::string("collective-sim-cli filesystem-benchmark")),
            ("case", Json::string(self.case.name())),
            ("layout", Json::string(&self.layout)),
            ("policy", Json::string(self.candidate.policy())),
            ("host", object([
                ("hardware", Json::string(&self.hardware)),
                ("os", Json::string(OS)),
                ("arch", Json::string(ARCH)),
                ("rustc", Json::string(&self.rustc)),
                ("debug_assertions", Json::Bool(cfg!(debug_assertions))),
            ])),
            ("corpus", Json::string(VERSION)),
            ("data_seed", Json::uint(DATA_SEED)),
            ("request_seed", Json::uint(REQUEST_SEED)),
            ("fixture_sha256", Json::string(&fingerprint)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("simulation_cohort", Json::string(COHORT)),
            ("simulation_profiles", Json::Object(profiles)),
            ("warmups", Json::uint(1)),
            ("repeats", Json::uint(self.repeats as u64)),
            ("clock", Json::string("local monotonic wall time; no virtual latency or network")),
            ("resources", Json::string(resources)),
            ("process_peak_rss_bytes", Json::opt_uint(measure::peak_rss_bytes()?)),
            ("cache", Json::string(if memory_only {
                "resident inputs and objects; no disk or network"
            } else if plan.is_some() {
                "application-cold readers over resident objects; disk_proxies buffered; only results.fsx19 probes with physical read evidence can be storage-cold"
            } else {
                "fresh readers, resident objects; buffered I/O after write and sync_all; cold disk unsupported"
            })),
            ("proxy", if memory_only { Json::Null } else { Json::string("synthetic bytes at observed lengths, contiguous file; sync_all is not evidence of durability") }),
            ("fixture_setup", setup.json()),
            ("results", results),
            ("disk_proxies", proxies),
        ]).to_canonical_pretty()?;
        if let Some(path) = &self.output {
            persist_report(path, &report)?;
            println!(
                "Local {} {} {fingerprint} ({} repeats, not scored)",
                self.case.name(),
                self.layout,
                self.repeats
            );
        } else {
            cancel::check()?;
            io::stdout().write_all(report.as_bytes())?;
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(format!("{} disqualified: {}", self.layout, failures.join("; ")).into())
        }
    }
}

fn persist_report(path: &Path, report: &str) -> Result<(), Error> {
    persist_report_with(path, report, cancel::check)
}

fn persist_report_with(
    path: &Path,
    report: &str,
    check_cancel: impl Fn() -> Result<(), Error>,
) -> Result<(), Error> {
    check_cancel()?;
    let mut file = NamedTempFile::new_in(path.parent().ok_or("expected a report filename")?)?;
    file.write_all(report.as_bytes())?;
    file.as_file().sync_all()?;
    check_cancel()?;
    file.persist_noclobber(path)
        .map_err(|e| format!("failed to save new benchmark report: {}", e.error))?;
    Ok(())
}

pub(super) fn require_match<P: PartialEq>(
    expected: &Graph<P>,
    actual: &Graph<P>,
) -> Result<(), Error> {
    if identity::exact(expected, actual)? != (true, true) {
        return Err("benchmark root or reachable bytes differ from the simulation control".into());
    }
    Ok(())
}
