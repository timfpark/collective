//! ADR 0034 companion reports. Only collection and the fixed PR check dispatch
//! producers. No report can supply a command, change the plan or replace a
//! Stage 2 input.

mod access;
mod analysis;
pub(crate) mod fairness;
mod membership;
mod personal_web;
mod plan;
mod preview;
mod reader;
mod report;
mod resilience;
mod roles;
mod synthetic;
#[cfg(test)]
mod tests;
mod trials;

use std::collections::BTreeSet;
use std::fs::File;
use std::io::Read as _;
use std::path::{Path, PathBuf};

use crate::cli::{CliCommand, CliError, take_flag_value};
use crate::config::sha256_hex;
use crate::evidence::{MAX_RECORD_BYTES, bounded_read, code_revision, save};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::RatioPair;

use plan::{Case, Plan, Suite};
use report::{Build, Report};

type Error = Box<dyn std::error::Error + Send + Sync>;

fn digest(value: &Json) -> Result<String, Error> {
    Ok(sha256_hex(value.to_canonical_compact()?.as_bytes()))
}

fn gcd(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

// Reduce only after taking exact products, never by rounding to display units.
fn fraction(n: u128, d: u128) -> Result<RatioPair, Error> {
    if d == 0 {
        return Err("missing measurement denominator".into());
    }
    let divisor = gcd(n, d);
    Ok(RatioPair::new(
        (n / divisor).try_into()?,
        (d / divisor).try_into()?,
    ))
}

fn profile(name: &str) -> Result<&'static str, Error> {
    Ok(match name {
        "direct" => include_str!("../../../../../scenarios/profiles/direct.json"),
        "tor" => include_str!("../../../../../scenarios/profiles/tor.json"),
        "dual" => include_str!("../../../../../scenarios/profiles/dual.json"),
        _ => return Err("unregistered product evidence profile".into()),
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Action {
    Collect {
        output: PathBuf,
        control: bool,
    },
    Validate(PathBuf),
    Compare {
        baseline_case: Case,
        baseline: PathBuf,
        candidate: PathBuf,
        json_out: Option<PathBuf>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Registered {
    suite: Suite,
    case: Case,
    action: Action,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Args {
    Registered(Registered),
    CheckPr(PathBuf),
    TrialTemplate(String),
    Trials(PathBuf),
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        if items.iter().any(|s| matches!(s.as_str(), "--help" | "-h")) {
            return Ok(CliCommand::Help);
        }
        if let [mode, flag, dir] = items
            && mode == "check-pr"
            && flag == "--walkthrough-dir"
            && !dir.is_empty()
            && !dir.starts_with('-')
        {
            return Ok(CliCommand::ProductEvidence(Self::CheckPr(dir.into())));
        }
        if let [mode, rest @ ..] = items
            && mode == "trials"
        {
            let args = match rest {
                [flag, task] if flag == "--template" => Self::TrialTemplate(task.clone()),
                [flag, input] if flag == "--input" => Self::Trials(input.into()),
                _ => {
                    return Err(CliError::new(
                        "expected trials --template <task> or --input <json>",
                    ));
                }
            };
            return Ok(CliCommand::ProductEvidence(args));
        }
        let Some(mode @ ("collect" | "validate" | "compare")) = items.first().map(String::as_str)
        else {
            return Err(CliError::new(
                "expected product-evidence collect, validate, compare, check-pr or trials",
            ));
        };
        let (mut case, mut suite, mut baseline_case) = (None, None, None);
        let (mut candidate, mut baseline, mut output) = (None, None, None);
        let mut control = false;
        let mut seen = BTreeSet::new();
        let mut i = 1;
        while let Some(item) = items.get(i) {
            let (flag, inline) = item
                .split_once('=')
                .map_or((item.as_str(), None), |(k, v)| (k, Some(v)));
            if !seen.insert(flag) {
                return Err(CliError::new(format!("duplicate {flag}")));
            }
            let mut value = || {
                let value = take_flag_value(items, &mut i, inline, flag)?;
                if inline.is_none() && value.starts_with('-') {
                    return Err(CliError::new(format!("missing value for {flag}")));
                }
                Ok(value)
            };
            match flag {
                "--case" => case = Some(Case::parse(&value()?)?),
                "--suite" => suite = Some(Suite::parse(&value()?)?),
                "--control" if mode == "collect" && inline.is_none() => control = true,
                "--output" if mode == "collect" => output = Some(PathBuf::from(value()?)),
                "--candidate" if mode != "collect" => candidate = Some(PathBuf::from(value()?)),
                "--baseline" if mode == "compare" => baseline = Some(PathBuf::from(value()?)),
                "--baseline-case" if mode == "compare" => {
                    baseline_case = Some(Case::parse(&value()?)?)
                }
                "--json-out" if mode == "compare" => output = Some(PathBuf::from(value()?)),
                _ => {
                    return Err(CliError::new(format!(
                        "invalid product-evidence {mode} option '{flag}'"
                    )));
                }
            }
            i += 1;
        }
        let case = case.ok_or_else(|| CliError::new("missing --case"))?;
        let suite = suite.ok_or_else(|| CliError::new("missing --suite"))?;
        if control && !matches!(case, Case::SyntheticV1 | Case::SyntheticV2) {
            return Err(CliError::new("--control requires a synthetic case"));
        }
        let input = || candidate.ok_or_else(|| CliError::new("missing --candidate"));
        let action = match mode {
            "collect" => Action::Collect {
                output: output.ok_or_else(|| CliError::new("missing --output"))?,
                control,
            },
            "compare" => Action::Compare {
                baseline_case: baseline_case.unwrap_or(case),
                baseline: baseline.ok_or_else(|| CliError::new("missing --baseline"))?,
                candidate: input()?,
                json_out: output,
            },
            _ => Action::Validate(input()?),
        };
        Ok(CliCommand::ProductEvidence(Self::Registered(Registered {
            suite,
            case,
            action,
        })))
    }

    pub(crate) fn execute(&self) -> Result<(), Error> {
        let report = match self {
            Self::Registered(args) => return args.execute(),
            Self::CheckPr(dir) => return check_pr(dir),
            Self::TrialTemplate(task) => trials::template(task)?,
            Self::Trials(path) => {
                let input = bounded_read(path, 64 * 1024)
                    .map_err(|_| "cannot read a UTF-8 trial record of at most 64 KiB")?;
                trials::summarize(&input)?
            }
        };
        print!("{}", report.to_canonical_pretty()?);
        Ok(())
    }
}

fn current_build(control: bool) -> Result<Build, Error> {
    Ok(Build {
        revision: code_revision(false)?,
        sha256: sha256_hex(&std::fs::read(std::env::current_exe()?)?),
        control,
    })
}

/// Check the registered PR populations, not a subset selected by a report.
/// Re-read canonical evidence without launching the installed visits again.
fn check_pr(dir: &Path) -> Result<(), Error> {
    let build = current_build(false)?;
    println!("## PR product evidence (separate from Stage 2)\n");
    println!(
        "Safety, coverage, replay and task completion: required. Performance: advisory (no floor or gain claim).\n"
    );
    println!("| Case | Scope | Rows | Qualification and outcome |\n| --- | --- | ---: | --- |");
    for case in [
        Case::PublicPreviewV1,
        Case::AccessRevocationV1,
        Case::FairnessV1,
    ] {
        if case == Case::PublicPreviewV1 && !cfg!(any(target_os = "linux", target_os = "macos")) {
            println!(
                "| `{}` | physical | - | unsupported on this platform |",
                preview::ID
            );
            continue;
        }
        let plan = case.plan(Suite::PrSmoke)?;
        let collected = if case == Case::PublicPreviewV1 {
            preview::from_test_run(&plan, build.clone(), dir)?
        } else {
            Report::collect(&plan, build.clone())?
        };
        let report = Report::parse(&plan, &collected.canonical()?)?;
        print!("{}", analysis::pr_rows(&report)?);
        report.check()?;
    }
    println!();
    Ok(())
}

impl Registered {
    fn execute(&self) -> Result<(), Error> {
        let plan = self.case.plan(self.suite)?;
        let report = match &self.action {
            Action::Collect { output, control } => {
                let report = Report::collect(&plan, current_build(*control)?)?;
                save(output, &report.canonical()?)?;
                report
            }
            Action::Validate(input) => load(&plan, input)?,
            Action::Compare {
                baseline_case,
                baseline,
                candidate,
                json_out,
            } => {
                let reference = baseline_case.plan(self.suite)?;
                let before = load(&reference, baseline)?;
                let after = load(&plan, candidate)?;
                let (markdown, json) = analysis::compare(&before, &after)?;
                print!("{markdown}");
                if let Some(path) = json_out {
                    save(path, &json.to_canonical_pretty()?)?;
                }
                before.check()?;
                return after.check();
            }
        };
        print!("{}", analysis::summary(&report)?);
        report.check()
    }
}

fn load<'a>(plan: &'a Plan, path: &Path) -> Result<Report<'a>, Error> {
    let mut text = String::new();
    File::open(path)
        .and_then(|file| file.take(MAX_RECORD_BYTES + 1).read_to_string(&mut text))
        .map_err(|err| format!("cannot read scheduled evidence '{}': {err}", path.display()))?;
    if text.len() as u64 > MAX_RECORD_BYTES {
        return Err("product evidence exceeds size limit".into());
    }
    Report::parse(plan, &text)
        .map_err(|err| format!("invalid evidence '{}': {err}", path.display()).into())
}
