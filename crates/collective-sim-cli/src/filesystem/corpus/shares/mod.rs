//! Independent snapshot lifetimes (ADR 0039). One driver-side oracle, two
//! separate implementations. No machine observation enters simulator replay.

#[cfg(any(target_os = "macos", target_os = "linux"))]
mod machine;
mod model;
mod report;
mod simulation;
#[cfg(test)]
mod tests;
mod workload;

use std::collections::BTreeSet;
use std::path::PathBuf;

use collective_object::Cid;

use super::{Error, Json, benchmark::cancel, build_fingerprint, hash, object};
use crate::cli::{CliCommand, CliError, take_flag_value};
use crate::evidence::{code_revision, save};
use crate::suite::SuiteTier;
use workload::{Expect, Layout, Read, Review, State, Step, Tree, Workload, distinct};

type Result<T> = std::result::Result<T, Error>;
const SLOTS: usize = 4;
const CATALOG: u64 = 4 << 20;
const STORE: u64 = 16 << 20;
const CONNECTIONS: usize = 16;
const CONNECTIONS_PER_OFFER: usize = 4;
const READS: usize = 8;
const READS_PER_OFFER: usize = 2;
const IDLE_SECONDS: u64 = 60;

fn check(ok: bool, why: &str) -> Result<()> {
    if !ok {
        return Err(format!("[INVARIANT_FAIL] share experiment: {why}").into());
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    Single,
    Isolated,
    Shared,
}

impl Arm {
    fn name(self) -> &'static str {
        match self {
            Self::Single => "one_share_control",
            Self::Isolated => "isolated_owners",
            Self::Shared => "one_owner",
        }
    }

    fn owner(self, slot: usize) -> usize {
        if self == Self::Isolated { slot } else { 0 }
    }

    fn owners(self, count: usize) -> usize {
        if self == Self::Isolated { count } else { 1 }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    full: bool,
    local: Option<Local>,
    output: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Local {
    binary: PathBuf,
    hardware: String,
    rustc: String,
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> std::result::Result<CliCommand, CliError> {
        if items.iter().any(|s| matches!(s.as_str(), "-h" | "--help")) {
            return Ok(CliCommand::Help);
        }
        let full = match items.first().map(String::as_str) {
            Some("full") => true,
            Some("smoke") => false,
            _ => return Err(CliError::new("expected share-experiment smoke or full")),
        };
        let mut seen = BTreeSet::new();
        let (mut binary, mut hardware, mut rustc, mut output) = (None, None, None, None);
        let mut i = 1;
        while let Some(item) = items.get(i) {
            let (flag, inline) = item
                .split_once('=')
                .map_or((item.as_str(), None), |(f, v)| (f, Some(v)));
            if !seen.insert(flag) {
                return Err(CliError::new(format!("duplicate {flag}")));
            }
            let value = take_flag_value(items, &mut i, inline, flag)?;
            if value.starts_with('-') || value.trim().is_empty() || value.contains(char::is_control)
            {
                return Err(CliError::new(format!("invalid {flag}")));
            }
            match flag {
                "--output" => output = Some(value.into()),
                "--loopback" => binary = Some(value.into()),
                "--hardware" if value.len() <= 160 => hardware = Some(value),
                "--rustc" if value.len() <= 160 => rustc = Some(value),
                _ => {
                    return Err(CliError::new(
                        "invalid share-experiment option; fixed public seeds only",
                    ));
                }
            }
            i += 1;
        }
        let local = match (binary, hardware, rustc) {
            (None, None, None) => None,
            (Some(binary), Some(hardware), Some(rustc)) => Some(Local {
                binary,
                hardware,
                rustc,
            }),
            _ => {
                return Err(CliError::new(
                    "specify --loopback, --hardware and --rustc together",
                ));
            }
        };
        Ok(CliCommand::ShareExperiment(Self {
            full,
            local,
            output: output.ok_or_else(|| CliError::new("share-experiment requires --output"))?,
        }))
    }

    pub(crate) fn execute(&self) -> Result<()> {
        if self.output.try_exists()? {
            return Err("share-experiment requires a new output file".into());
        }
        cancel::install()?;
        let tier = if self.full {
            SuiteTier::Full
        } else {
            SuiteTier::Smoke
        };
        let seeds = if self.full {
            tier.default_seeds()
        } else {
            &tier.default_seeds()[..1]
        };
        let profiles = simulation::profiles(std::path::Path::new("scenarios/profiles"))?;
        let plan = report::plan(self.full, seeds, &profiles)?;
        let revision = code_revision(false)?;
        let build = build_fingerprint()?;
        let machine = match &self.local {
            None => Json::Null,
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            Some(local) => local.identify()?,
            #[cfg(not(any(target_os = "macos", target_os = "linux")))]
            Some(_) => return Err("loopback requires macOS or Linux".into()),
        };
        let mut cases = Vec::new();
        let mut decision = report::Decision::default();
        if !self.full {
            decision
                .missing
                .insert("smoke only: short window and one pair");
        }
        if cfg!(debug_assertions) || revision.ends_with("-dirty") {
            decision.missing.insert("not a clean release run");
        }
        let mut failure = None;
        'cases: for count in 0..=SLOTS {
            for shape in [Layout::Overlap, Layout::Disjoint, Layout::Identical] {
                if count < 2 && shape != Layout::Overlap {
                    continue;
                }
                match report::case(self, count, shape, seeds, &profiles, &mut decision) {
                    Ok(case) => cases.push(case),
                    Err(error) => {
                        failure = Some(format!("{count} / {}: {error}", shape.name()));
                        break 'cases;
                    }
                }
            }
        }
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if let Some(local) = &self.local
            && failure.is_none()
            && (local.identify()? != machine || code_revision(false)? != revision)
        {
            failure = Some("build or revision changed during measurement".into());
        }
        let verdict = if failure.is_some() {
            "vetoed"
        } else {
            decision.verdict()
        };
        let report = object([
            ("kind", Json::string("share_experiment")),
            ("schema_version", Json::uint(1)),
            ("qualification", Json::string("advisory")),
            ("runner_version", Json::string(env!("CARGO_PKG_VERSION"))),
            ("revision", Json::string(revision)),
            ("build", build),
            ("loopback_build", machine),
            ("plan_sha256", Json::string(hash(&plan)?)),
            ("plan", plan),
            ("cases", Json::Array(cases)),
            ("outcome", Json::string(verdict)),
            (
                "failure",
                failure.as_deref().map_or(Json::Null, Json::string),
            ),
            ("reasons", decision.reasons()),
        ]);
        save(&self.output, &report.to_canonical_compact()?)?;
        if let Some(reason) = failure {
            return Err(reason.into());
        }
        println!(
            "PW E3: {verdict}; pairs per profile: {}; advisory only",
            seeds.len()
        );
        Ok(())
    }
}

struct Progress {
    bytes: u64,
    elapsed_ns: u64,
}

struct Wave {
    elapsed_ns: u64,
    offers: Vec<Progress>,
}

struct Charges {
    stored: u64,
    catalog: u64,
}

/// Methods return only after checking the actual response (including negative
/// answers). The shared script compares receipts, storage and delivered bytes,
/// not clocks, TCP buffer sizes or simulated wire overhead.
trait Driver {
    fn sample(&mut self, phase: &'static str, state: &State<'_>) -> Result<Vec<Charges>>;
    fn offer(&mut self, slot: usize, tree: &Tree, decision: Review) -> Result<Option<Cid>>;
    fn idle(&mut self) -> Result<()>;
    fn transfer(&mut self, offers: &[Tree]) -> Result<Wave>;
    fn reader(&mut self, op: Read, music: &Tree) -> Result<()>;
    fn get(&mut self, slot: usize, cid: &Cid, expect: Expect) -> Result<Option<Vec<u8>>>;
    fn stall(&mut self, first: &Tree) -> Result<()>;
    fn withdraw(&mut self, slot: usize, stalled: bool) -> Result<()>;
    fn stop(&mut self, active: Option<&Tree>) -> Result<()>;
}

struct Findings {
    answers: Json,
    transfer: Json,
}

fn exercise(driver: &mut impl Driver, work: &Workload, arm: Arm) -> Result<Findings> {
    let mut state = State::default();
    let mut answers = Vec::new();
    let mut transfer = Json::Null;
    for step in &work.steps {
        cancel::check()?;
        // An isolated fifth owner would not exercise the four-slot ceiling.
        if arm != Arm::Shared
            && matches!(
                step,
                Step::Offer(_, Review::Full, _) | Step::Sample("after_refusal")
            )
        {
            continue;
        }
        let mut value = Json::Null;
        match *step {
            Step::Offer(slot, decision, extra) => {
                let tree = if extra {
                    &work.extra
                } else {
                    &work.offers[slot]
                };
                let receipt = driver.offer(slot, tree, decision)?;
                check(
                    receipt.as_ref() == (decision == Review::Approve).then_some(&tree.root),
                    "wrong approval or receipt",
                )?;
                value = receipt.map_or(Json::Null, |root| Json::string(root.to_text()));
            }
            Step::Sample(phase) => {
                let actual = driver.sample(phase, &state)?;
                let expected = (0..arm.owners(work.offers.len()))
                    .map(|i| distinct(state.on(arm, i).map(|(_, t)| t)));
                check(
                    actual.iter().map(|u| u.stored).eq(expected)
                        && actual.iter().map(|u| u.stored).sum::<u64>() <= STORE
                        && actual.iter().map(|u| u.catalog).sum::<u64>() <= CATALOG,
                    "lost claim or aggregate budget drift",
                )?;
                value = Json::Array(
                    actual
                        .iter()
                        .map(|u| report::numbers(&[u.stored, u.catalog]))
                        .collect(),
                );
            }
            Step::Idle => driver.idle()?,
            Step::Transfer => {
                let wave = driver.transfer(&work.offers)?;
                check(
                    wave.offers
                        .iter()
                        .map(|p| p.bytes)
                        .eq(work.offers.iter().map(Tree::bytes)),
                    "lost independent progress",
                )?;
                value = Json::Array(wave.offers.iter().map(|p| Json::uint(p.bytes)).collect());
                transfer = wave.json();
            }
            Step::Reader(op) => driver.reader(op, &work.music)?,
            Step::Get(slot, ref cid, expect) => {
                let bytes = driver.get(slot, cid, expect)?;
                if let Some(raw) = &bytes {
                    cid.verify_raw_bytes(raw)?;
                    check(
                        expect == Expect::Exact
                            && state.live[&slot]
                                .objects
                                .get(cid)
                                .is_some_and(|o| &**o == raw),
                        "leaked or incorrect bytes",
                    )?;
                    value = Json::uint(raw.len() as u64);
                } else {
                    check(expect != Expect::Exact, "missing authorized reply")?;
                }
            }
            Step::Stall => driver.stall(&work.offers[0])?,
            Step::Withdraw(slot, stalled) => driver.withdraw(slot, stalled)?,
            Step::Stop => driver.stop(state.live.get(&0).copied())?,
        }
        state.apply(work, step);
        answers.push(Json::Array(vec![step.json(), value]));
    }
    Ok(Findings {
        answers: Json::Array(answers),
        transfer,
    })
}
