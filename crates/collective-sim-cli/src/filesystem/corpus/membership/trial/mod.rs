//! SCM-5. Bind real public roots once per population, arm, link and seed.
//! Access phases reuse only the verified bindings, never the other phase's
//! cache, simulated circuits or link draws. Only the separate SCM-4 machine
//! companion runs CLI processes or sockets.

mod control;
mod driver;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) mod machine;
mod network;
mod report;
mod workload;

use std::path::PathBuf;
use std::sync::Arc;

use collective_fs::draft::link::PublicLink;
use collective_fs::draft::membership::{
    Catalog, Error as Fault, Limits, Receipt, Request, Source, Verified,
};
use collective_object::{Cid, FormatPolicy};

use super::{CONTROL, Error, Json, hash, object};
use crate::cli::{CliCommand, CliError, take_flag_value};
use crate::config::sha256_hex;
use crate::evidence::{code_revision, save};
use crate::filesystem::corpus::{DATA_SEED, REQUEST_SEED, build_fingerprint};
use crate::read_sim::{COHORT, Links};
use crate::suite::SuiteTier;

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const SMALL: &[u32] = &[0, 1, 2, 8, 9];
const FULL: &[u32] = &[0, 1, 2, 8, 9, 100, 1_000, 10_000];
const STRESS: &[u32] = &[100_000, 1_000_000];
const STRESS_CAP: u32 = 70_000;

pub(crate) fn switch_inputs() -> Result<String, Error> {
    hash(&object([
        (
            "generator",
            Json::string(sha256_hex(include_bytes!("../../membership.rs"))),
        ),
        (
            "operations",
            Json::string(sha256_hex(include_bytes!("../operations.rs"))),
        ),
        ("data_seed", Json::uint(DATA_SEED)),
        ("request_seed", Json::uint(REQUEST_SEED)),
        ("policy", report::policy()),
    ]))
}

/// Compact ADR 0034 projection. Product collection owns the second pass.
/// It reuses the root-only admission, local checks and cold switch wave
/// without running unrelated fault cases or reading an experiment report.
pub(crate) fn switch_observation(
    profile: &str,
    profile_hash: &str,
    seed: u64,
    count: u32,
    slots: bool,
) -> Result<Json, Error> {
    let tier = if SuiteTier::Smoke.default_seeds().contains(&seed) {
        SuiteTier::Smoke
    } else {
        SuiteTier::Full
    };
    check(
        tier.default_seeds().contains(&seed),
        "unregistered membership seed",
    )?;
    let links = Links::load()?;
    let (digest, config) = links.broadband(profile, network::STORE_BYTES)?;
    check(digest == profile_hash, "changed membership link profile")?;
    let (_, transport) = links
        .profiles()
        .find(|(name, _)| *name == profile)
        .ok_or("missing profile")?;
    let mut work = workload::Workload::new(count, tier.default_seeds())?;
    work.phases
        .retain(|phase| matches!(phase.name, "catalog" | "switch"));
    let arm = if slots { Arm::Eight } else { Arm::Catalog };
    let run = driver::run(&Arc::new(work), arm, seed, &config, transport, None)?;
    let setup = &run["catalog"];
    let wave = &run["switch"];
    Ok(object([
        ("verified_joins", Json::uint(setup.verified_joins as u64)),
        ("setup_requests", Json::uint(setup.setup.requests)),
        ("idle_ns", Json::uint(setup.idle_ns + wave.idle_ns)),
        (
            "idle_requests",
            Json::uint(setup.idle.requests + wave.idle.requests),
        ),
        (
            "local_requests",
            Json::uint(setup.local.requests + wave.local.requests),
        ),
        ("requests", Json::uint(wave.reads.requests)),
        (
            "wire_bytes",
            Json::uint(wave.reads.sent + wave.reads.received),
        ),
        ("hits", Json::uint(wave.hits)),
        ("evicted_roots", Json::uint(wave.cold_evictions)),
        (
            "verified_ns",
            Json::Array(
                wave.attempts
                    .iter()
                    .map(|a| Json::opt_uint((a.outcome == "verified").then_some(a.elapsed)))
                    .collect(),
            ),
        ),
        (
            "trace_fingerprint",
            Json::string(hash(&Json::Array(vec![
                Json::string(&setup.trace),
                Json::string(&wave.trace),
            ]))?),
        ),
    ]))
}

fn check(valid: bool, why: &str) -> Result<(), Error> {
    if !valid {
        return Err(format!("[INVARIANT_FAIL] {why}").into());
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    Eight,
    Catalog,
}

#[derive(Clone)]
enum Owner {
    Eight(Arc<control::Slots>),
    Catalog(Arc<Catalog>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Usage {
    joined: usize,
    joining: bool,
    reads: usize,
    raw: usize,
    objects: usize,
    claims: usize,
    pins: usize,
    hits: u64,
    evictions: u64,
    bypasses: u64,
}

impl Owner {
    fn new(arm: Arm, limits: Limits) -> Result<Self, Error> {
        Ok(match arm {
            Arm::Eight => Self::Eight(Arc::new(control::Slots::new(limits.cache_bytes))),
            Arm::Catalog => Self::Catalog(Arc::new(
                Catalog::new(limits).map_err(|e| format!("catalog: {e:?}"))?,
            )),
        })
    }

    fn usage(&self) -> Usage {
        match self {
            Self::Eight(slots) => slots.usage(),
            Self::Catalog(catalog) => {
                let s = catalog.status();
                Usage {
                    joined: s.joined,
                    joining: s.joining,
                    reads: s.reads,
                    raw: s.cache.raw_bytes,
                    objects: s.cache.objects,
                    claims: s.cache.claims,
                    pins: s.cache.pins,
                    hits: s.cache.hits,
                    evictions: s.cache.evictions,
                    bypasses: s.cache.bypasses,
                }
            }
        }
    }

    fn identity(&self, alias: &str) -> Option<(Cid, u64)> {
        match self {
            Self::Eight(slots) => slots.identity(alias),
            Self::Catalog(catalog) => catalog.detail(alias).map(|d| (d.root, d.generation)),
        }
    }

    fn cached(&self, cid: &Cid) -> bool {
        match self {
            Self::Eight(slots) => slots.cached(cid),
            Self::Catalog(catalog) => catalog.cached(cid),
        }
    }

    fn evict(&self, cid: &Cid) -> Result<bool, Fault> {
        match self {
            Self::Eight(slots) => slots.evict(cid),
            Self::Catalog(catalog) => catalog.evict(cid),
        }
    }

    async fn join(&self, source: &dyn Source, link: &PublicLink) -> Result<Receipt, Fault> {
        match self {
            Self::Eight(slots) => slots.join(source, link).await,
            Self::Catalog(catalog) => {
                let proposal = catalog.prepare(source, link, None).await?;
                let receipt = proposal.receipt();
                if &receipt.root != link.root()
                    || !receipt.already_joined
                        && !link.allows_alias(&receipt.alias, catalog.status().joined + 1)
                {
                    return Err(Fault::Changed);
                }
                proposal.commit()
            }
        }
    }

    async fn read(
        &self,
        source: &dyn Source,
        alias: &str,
        request: Request<'_>,
    ) -> Result<Verified, Fault> {
        match self {
            Self::Eight(slots) => slots.read(source, alias, request).await,
            Self::Catalog(catalog) => catalog.select(source, alias, request)?.run().await,
        }
    }

    async fn leave(&self, name: &str) -> Result<(), Fault> {
        match self {
            Self::Eight(slots) => slots.leave(name).await,
            Self::Catalog(catalog) => catalog.leave(name).await,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    mode: String,
    output: PathBuf,
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        if items.iter().any(|s| matches!(s.as_str(), "-h" | "--help")) {
            return Ok(CliCommand::Help);
        }
        let Some(mode @ ("smoke" | "full" | "stress")) = items.first().map(String::as_str) else {
            return Err(CliError::new(
                "expected membership-experiment smoke, full or stress",
            ));
        };
        let mut i = 1;
        let inline = match items.get(i).map(String::as_str) {
            Some("--output") => None,
            Some(s) if s.starts_with("--output=") => s.strip_prefix("--output="),
            _ => return Err(CliError::new("membership-experiment requires --output")),
        };
        let output = take_flag_value(items, &mut i, inline, "--output")?;
        if i + 1 != items.len() || output.starts_with('-') {
            return Err(CliError::new(
                "expected only --output <new.json>; seeds are fixed",
            ));
        }
        Ok(CliCommand::MembershipExperiment(Self {
            mode: mode.into(),
            output: output.into(),
        }))
    }

    pub(crate) fn execute(&self) -> Result<(), Error> {
        let links = Links::load()?;
        let (counts, tier) = match self.mode.as_str() {
            "smoke" => (SMALL, SuiteTier::Smoke),
            "full" => (FULL, SuiteTier::Full),
            "stress" => (STRESS, SuiteTier::Smoke),
            _ => unreachable!("parsed mode"),
        };
        let stress = self.mode == "stress";
        let seeds = if stress {
            &tier.default_seeds()[..1]
        } else {
            tier.default_seeds()
        };
        let revision = code_revision(false)?;
        let build = build_fingerprint()?;
        let mut populations = Vec::new();
        let mut identities = Vec::new();
        for &requested in counts {
            let workload = Arc::new(workload::Workload::new(requested, seeds)?);
            identities.push(workload.identity.clone());
            let mut profiles = Vec::new();
            for (name, transport) in links.profiles() {
                let (_, config) = links.broadband(name, network::STORE_BYTES)?;
                let runs = report::measure(&workload, name, &config, transport, seeds)
                    .map_err(|e| format!("{requested} memberships / {name}: {e}"))?;
                profiles.push(runs);
            }
            populations.push(object([
                ("requested", Json::uint(requested.into())),
                ("synthetic_metadata", Json::uint(requested.into())),
                ("admission_cap", Json::uint(workload.bindings.len() as u64)),
                ("stress_probe", Json::Bool(stress)),
                ("workload", workload.identity.clone()),
                ("profiles", Json::Array(profiles)),
            ]));
        }
        let plan = object([
            ("mode", Json::string(&self.mode)),
            (
                "counts",
                Json::Array(counts.iter().map(|&n| Json::uint(n.into())).collect()),
            ),
            (
                "seed_set_id",
                Json::string(if stress {
                    "scm-stress-v1"
                } else {
                    tier.default_seed_set_id()
                }),
            ),
            (
                "seeds",
                Json::Array(seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("cohort", Json::string(COHORT)),
            ("link_profiles_sha256", links.hashes()),
            (
                "workload_sha256",
                Json::string(hash(&Json::Array(identities))?),
            ),
            ("policy", report::policy()),
        ]);
        let report = object([
            ("kind", Json::string("membership_experiment")),
            ("schema_version", Json::uint(1)),
            ("qualification", Json::string("advisory")),
            ("runner_version", Json::string(env!("CARGO_PKG_VERSION"))),
            ("revision", Json::string(revision)),
            ("build", build),
            ("plan_sha256", Json::string(hash(&plan)?)),
            ("plan", plan),
            ("populations", Json::Array(populations)),
        ]);
        save(&self.output, &report.to_canonical_compact()?)?;
        if stress {
            println!(
                "SCM-5 stress: truncated prefixes only (at most {STRESS_CAP} verified joins); no score"
            );
        } else {
            println!(
                "SCM-5 {}: {} populations, {} seeds per profile, direct and simulated Tor replayed; advisory only",
                self.mode,
                counts.len(),
                seeds.len()
            );
        }
        Ok(())
    }
}
