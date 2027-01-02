//! SCX R1: one shared clean reference per profile and seed. Both members
//! of the no-fault pair and every degraded arm get their own exact replay.
//! These are D6 inputs, not a qualification or a comparison across builds.

mod fixture;
mod measure;
mod service;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use super::Probe;
use crate::cli::{CliCommand, CliError, take_flag_value};
use crate::compare::product::fairness::cohort_links;
use crate::config::sha256_hex;
use crate::evidence::{MAX_RECORD_BYTES, code_revision, publish};
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::runner::{Experiment, run_single_seed_inner};
use crate::scorecard::{NANOS_PER_SEC as SECOND, SIMULATOR_VERSION, SeedRunResult};
use crate::stage2::fairness;
use crate::suite::SuiteTier;
pub(crate) use fixture::{Condition, Draw, workload};
pub(crate) use measure::SERVICE_TARGET;
pub(crate) use service::ISOLATION_WINDOW;
use service::Service;

type Error = Box<dyn std::error::Error + Send + Sync>;

fn count(value: usize) -> Json {
    Json::uint(value as u64)
}

fn digest(json: &Json) -> Result<Json, Error> {
    Ok(Json::string(sha256_hex(
        json.to_canonical_compact()?.as_bytes(),
    )))
}

pub(crate) struct Capture {
    pub traffic: Probe,
    pub load: Option<fairness::Report>,
    pub service: Service,
}

#[derive(PartialEq)]
struct Pass {
    draw: Draw,
    run: SeedRunResult,
    evidence: Json,
}

impl Pass {
    fn run(mut draw: Draw, condition: Condition) -> Result<Self, Error> {
        let mut capture = Capture {
            traffic: Probe::default(),
            load: None,
            service: Service::new(&draw, condition)?,
        };
        if !draw.manifest.hostile_peers.is_empty() {
            return Err("non-honest actors in reference inputs".into());
        }
        draw.manifest.hostile_peers = condition.actors();
        let run = run_single_seed_inner(
            &draw.manifest,
            &draw.links,
            draw.seed,
            None,
            Some(Experiment::Resilience(&mut capture)),
            #[cfg(test)]
            false,
        )?;
        let evidence = measure::observations(&draw, capture, &run)?;
        draw.manifest.hostile_peers.clear();
        Ok(Self {
            draw,
            run,
            evidence,
        })
    }

    fn check_pair(&self, other: &Self, identical: bool) -> Result<(), Error> {
        if self.draw != other.draw
            || self.run.stage2.editions != other.run.stage2.editions
            || self.run.stage2.sleep_outages != other.run.stage2.sleep_outages
            || self.run.opening_speed.eligible_read_attempts
                != other.run.opening_speed.eligible_read_attempts
        {
            return Err("[INVARIANT_FAIL] unmatched honest inputs, editions or demand".into());
        }
        if identical && self != other {
            return Err("[INVARIANT_FAIL] clean control or replay observation/trace drift".into());
        }
        Ok(())
    }

    fn replayed(draw: &Draw, condition: Condition) -> Result<Self, Error> {
        let pass = Self::run(draw.clone(), condition)?;
        let replay = Self::run(draw.clone(), condition)?;
        pass.check_pair(&replay, true)?;
        Ok(pass)
    }

    fn record(self) -> Result<Json, Error> {
        Ok(object([
            ("replay_sha256", digest(&self.evidence)?),
            ("observations", self.evidence),
        ]))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Replay {
    PerArm,
    /// Product evidence compares the whole draw on two fresh passes. Save
    /// the identical no-fault observations once, referenced by their digest.
    WholeDraw,
}

pub(crate) fn paired(draw: &Draw, replay: Replay) -> Result<Json, Error> {
    let inputs = draw.inputs();
    let observe = |condition| match replay {
        Replay::PerArm => Pass::replayed(draw, condition),
        Replay::WholeDraw => Pass::run(draw.clone(), condition),
    };
    let clean = observe(Condition::Clean)?;
    let mut arms = BTreeMap::new();
    for (label, condition) in Condition::PAIRED {
        let arm = observe(condition)?;
        clean.check_pair(&arm, condition == Condition::Clean)?;
        let record = if matches!(replay, Replay::WholeDraw) && condition == Condition::Clean {
            object([("replay_sha256", digest(&arm.evidence)?)])
        } else {
            arm.record()?
        };
        arms.insert(label.into(), record);
    }
    let roots = clean
        .run
        .stage2
        .editions
        .iter()
        .map(|e| Json::string(e.root_cid.to_text()))
        .collect();
    Ok(object([
        ("inputs_sha256", digest(&inputs)?),
        ("inputs", inputs),
        ("edition_roots", Json::Array(roots)),
        ("clean", clean.record()?),
        ("paired", Json::Object(arms)),
    ]))
}

pub(crate) fn unsupported() -> Json {
    Json::Array(
        [
            "standard_20_percent_mix",
            "stream_stall_trickle_and_non_completion",
            "inbound_and_stream_permit_timing",
            "floods",
            "false_claims",
            "shared_storage_identities_and_replica_independence",
            "blocked_bootstrap_and_bridges",
            "targeted_dataset_suppression",
            "private_and_capability_encrypted_workloads",
            "authorization_and_downgrade_audits",
            "persistent_connections_and_bans",
            "passive_observers_and_privacy_audits",
            "protected_stress_mixes",
        ]
        .map(Json::string)
        .to_vec(),
    )
}

fn check_draws(tier: SuiteTier, seeds: &[u64]) -> Result<(), Error> {
    if tier.allows_holdout()
        || seeds.iter().collect::<BTreeSet<_>>().len() != seeds.len()
        || seeds != tier.default_seeds()
    {
        return Err("expected each public tuning draw once in plan order".into());
    }
    Ok(())
}

fn collect(tier: SuiteTier) -> Result<Json, Error> {
    let seeds = tier.default_seeds();
    check_draws(tier, seeds)?;
    let workloads = seeds
        .iter()
        .copied()
        .map(fixture::workload)
        .collect::<Vec<_>>();
    let mut profiles = Vec::new();
    for &name in tier.required_profiles() {
        let profile = cohort_links(name)?;
        let mut draws = Vec::new();
        let mut observed = Vec::new();
        for (&seed, workload) in seeds.iter().zip(&workloads) {
            let draw = Draw::freeze(seed, workload, &profile)?;
            draws.push(paired(&draw, Replay::PerArm).map_err(|e| format!("{name}/{seed}: {e}"))?);
            observed.push(draw.seed);
        }
        check_draws(tier, &observed)?;
        profiles.push(object([
            ("profile", Json::string(name)),
            ("draws", Json::Array(draws)),
        ]));
    }
    Ok(object([
        ("kind", Json::string("resilience_experiment")),
        ("schema_version", Json::uint(1)),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
        ("revision", Json::string(code_revision(false)?)),
        (
            "build_sha256",
            Json::string(sha256_hex(&std::fs::read(std::env::current_exe()?)?)),
        ),
        ("suite", Json::string(tier.suite_name())),
        ("seed_set_id", Json::string(tier.default_seed_set_id())),
        (
            "seeds",
            Json::Array(seeds.iter().copied().map(Json::uint).collect()),
        ),
        ("workloads", Json::Array(workloads)),
        (
            "replica_unit",
            Json::string("verified_flushed_simulated_store"),
        ),
        (
            "shared_provider_domain",
            Json::Array(fixture::PROVIDERS.map(count).to_vec()),
        ),
        ("profiles", Json::Array(profiles)),
        ("scope", Json::string("synthetic_public_d6_inputs_only")),
        ("unsupported_adr_0012", unsupported()),
    ]))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    tier: SuiteTier,
    output: PathBuf,
}

impl Args {
    pub(crate) fn parse(items: &[String]) -> Result<CliCommand, CliError> {
        if items.iter().any(|s| matches!(s.as_str(), "--help" | "-h")) {
            return Ok(CliCommand::Help);
        }
        let tier = match items.first().map(String::as_str) {
            Some("smoke") => SuiteTier::Smoke,
            Some("full") => SuiteTier::Full,
            _ => {
                return Err(CliError::new(
                    "expected resilience-experiment smoke or full",
                ));
            }
        };
        let mut i = 1;
        let inline = match items.get(i).map(String::as_str) {
            Some("--output") => None,
            Some(s) if s.starts_with("--output=") => s.strip_prefix("--output="),
            _ => return Err(CliError::new("resilience-experiment requires --output")),
        };
        let output = take_flag_value(items, &mut i, inline, "--output")?;
        if output.starts_with('-') || i + 1 != items.len() {
            return Err(CliError::new(
                "expected only --output <new.json>; seeds are fixed",
            ));
        }
        Ok(CliCommand::ResilienceExperiment(Self {
            tier,
            output: output.into(),
        }))
    }

    pub(crate) fn execute(&self) -> Result<(), Error> {
        let report = collect(self.tier)?.to_canonical_compact()?;
        if report.len() as u64 > MAX_RECORD_BYTES {
            return Err("paired service observations exceed evidence bound".into());
        }
        publish(&self.output, &report, "resilience-")?;
        println!(
            "D6 input subset: {} paired seeds per profile ({}); no Stage 3 verdict",
            self.tier.default_seeds().len(),
            self.tier.required_profiles().join(", ")
        );
        Ok(())
    }
}
