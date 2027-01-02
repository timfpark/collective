//! HE-18: compare suppression alone on a fixed, contested whole-DAG repair.

mod fixture;
mod policy;
mod report;
#[cfg(test)]
mod tests;
mod wire;

use std::collections::BTreeMap;
use std::path::Path;

use super::report::count;
use super::sensitivity::{Error, digest, freeze_demand};
use crate::config::sha256_hex;
use crate::experiment::object;
use crate::json::{JsonNumber, JsonValue as Json};
use crate::scorecard::SIMULATOR_VERSION;
use crate::stage2::replicas::hours;
use crate::suite::DEFAULT_PR_SMOKE_SEEDS;
use report::Observation;
pub(crate) use wire::Race;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    Independent,
    Jitter,
    Rendezvous,
    Intent,
}

const CANDIDATES: [(&str, Arm); 3] = [
    ("jitter", Arm::Jitter),
    ("rendezvous", Arm::Rendezvous),
    ("intent", Arm::Intent),
];
const REDUCTION: u128 = 30;

/// Only A selects the primary pairs. Regressions in *any* paired case
/// disqualify an arm, including cases with no surplus in the denominator.
#[derive(Clone, Copy, Default)]
struct Screen {
    overlaps: usize,
    a: u128,
    candidate: u128,
    regressions: usize,
}

impl Screen {
    fn compare(&mut self, a: &Observation, trial: &Observation) -> Result<Json, Error> {
        if a.overlapping_loss() {
            self.overlaps += 1;
            self.a += a.excess;
            self.candidate += trial.excess;
        }
        let worse = trial.regressions(a)?;
        self.regressions += usize::from(!worse.is_empty());
        let control = |o: &Observation| {
            i128::from(
                o.run
                    .result
                    .stage2
                    .community_window_wire
                    .control_total_bytes(),
            )
        };
        Ok(object([
            ("regressions", Json::Array(worse)),
            (
                "added_control_bytes",
                Json::Number(JsonNumber::Int((control(trial) - control(a)).try_into()?)),
            ),
            ("candidate", trial.json()?),
        ]))
    }

    fn passes(&self, complete: bool) -> bool {
        complete
            && self.a > 0
            && self.regressions == 0
            && self.candidate * 100 <= self.a * (100 - REDUCTION)
    }

    fn json(&self, complete: bool) -> Json {
        object([
            ("overlap_pairs", count(self.overlaps)),
            ("a_excess_byte_ns", Json::uint128(self.a)),
            ("candidate_excess_byte_ns", Json::uint128(self.candidate)),
            ("a_excess_byte_hours", Json::float(hours(self.a))),
            (
                "candidate_excess_byte_hours",
                Json::float(hours(self.candidate)),
            ),
            (
                "reduction_percent",
                Json::opt_float(
                    (self.a > 0).then(|| 100.0 * (1.0 - self.candidate as f64 / self.a as f64)),
                ),
            ),
            ("regressed_pairs", count(self.regressions)),
            ("passes", Json::Bool(self.passes(complete))),
        ])
    }
}

pub(crate) fn execute(mut seeds: Vec<u64>, output: Option<&Path>) -> Result<(), Error> {
    seeds.sort_unstable();
    if let Some(path) = output
        && path.try_exists()?
    {
        return Err(format!("output '{}' already exists", path.display()).into());
    }
    let inputs = super::development_inputs(&seeds)?;
    let source = &inputs.scenarios[super::SCENARIO];
    let settings = object([
        ("source_manifest_sha256", Json::string(&source.sha256)),
        (
            "fixture_sha256",
            Json::string(sha256_hex(include_bytes!("fixture.rs"))),
        ),
        (
            "faults_sha256",
            Json::string(sha256_hex(include_bytes!("wire.rs"))),
        ),
        (
            "policy_sha256",
            Json::string(sha256_hex(include_bytes!("policy.rs"))),
        ),
        ("configured_k", Json::uint(3)),
        (
            "participants",
            Json::Array(fixture::CONTRIBUTORS.map(count).into()),
        ),
        ("max_outstanding_per_host", Json::uint(1)),
        ("max_wait_ns", Json::uint(policy::LIFETIME)),
        (
            "max_fallback_ns",
            Json::uint(policy::LIFETIME + policy::CHECK_LIMIT.as_nanos()),
        ),
        ("rpc_limit_ns", Json::uint(policy::RPC_LIMIT.as_nanos())),
        ("check_limit_ns", Json::uint(policy::CHECK_LIMIT.as_nanos())),
        ("minimum_reduction_percent", Json::uint128(REDUCTION)),
        (
            "call_columns",
            Json::Array(
                [
                    "attempt_id",
                    "peer",
                    "start_ns",
                    "end_ns",
                    "outcome",
                    "cause",
                ]
                .map(Json::string)
                .into(),
            ),
        ),
        (
            "event_columns",
            Json::Array(
                ["host", "at_ns", "action", "duration_ns"]
                    .map(Json::string)
                    .into(),
            ),
        ),
    ]);
    let settings_hash = digest(&settings)?;
    let complete = seeds == DEFAULT_PR_SMOKE_SEEDS;
    let mut eligible = [true; CANDIDATES.len()];
    let mut profiles = BTreeMap::new();
    let mut runs = Vec::new();
    for link in inputs.profiles {
        let profile = &link.config;
        let mut screens = [Screen::default(); CANDIDATES.len()];
        let mut hashes = Vec::new();
        for &seed in &seeds {
            for case in fixture::CASES {
                let trial = fixture::Trial::new(source, seed, case)?;
                trial.manifest.validate_against_profile(profile)?;
                let observe = |arm| {
                    Observation::new(&trial, profile, seed, arm).map_err(|e| {
                        format!("coordination {case}/{}/{seed}/{arm:?}: {e}", profile.name)
                    })
                };
                let a = observe(Arm::Independent)?;
                let objects = a.run.replicas.sizes.iter().map(|(cid, &size)| {
                    Json::Array(vec![Json::string(cid.to_text()), Json::uint(size)])
                });
                let objects_hash = digest(&Json::Array(objects.collect()))?;
                let mut pairs = BTreeMap::new();
                for (i, (name, arm)) in CANDIDATES.into_iter().enumerate() {
                    pairs.insert(name.to_owned(), screens[i].compare(&a, &observe(arm)?)?);
                }
                let result = object([
                    ("overlapping_loss", Json::Bool(a.overlapping_loss())),
                    ("a", a.json()?),
                    ("pairs", Json::Object(pairs)),
                ]);
                let fixed = object([
                    ("profile", Json::string(&profile.name)),
                    ("profile_sha256", Json::string(&link.sha256)),
                    ("objects_sha256", objects_hash),
                    ("settings_sha256", settings_hash.clone()),
                    ("fixture", trial.fixed),
                ]);
                let input_hash = digest(&fixed)?;
                let result_hash = digest(&result)?;
                hashes.push(Json::Array(vec![input_hash.clone(), result_hash.clone()]));
                if output.is_some() {
                    runs.push(object([
                        ("fixed", fixed),
                        ("input_sha256", input_hash),
                        ("result", result),
                        ("result_sha256", result_hash),
                    ]));
                }
            }
        }
        let mut arms = BTreeMap::new();
        for (i, (name, _)) in CANDIDATES.into_iter().enumerate() {
            let screen = screens[i];
            eligible[i] &= screen.passes(complete);
            println!(
                "{}/{name}: {} overlap pairs, {:.2} -> {:.2} excess byte-hours; {} regressed pairs",
                profile.name,
                screen.overlaps,
                hours(screen.a),
                hours(screen.candidate),
                screen.regressions
            );
            arms.insert(name.to_owned(), screen.json(complete));
        }
        profiles.insert(
            profile.name.clone(),
            object([
                ("arms", Json::Object(arms)),
                ("evidence_sha256", digest(&Json::Array(hashes))?),
            ]),
        );
    }
    let keep = eligible
        .iter()
        .position(|&pass| pass)
        .map_or("a", |i| CANDIDATES[i].0);
    println!(
        "Development only: keep {keep}{}",
        if complete {
            ""
        } else {
            " (incomplete seed set)"
        }
    );
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("coordination_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("observation_parity", Json::Bool(true)),
            (
                "seeds",
                Json::Array(seeds.into_iter().map(Json::uint).collect()),
            ),
            ("settings", settings),
            ("complete", Json::Bool(complete)),
            ("keep", Json::string(keep)),
            ("profiles", Json::Object(profiles)),
            ("runs", Json::Array(runs)),
        ]);
        crate::evidence::save(path, &report.to_canonical_compact()?)?;
    }
    Ok(())
}
