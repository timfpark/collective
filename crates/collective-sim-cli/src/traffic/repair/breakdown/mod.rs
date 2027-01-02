//! HE-06. Run ordinary whole-DAG hosts, retain only checked aggregates
//! and ordered evidence digests. Never run a scorecard suite here.

mod charges;
mod fixture;
mod report;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use super::report::count;
use super::sensitivity::{Error, digest};
use super::{SCENARIO, replay};
use crate::compare::{MetricUnit, ThresholdsConfig};
use crate::config::sha256_hex;
use crate::evidence;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::DEFAULT_FULL_ADR_SEEDS as SEEDS;

pub(super) use charges::repeated_literals;
pub(super) use report::inventory_screen;

const PROFILES: [&str; 3] = ["direct", "tor", "dual"];

fn targets() -> Result<Json, Error> {
    let text = fs::read_to_string("scorecard/thresholds.json")?;
    let config = ThresholdsConfig::parse_str(&text)?;
    let reference = config
        .scenarios
        .get(fixture::REFERENCE)
        .ok_or("missing target reference")?;
    let mut profiles = BTreeMap::new();
    for profile in PROFILES {
        let costs = reference
            .get(profile)
            .and_then(|p| p.get("hosting_cost"))
            .ok_or("missing hosting targets")?;
        let mut targets = BTreeMap::new();
        for (name, unit) in [
            ("storage_gb_per_useful_gb", MetricUnit::GbPerUsefulGb),
            ("traffic_gb_per_useful_gb", MetricUnit::GbPerUsefulGb),
            (
                "traffic_gb_per_useful_gb_per_day",
                MetricUnit::GbPerUsefulGbPerDay,
            ),
        ] {
            let cost = costs
                .get(name)
                .filter(|t| t.unit == unit)
                .ok_or("missing comparable target")?;
            targets.insert(name.into(), Json::float(cost.target));
        }
        profiles.insert(profile.into(), Json::Object(targets));
    }
    Ok(object([
        ("reference", Json::string(fixture::REFERENCE)),
        (
            "thresholds_sha256",
            Json::string(sha256_hex(text.as_bytes())),
        ),
        ("provisional", Json::Object(profiles)),
    ]))
}

pub(crate) fn execute(output: Option<&Path>) -> Result<(), Error> {
    if let Some(path) = output
        && path.try_exists()?
    {
        return Err(format!("output '{}' already exists", path.display()).into());
    }
    let plan = fixture::Plan::freeze()?;
    let design = object([
        ("inputs", plan.inputs),
        ("rules", report::rules()),
        ("targets", targets()?),
    ]);
    let frozen = digest(&design)?;
    let revision = evidence::code_revision(false)?;
    let binary = sha256_hex(&fs::read(std::env::current_exe()?)?);
    println!("HE-06 plan {}", frozen.as_str().expect("SHA-256"));
    println!("Screen for investigation only. No policy change or measured savings.");
    let mut matrix = report::Matrix::new();
    for (case, trials) in plan.trials {
        if trials.len() != SEEDS.len() {
            return Err(format!("wrong number of HE-06 fixtures for {case}").into());
        }
        for (profile, link) in PROFILES.into_iter().zip(&plan.profiles) {
            let mut rows = Vec::new();
            for (seed, m) in SEEDS.into_iter().zip(&trials) {
                let run = replay(m, &link.config, seed)
                    .map_err(|e| format!("{case}/{profile}/{seed}: {e}"))?;
                rows.push(
                    charges::measure(m, &run)
                        .map_err(|e| format!("{case}/{profile}/{seed}: {e}"))?,
                );
            }
            println!("{case}/{profile}: {} seeds", rows.len());
            matrix.insert((case, profile), rows);
        }
    }
    let results = report::reduce(&matrix)?;
    let json = object([
        ("kind", Json::string("hosting_breakdown")),
        ("schema_version", Json::uint(1)),
        ("simulator_version", Json::string(SIMULATOR_VERSION)),
        ("revision", Json::string(revision)),
        ("binary_sha256", Json::string(binary)),
        ("plan_sha256", frozen),
        ("plan", design),
        ("results_sha256", digest(&results)?),
        ("results", results),
    ])
    .to_canonical_compact()?;
    if json.len() > 128 * 1024 {
        return Err("HE-06 index exceeds 128 KiB".into());
    }
    if let Some(path) = output {
        evidence::publish(path, &json, "he-06")?;
    }
    Ok(())
}
