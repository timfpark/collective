//! HE-12: price one piece of hidden information, not a new placement
//! strategy. This development screen only decides whether to test timing
//! changes. The diagnostic cannot qualify as a deployable candidate.

mod diagnostic;
mod fixture;
mod protection;
mod report;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::compare::ParsedScorecardReport;
use crate::config::{LoadedLinkProfile, sha256_hex};
use crate::experiment::{locked_dag_inputs, object};
use crate::json::JsonValue as Json;
use crate::runner::RunError;
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::{DEFAULT_PR_SMOKE_SEEDS, SuiteTier};

use super::report::count;
use super::sensitivity::{self, Error, digest};
use super::{Replay, SCENARIO};
pub(crate) use diagnostic::Diagnostic;
use fixture::{CASES, LOSS, PRIMARY, Trial};

const REDUCTION_PERCENT: u64 = 30;

fn field<'a>(json: &'a Json, key: &str) -> Result<&'a Json, Error> {
    json.as_object()
        .and_then(|o| o.get(key))
        .ok_or_else(|| format!("missing absence field {key}").into())
}

#[derive(Default)]
struct Screen {
    ordinary: u64,
    reference: u64,
    regressions: usize,
}

impl Screen {
    fn add(&mut self, result: &Json, case: &str) -> Result<(), Error> {
        if !field(result, "protection_regressions")?
            .as_array()
            .ok_or("invalid regressions")?
            .is_empty()
        {
            self.regressions += 1;
        }
        if case == PRIMARY {
            let traffic = |arm| -> Result<u64, Error> {
                field(field(result, arm)?, "maintenance_bytes")?
                    .as_u64()
                    .ok_or_else(|| "missing maintenance bytes".into())
            };
            self.ordinary += traffic("a")?;
            self.reference += traffic("diagnostic_only")?;
        }
        Ok(())
    }

    fn verdict(&self, complete: bool) -> &'static str {
        if !complete || self.ordinary == 0 {
            "inconclusive"
        } else if self.regressions == 0
            && 100 * u128::from(self.reference)
                <= u128::from(100 - REDUCTION_PERCENT) * u128::from(self.ordinary)
        {
            "proceed"
        } else {
            "no-go"
        }
    }
}

pub(crate) fn execute(
    mut seeds: Vec<u64>,
    dir: Option<&Path>,
    output: Option<&Path>,
) -> Result<(), Error> {
    seeds.sort_unstable();
    if let Some(path) = output
        && path.try_exists()?
    {
        return Err(format!("output '{}' already exists", path.display()).into());
    }
    let mut inputs = locked_dag_inputs(SuiteTier::Smoke, &[SCENARIO.to_owned()], Some(&seeds), 1)?;
    let source = &inputs.scenarios[SCENARIO];
    let dual = LoadedLinkProfile::from_path(Path::new("scenarios/profiles/dual.json"))?;
    let full =
        ParsedScorecardReport::from_path(Path::new("scorecard/baselines/full.json"), "locked")?;
    if dual.config.name != "dual"
        || full
            .provenance
            .link_profiles_sha256
            .as_ref()
            .and_then(|p| p.get("dual"))
            != Some(&dual.sha256)
    {
        return Err("mixed profile differs from locked Full input".into());
    }
    inputs.profiles.push(dual);
    let settings = object([
        ("primary_case", Json::string(PRIMARY)),
        (
            "minimum_maintenance_reduction_percent",
            Json::uint(REDUCTION_PERCENT),
        ),
        ("require_no_protection_regressions", Json::Bool(true)),
        ("claim_ttl_ns", Json::uint(diagnostic::CLAIM_TTL_NS)),
        ("prefix_end_exclusive_ns", Json::uint(fixture::FIRST_WAKE)),
        ("repair_horizon_ns", Json::uint(fixture::HORIZON)),
        (
            "budgets_bytes",
            Json::Array(
                source
                    .manifest
                    .hosts
                    .honest_hosts
                    .iter()
                    .map(|h| Json::uint(h.storage_budget_bytes))
                    .collect(),
            ),
        ),
        ("household", Json::string("adjacent_slot_pairs")),
    ]);
    let build = Json::string(sha256_hex(&fs::read(std::env::current_exe()?)?));
    if let Some(dir) = dir {
        fs::create_dir_all(dir)?;
    }
    let mut runs = Vec::new();
    let mut summaries = BTreeMap::new();
    let mut verdict = "proceed";
    for link in &inputs.profiles {
        let name = &link.config.name;
        let mut screen = Screen::default();
        let mut fingerprints = Vec::new();
        for &seed in &seeds {
            let mut sleep_prefix = None;
            for case in CASES {
                let trial = Trial::new(source, seed, case)?;
                let fixed = object([
                    ("profile", Json::string(name)),
                    ("link_profile_sha256", Json::string(&link.sha256)),
                    ("fixture", trial.fixed.clone()),
                ]);
                let input = digest(&Json::Array(vec![settings.clone(), fixed.clone()]))?;
                let key = object([
                    ("build_sha256", build.clone()),
                    ("input_sha256", input.clone()),
                    ("fixed", fixed),
                ]);
                let path = dir.map(|dir| dir.join(format!("{case}-{name}-{seed}.json")));
                let row =
                    sensitivity::checkpoint("absence", path.as_deref(), &settings, key, || {
                        report::pair(&trial, &link.config, seed)
                    })
                    .map_err(|e| format!("absence {case}/{name}/{seed}: {e}"))?;
                let result = field(&row, "result")?;
                let prefix = field(field(result, "a")?, "local_prefix_sha256")?;
                if case == PRIMARY {
                    sleep_prefix = Some(prefix.clone());
                } else if case == LOSS && sleep_prefix.as_ref() != Some(prefix) {
                    return Err(format!(
                        "{name}/{seed}: ordinary sleep and loss observations diverged before return"
                    )
                    .into());
                }
                screen.add(result, case)?;
                fingerprints.push(Json::Array(vec![input, digest(result)?]));
                if output.is_some() {
                    runs.push(row);
                }
            }
        }
        let status = screen.verdict(seeds == DEFAULT_PR_SMOKE_SEEDS);
        if status == "inconclusive" || verdict == "proceed" {
            verdict = status;
        }
        let hash = digest(&Json::Array(fingerprints))?;
        println!(
            "{name}: {status}; ordinary sleep {} -> {} maintenance B, {} regressed pairs; {}",
            screen.ordinary,
            screen.reference,
            screen.regressions,
            hash.as_str().expect("SHA-256")
        );
        summaries.insert(
            name.clone(),
            object([
                ("a_ordinary_sleep_bytes", Json::uint(screen.ordinary)),
                (
                    "diagnostic_ordinary_sleep_bytes",
                    Json::uint(screen.reference),
                ),
                (
                    "maintenance_reduction_percent",
                    Json::opt_float(
                        (screen.ordinary != 0).then(|| {
                            100.0 * (1.0 - screen.reference as f64 / screen.ordinary as f64)
                        }),
                    ),
                ),
                (
                    "pairs_with_protection_regressions",
                    count(screen.regressions),
                ),
                ("evidence_sha256", hash),
                ("verdict", Json::string(status)),
            ]),
        );
    }
    println!("Timing-only opportunity for B-E: {verdict} (diagnostic, not an adoption decision)");
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("absence_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("observation_parity", Json::Bool(true)),
            (
                "seeds",
                Json::Array(seeds.into_iter().map(Json::uint).collect()),
            ),
            ("settings", settings),
            ("profiles", Json::Object(summaries)),
            ("timing_opportunity", Json::string(verdict)),
            ("runs", Json::Array(runs)),
        ]);
        crate::evidence::save(path, &report.to_canonical_compact()?)?;
    }
    Ok(())
}
