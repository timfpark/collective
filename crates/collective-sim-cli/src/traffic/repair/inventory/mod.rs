//! HE-19: screen actual whole-DAG inventory traffic before trying any
//! replacement. No scorecard input, Holdout seeds or live connections.

mod batch;
mod comparison;
mod cpu;
mod fixture;
mod report;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::Path;

use super::report::count;
use super::sensitivity::{Error, digest};
use super::{SCENARIO, breakdown, development_inputs, replay_trial};
use crate::compare::{DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED};
use crate::config::{LoadedLinkProfile, LoadedScenario, sha256_hex};
use crate::evidence;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::scorecard::SIMULATOR_VERSION;
use crate::suite::{DEFAULT_FULL_ADR_SEEDS as SEEDS, DEFAULT_PR_SMOKE_SEEDS};
pub(super) use batch::Answer;
pub(crate) use fixture::Catalog;
use fixture::{CASES, Fixture, HOSTS, MATCHED};
use report::{Phase, Row};

fn observe(
    source: &LoadedScenario,
    link: &LoadedLinkProfile,
    seed: u64,
    roots: usize,
    case: &str,
    exact: bool,
) -> Result<Row, Error> {
    let mut trial = Fixture::new(source, &link.config.name, seed, roots, case)?;
    trial.catalog.exact = exact;
    trial.manifest.validate_against_profile(&link.config)?;
    let run = replay_trial(
        &trial.manifest,
        &link.config,
        seed,
        trial.isolation,
        None,
        None,
        Some(&trial.catalog),
    )?;
    Row::measure(&trial, &run)
}

fn screen(
    roots: usize,
    case: &str,
    profile: &str,
    rows: &[Row],
) -> Result<(&'static str, Json), Error> {
    let complete = rows.iter().map(|r| r.seed).eq(SEEDS);
    let eligible = roots == MATCHED && complete && rows.iter().all(|r| r.eligible);
    let (verdict, shares) = breakdown::inventory_screen(
        &format!("he-19-{roots}-{case}"),
        profile,
        rows.iter().map(|r| r.phases[1].screen()),
        eligible,
    )?;
    let verdict = if roots == MATCHED { verdict } else { "tiny" };
    Ok((
        verdict,
        object([
            ("eligible", Json::Bool(eligible)),
            ("verdict", Json::string(verdict)),
            ("shares", shares),
        ]),
    ))
}

fn collect(
    source: &LoadedScenario,
    link: &LoadedLinkProfile,
    roots: usize,
    case: &str,
    exact: bool,
    errors: &mut BTreeMap<String, Json>,
) -> Vec<Row> {
    let name = if exact { "exact" } else { "a" };
    let key = format!("{name}/{roots}/{case}/{}", link.config.name);
    let mut rows = Vec::new();
    for seed in SEEDS {
        match observe(source, link, seed, roots, case, exact) {
            Ok(row) => rows.push(row),
            Err(e) => {
                eprintln!("{key}/{seed}: {e}");
                errors.insert(format!("{key}/{seed}"), Json::string(e.to_string()));
            }
        }
    }
    let mut cpu = [Some([0u64; 2]); HOSTS];
    for row in &rows {
        for (total, sample) in cpu.iter_mut().zip(&row.cpu) {
            *total = total.zip(*sample).map(|(a, b)| [a[0] + b[0], a[1] + b[1]]);
        }
    }
    let cpu = Json::Array(
        cpu.into_iter()
            .map(|t| t.map_or(Json::Null, |pair| Json::Array(pair.map(Json::uint).into())))
            .collect(),
    );
    println!(
        "{key}: {} valid; CPU us [background, responder] by slot: {}",
        rows.iter().filter(|r| r.eligible).count(),
        cpu.to_canonical_compact().expect("integer counters")
    );
    rows
}

fn summary(rows: Vec<Row>) -> Json {
    let mut totals = [Phase::default(), Phase::default()];
    for row in &rows {
        for (cost, phase) in totals.iter_mut().zip(&row.phases) {
            cost.add(phase);
        }
    }
    object([
        (
            "complete",
            Json::Bool(rows.iter().map(|r| r.seed).eq(SEEDS)),
        ),
        ("initial", totals[0].json()),
        ("steady", totals[1].json()),
        (
            "runs",
            Json::Array(rows.into_iter().map(|row| row.details).collect()),
        ),
    ])
}

fn verdict(qualifying: &[Json], no_go: bool) -> &'static str {
    if !qualifying.is_empty() {
        "proceed"
    } else if no_go {
        "no-go"
    } else {
        "inconclusive"
    }
}

pub(crate) fn execute(output: Option<&Path>) -> Result<(), Error> {
    if let Some(path) = output
        && path.try_exists()?
    {
        return Err(format!("output '{}' already exists", path.display()).into());
    }
    let inputs = development_inputs(&DEFAULT_PR_SMOKE_SEEDS)?;
    let source = &inputs.scenarios[SCENARIO];
    if !inputs
        .profiles
        .iter()
        .map(|p| p.config.name.as_str())
        .eq(["direct", "tor", "dual"])
    {
        return Err("missing calibrated inventory profile".into());
    }
    let plan = object([
        ("source_sha256", Json::string(&source.sha256)),
        (
            "fixture_sha256",
            Json::string(sha256_hex(include_bytes!("fixture.rs"))),
        ),
        (
            "profiles_sha256",
            Json::Object(
                inputs
                    .profiles
                    .iter()
                    .map(|p| (p.config.name.clone(), Json::string(&p.sha256)))
                    .collect(),
            ),
        ),
        ("seeds", Json::Array(SEEDS.map(Json::uint).into())),
        ("regimes", Json::Array(CASES.map(Json::string).into())),
        ("roots", Json::Array([1, MATCHED].map(count).into())),
        ("objects_per_root", Json::uint(15)),
        ("hosts", count(HOSTS)),
        ("k_target", Json::uint(3)),
        ("initial_ns", Json::uint(fixture::WARM)),
        ("steady_ns", Json::uint(fixture::STEADY)),
        ("screen", Json::string("he-06/inventory_wire")),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        ("resamples", count(DEFAULT_BOOTSTRAP_RESAMPLES)),
        (
            "batch_sha256",
            Json::string(sha256_hex(include_bytes!("batch.rs"))),
        ),
        ("max_batch", count(batch::WIDTH)),
        (
            "minimum_control_reduction_percent",
            Json::uint128(comparison::REDUCTION),
        ),
    ]);
    let mut controls = Vec::new();
    let mut qualifying = Vec::new();
    let mut no_go = true;
    let mut errors = BTreeMap::new();
    for roots in [1, MATCHED] {
        for case in CASES {
            for link in &inputs.profiles {
                let profile = &link.config.name;
                let rows = collect(source, link, roots, case, false, &mut errors);
                let (verdict, evidence) = screen(roots, case, profile, &rows)?;
                if roots == MATCHED {
                    no_go &= verdict == "no-go";
                    if verdict == "proceed" {
                        qualifying.push(Json::string(format!("{case}/{profile}")));
                    }
                }
                controls.push((roots, case, link, rows, evidence));
            }
        }
    }
    let verdict = verdict(&qualifying, no_go);
    println!(
        "HE-19: {verdict} ({} qualifying cells); development only",
        qualifying.len()
    );
    if !qualifying.is_empty() {
        println!(
            "Exact: one additional {} B challenge generator per host on this build",
            size_of::<collective_runtime::ChaCha20Rng>()
        );
    }
    let mut profiles = BTreeMap::<String, comparison::Profile>::new();
    let mut cells = BTreeMap::new();
    for (roots, case, link, a, evidence) in controls {
        let name = &link.config.name;
        let mut exact = Json::Null;
        let mut pairs = Json::Null;
        if !qualifying.is_empty() {
            let rows = collect(source, link, roots, case, true, &mut errors);
            let profile = profiles.entry(name.clone()).or_default();
            let comparison = if roots == MATCHED {
                &mut profile.matched
            } else {
                &mut profile.tiny
            };
            if a.len() == SEEDS.len() && rows.len() == SEEDS.len() {
                pairs = comparison.compare(&a, &rows)?;
            }
            exact = summary(rows);
        }
        cells.insert(
            format!("{roots}/{case}/{name}"),
            object([
                ("screen", evidence),
                ("a", summary(a)),
                ("exact", exact),
                ("pairs", pairs),
            ]),
        );
    }
    let incomplete = errors.len();
    let keep = if incomplete == 0
        && profiles.len() == 3
        && profiles.values().all(comparison::Profile::passes)
    {
        "exact"
    } else {
        "a"
    };
    for (name, profile) in &profiles {
        println!("{name}: {}", profile.json().to_canonical_compact()?);
    }
    println!("Development only: keep {keep}");
    if let Some(path) = output {
        let results = object([
            ("cells", Json::Object(cells)),
            ("errors", Json::Object(errors)),
            ("screen", Json::string(verdict)),
            ("qualifying", Json::Array(qualifying)),
            (
                "profiles",
                Json::Object(
                    profiles
                        .into_iter()
                        .map(|(name, p)| (name, p.json()))
                        .collect(),
                ),
            ),
            ("keep", Json::string(keep)),
        ]);
        let json = object([
            ("kind", Json::string("inventory_experiment")),
            ("schema_version", Json::uint(1)),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("revision", Json::string(evidence::code_revision(false)?)),
            ("plan_sha256", digest(&plan)?),
            ("plan", plan),
            ("results_sha256", digest(&results)?),
            ("results", results),
        ]);
        evidence::publish(path, &json.to_canonical_compact()?, "he-19")?;
    }
    if incomplete != 0 {
        return Err(format!("incomplete inventory evidence: {incomplete} errors").into());
    }
    Ok(())
}
