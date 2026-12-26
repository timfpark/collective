//! Multi-scenario, multi-profile ADR 0008 suite orchestration (`smoke`, `full`,
//! and `holdout`) with repeatable `--scenario` filtering, `--extra-seeds`
//! holdout injection, holdout isolation guards, and deterministic bounded
//! worker-thread parallelism (`--jobs`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::ops::RangeInclusive;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::config::{LoadedLinkProfile, LoadedScenario};
use crate::runner::{RunError, run_single_seed};
use crate::scorecard::{
    DuplicateSeedTraceCheck, SIMULATOR_VERSION, ScorecardProvenance, ScorecardReport,
    SeedDuplicateTraceCheck, SuiteProfileEntry, SuiteScorecardReport,
};

/// Reserved ADR 0008 PR smoke tuning seed range (`1000..=1099`).
pub const PR_SMOKE_RESERVED_SEED_RANGE: RangeInclusive<u64> = 1_000..=1_099;

/// Reserved ADR 0008 Full ADR tuning seed range (`10000..=10999`).
pub const FULL_ADR_RESERVED_SEED_RANGE: RangeInclusive<u64> = 10_000..=10_999;

/// Default ADR 0008 Stage 1/2 PR smoke paired seeds (`n = 5`).
pub const DEFAULT_PR_SMOKE_SEEDS: [u64; 5] = [1000, 1001, 1002, 1003, 1004];

/// Default ADR 0008 PR smoke seed set provenance label.
pub const DEFAULT_PR_SMOKE_SEED_SET_ID: &str = "pr-smoke-v1";

/// Default ADR 0008 Full ADR paired seeds (`10000..=10019`, `n = 20`).
pub const DEFAULT_FULL_ADR_SEEDS: [u64; 20] = [
    10000, 10001, 10002, 10003, 10004, 10005, 10006, 10007, 10008, 10009, 10010, 10011, 10012,
    10013, 10014, 10015, 10016, 10017, 10018, 10019,
];

/// Default ADR 0008 Full ADR seed set provenance label.
pub const DEFAULT_FULL_ADR_SEED_SET_ID: &str = "full-adr-v1";

/// Default ADR 0008 Holdout paired seeds (`90000..=90019`, `n = 20`).
pub const DEFAULT_HOLDOUT_SEEDS: [u64; 20] = [
    90000, 90001, 90002, 90003, 90004, 90005, 90006, 90007, 90008, 90009, 90010, 90011, 90012,
    90013, 90014, 90015, 90016, 90017, 90018, 90019,
];

/// Default ADR 0008 Holdout seed set provenance label.
pub const DEFAULT_HOLDOUT_SEED_SET_ID: &str = "holdout-v1";

const SMOKE_PROFILES: [&str; 2] = ["direct", "tor"];
const FULL_AND_HOLDOUT_PROFILES: [&str; 3] = ["direct", "tor", "dual"];

/// ADR 0008 scenario evaluation tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SuiteTier {
    Smoke,
    Full,
    Holdout,
}

impl SuiteTier {
    #[must_use]
    pub const fn suite_name(self) -> &'static str {
        match self {
            Self::Smoke => "pr_smoke",
            Self::Full => "full_adr",
            Self::Holdout => "holdout",
        }
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Smoke => "smoke",
            Self::Full => "full",
            Self::Holdout => "holdout",
        }
    }

    #[must_use]
    pub const fn default_seed_set_id(self) -> &'static str {
        match self {
            Self::Smoke => DEFAULT_PR_SMOKE_SEED_SET_ID,
            Self::Full => DEFAULT_FULL_ADR_SEED_SET_ID,
            Self::Holdout => DEFAULT_HOLDOUT_SEED_SET_ID,
        }
    }

    #[must_use]
    pub const fn default_seeds(self) -> &'static [u64] {
        match self {
            Self::Smoke => &DEFAULT_PR_SMOKE_SEEDS,
            Self::Full => &DEFAULT_FULL_ADR_SEEDS,
            Self::Holdout => &DEFAULT_HOLDOUT_SEEDS,
        }
    }

    #[must_use]
    pub const fn required_profiles(self) -> &'static [&'static str] {
        match self {
            Self::Smoke => &SMOKE_PROFILES,
            Self::Full | Self::Holdout => &FULL_AND_HOLDOUT_PROFILES,
        }
    }

    #[must_use]
    pub const fn allows_holdout(self) -> bool {
        matches!(self, Self::Holdout)
    }
}

/// Execution options shared by `smoke`, `full`, and `holdout` suite runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SuiteRunOptions<'a> {
    pub scenarios_dir: &'a Path,
    pub profiles_dir: &'a Path,
    pub scenario_filter: &'a [String],
    pub seeds_override: Option<&'a [u64]>,
    pub extra_seeds: Option<&'a [u64]>,
    pub seed_set_id_override: Option<&'a str>,
    pub jobs: usize,
}

/// Execute `task_count` independent pure tasks with bounded worker-thread
/// parallelism (`jobs >= 1`), returning results in exact canonical `0..task_count`
/// index order.
pub(crate) fn run_parallel_tasks<T, F>(
    task_count: usize,
    jobs: usize,
    run_task: F,
) -> Result<Vec<T>, RunError>
where
    T: Send,
    F: Fn(usize) -> Result<T, RunError> + Sync,
{
    if jobs == 0 {
        return Err(RunError::new("--jobs must be >= 1"));
    }
    if task_count == 0 {
        return Ok(Vec::new());
    }
    if jobs == 1 || task_count == 1 {
        let mut results = Vec::with_capacity(task_count);
        for idx in 0..task_count {
            results.push(run_task(idx)?);
        }
        return Ok(results);
    }

    let worker_count = jobs.min(task_count);
    let next_idx = AtomicUsize::new(0);
    let has_error = AtomicBool::new(false);
    let slots: Vec<Mutex<Option<Result<T, RunError>>>> =
        (0..task_count).map(|_| Mutex::new(None)).collect();

    std::thread::scope(|scope| {
        let run_task_ref = &run_task;
        let next_idx_ref = &next_idx;
        let has_error_ref = &has_error;
        let slots_ref = &slots;
        for _ in 0..worker_count {
            scope.spawn(move || {
                loop {
                    if has_error_ref.load(Ordering::Relaxed) {
                        break;
                    }
                    let idx = next_idx_ref.fetch_add(1, Ordering::Relaxed);
                    if idx >= task_count {
                        break;
                    }
                    let outcome = run_task_ref(idx);
                    if outcome.is_err() {
                        has_error_ref.store(true, Ordering::Relaxed);
                    }
                    *slots_ref[idx]
                        .lock()
                        .expect("parallel task slot lock poisoned") = Some(outcome);
                }
            });
        }
    });

    let mut ordered = Vec::with_capacity(task_count);
    for slot in slots {
        ordered.push(slot.into_inner().expect("parallel task slot lock poisoned"));
    }
    for outcome in &ordered {
        if let Some(Err(err)) = outcome {
            return Err(err.clone());
        }
    }

    let mut results = Vec::with_capacity(task_count);
    for (idx, outcome) in ordered.into_iter().enumerate() {
        let value = outcome.ok_or_else(|| {
            RunError::new(format!(
                "internal error: parallel worker exited without completing task {idx}"
            ))
        })??;
        results.push(value);
    }
    Ok(results)
}

/// Append CI-injected `extra_seeds` onto `base_seeds` while preserving order
/// and deduplicating any seeds already present.
#[must_use]
pub fn append_extra_seeds(base_seeds: &[u64], extra_seeds: &[u64]) -> Vec<u64> {
    let mut combined = Vec::with_capacity(base_seeds.len().saturating_add(extra_seeds.len()));
    let mut seen = BTreeSet::new();
    for &seed in base_seeds {
        if seen.insert(seed) {
            combined.push(seed);
        }
    }
    for &seed in extra_seeds {
        if seen.insert(seed) {
            combined.push(seed);
        }
    }
    combined
}

/// Validate that every resolved holdout seed is disjoint from ADR 0008's
/// reserved PR smoke (`1000..=1099`) and Full ADR (`10000..=10999`) tuning
/// seed ranges while permitting both `90000..=99999` and genuinely unseen
/// CI-drawn seeds outside those reserved tuning ranges.
pub fn validate_holdout_seeds(seeds: &[u64]) -> Result<(), RunError> {
    let mut smoke_overlap = Vec::new();
    let mut full_overlap = Vec::new();
    for &seed in seeds {
        if PR_SMOKE_RESERVED_SEED_RANGE.contains(&seed) {
            smoke_overlap.push(seed);
        } else if FULL_ADR_RESERVED_SEED_RANGE.contains(&seed) {
            full_overlap.push(seed);
        }
    }
    if !smoke_overlap.is_empty() || !full_overlap.is_empty() {
        let mut details = Vec::new();
        if !smoke_overlap.is_empty() {
            details.push(format!(
                "PR smoke tuning range {}..={} (seeds {smoke_overlap:?})",
                PR_SMOKE_RESERVED_SEED_RANGE.start(),
                PR_SMOKE_RESERVED_SEED_RANGE.end(),
            ));
        }
        if !full_overlap.is_empty() {
            details.push(format!(
                "Full ADR tuning range {}..={} (seeds {full_overlap:?})",
                FULL_ADR_RESERVED_SEED_RANGE.start(),
                FULL_ADR_RESERVED_SEED_RANGE.end(),
            ));
        }
        return Err(RunError::new(format!(
            "holdout seeds must be disjoint from ADR 0008 tuning seed ranges; overlapping {}",
            details.join(" and ")
        )));
    }
    Ok(())
}

/// Discover and run PR smoke scenarios (`direct`, `tor`).
pub fn run_smoke_suite(options: &SuiteRunOptions<'_>) -> Result<SuiteScorecardReport, RunError> {
    run_suite(SuiteTier::Smoke, options)
}

/// Discover and run Full ADR scenarios (`direct`, `tor`, `dual`).
pub fn run_full_suite(options: &SuiteRunOptions<'_>) -> Result<SuiteScorecardReport, RunError> {
    run_suite(SuiteTier::Full, options)
}

/// Discover and run Holdout scenarios (`direct`, `tor`, `dual`) with optional
/// `--extra-seeds`.
pub fn run_holdout_suite(options: &SuiteRunOptions<'_>) -> Result<SuiteScorecardReport, RunError> {
    run_suite(SuiteTier::Holdout, options)
}

pub(crate) struct SuiteInputs {
    pub scenarios: BTreeMap<String, LoadedScenario>,
    pub profiles: Vec<LoadedLinkProfile>,
    pub seeds: Vec<u64>,
    pub seed_set_id: String,
}

/// `smoke` and `full` reject paths into holdout directories, including
/// symlinked directories and files, before opening manifests. They also
/// reject manifests declaring `suite: "holdout"`. Discovery validates all
/// `*.json` manifests before filtering by `name`; each requested name must
/// exist exactly once.
///
/// Unless `--seeds` overrides them, selected manifests must agree on the
/// ordered list or all omit it to use the tier defaults. `--seed-set-id`
/// overrides any declared labels, which otherwise must agree. Holdout appends
/// unseen `--extra-seeds` in order, then validates the combined list against
/// both reserved tuning ranges.
pub(crate) fn load_suite_inputs(
    tier: SuiteTier,
    options: &SuiteRunOptions<'_>,
    profile_names: &[&str],
) -> Result<SuiteInputs, RunError> {
    if options.jobs == 0 {
        return Err(RunError::new("--jobs must be >= 1"));
    }
    if options.extra_seeds.is_some() && tier != SuiteTier::Holdout {
        return Err(RunError::new(format!(
            "--extra-seeds is only supported for the 'holdout' suite (not '{}')",
            tier.label()
        )));
    }
    let protected_holdout = if tier.allows_holdout() {
        Vec::new()
    } else {
        let roots = protected_holdout_roots(options.scenarios_dir);
        ensure_dir_not_holdout(tier, options.scenarios_dir, &roots)?;
        roots
    };

    let scenario_paths = discover_json_files(options.scenarios_dir)?;
    if scenario_paths.is_empty() {
        return Err(RunError::new(format!(
            "no *.json {} scenario manifests found in '{}'",
            tier.label(),
            options.scenarios_dir.display()
        )));
    }

    let mut loaded_scenarios: BTreeMap<String, LoadedScenario> = BTreeMap::new();
    for path in scenario_paths {
        if !tier.allows_holdout() {
            ensure_manifest_not_holdout(tier, &path, &protected_holdout)?;
        }
        let loaded = LoadedScenario::from_path(&path).map_err(|err| RunError::new(err.message))?;
        if !tier.allows_holdout() && loaded.manifest.suite == "holdout" {
            return Err(RunError::new(format!(
                "refusing to load holdout scenario '{}' from '{}' in '{}' suite (ADR 0008 isolates holdout scenarios under 'holdout')",
                loaded.manifest.name,
                path.display(),
                tier.label()
            )));
        }
        let name = loaded.manifest.name.clone();
        if loaded_scenarios.insert(name.clone(), loaded).is_some() {
            return Err(RunError::new(format!(
                "duplicate {} scenario name '{name}' discovered in '{}'",
                tier.label(),
                options.scenarios_dir.display()
            )));
        }
    }

    if !options.scenario_filter.is_empty() {
        let mut requested = BTreeSet::new();
        for name in options.scenario_filter {
            if name.trim().is_empty() {
                return Err(RunError::new(
                    "--scenario requires a non-empty manifest name",
                ));
            }
            if !requested.insert(name.clone()) {
                return Err(RunError::new(format!(
                    "duplicate --scenario filter '{name}'"
                )));
            }
        }
        let missing: Vec<&str> = requested
            .iter()
            .filter(|name| !loaded_scenarios.contains_key(name.as_str()))
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            let available: Vec<&str> = loaded_scenarios.keys().map(String::as_str).collect();
            return Err(RunError::new(format!(
                "requested --scenario {:?} not found in '{}' (available scenarios: {:?})",
                missing,
                options.scenarios_dir.display(),
                available
            )));
        }
        loaded_scenarios.retain(|name, _| requested.contains(name));
    }

    let mut profiles: Vec<LoadedLinkProfile> = Vec::with_capacity(profile_names.len());
    for &expected_name in profile_names {
        let profile_path = options.profiles_dir.join(format!("{expected_name}.json"));
        let loaded = LoadedLinkProfile::from_path(&profile_path)
            .map_err(|err| RunError::new(err.message))?;
        if loaded.config.name != expected_name {
            return Err(RunError::new(format!(
                "expected link profile '{}' to declare name '{expected_name}', found '{}'",
                profile_path.display(),
                loaded.config.name
            )));
        }
        profiles.push(loaded);
    }

    for scenario in loaded_scenarios.values() {
        for profile in &profiles {
            scenario
                .manifest
                .validate_against_profile(&profile.config)
                .map_err(|err| {
                    RunError::new(format!(
                        "scenario '{}' / profile '{}' mismatch: {err}",
                        scenario.manifest.name, profile.config.name
                    ))
                })?;
        }
    }

    let base_seeds = resolve_suite_seeds(tier, &loaded_scenarios, options.seeds_override)?;
    let seeds = match options.extra_seeds {
        Some(extra) => append_extra_seeds(&base_seeds, extra),
        None => base_seeds,
    };
    if tier == SuiteTier::Holdout {
        validate_holdout_seeds(&seeds)?;
    }
    let seed_set_id =
        resolve_suite_seed_set_id(tier, &loaded_scenarios, options.seed_set_id_override)?;

    Ok(SuiteInputs {
        scenarios: loaded_scenarios,
        profiles,
        seeds,
        seed_set_id,
    })
}

/// Execute an ADR 0008 suite tier (`smoke`, `full`, or `holdout`) with full
/// per-seed duplicate-seed trace repeatability checks and deterministic
/// canonical result assembly across `--jobs 1` and `--jobs > 1`.
///
/// Only the first pass contributes samples. The replay must match its trace
/// fingerprint, dimension results, safety checks, and Stage 2 telemetry.
pub fn run_suite(
    tier: SuiteTier,
    options: &SuiteRunOptions<'_>,
) -> Result<SuiteScorecardReport, RunError> {
    let SuiteInputs {
        scenarios: loaded_scenarios,
        profiles,
        seeds,
        seed_set_id,
    } = load_suite_inputs(tier, options, tier.required_profiles())?;

    let mut scenario_manifests_sha256 = BTreeMap::new();
    for (name, loaded) in &loaded_scenarios {
        scenario_manifests_sha256.insert(name.clone(), loaded.sha256.clone());
    }

    let mut link_profiles_sha256 = BTreeMap::new();
    for profile in &profiles {
        link_profiles_sha256.insert(profile.config.name.clone(), profile.sha256.clone());
    }

    let ordered_scenarios: Vec<(&String, &LoadedScenario)> = loaded_scenarios.iter().collect();

    #[derive(Clone, Copy)]
    struct SeedTask {
        scenario_idx: usize,
        profile_idx: usize,
        seed: u64,
    }

    // Build flat canonical work queue: two independent passes per
    // (scenario, profile, seed) — pass 0 primary, pass 1 duplicate-seed
    // determinism check — so all runs can share the bounded worker pool.
    let mut tasks = Vec::with_capacity(
        ordered_scenarios
            .len()
            .saturating_mul(profiles.len())
            .saturating_mul(seeds.len())
            .saturating_mul(2),
    );
    for scenario_idx in 0..ordered_scenarios.len() {
        for profile_idx in 0..profiles.len() {
            for &seed in &seeds {
                tasks.push(SeedTask {
                    scenario_idx,
                    profile_idx,
                    seed,
                });
                tasks.push(SeedTask {
                    scenario_idx,
                    profile_idx,
                    seed,
                });
            }
        }
    }

    let raw_results = run_parallel_tasks(tasks.len(), options.jobs, |task_idx| {
        let task = tasks[task_idx];
        let scenario = ordered_scenarios[task.scenario_idx].1;
        let profile = &profiles[task.profile_idx];
        run_single_seed(&scenario.manifest, &profile.config, task.seed)
    })?;

    let mut result_iter = raw_results.into_iter();
    let mut suite_scenarios: BTreeMap<String, BTreeMap<String, SuiteProfileEntry>> =
        BTreeMap::new();

    for (scenario_name, scenario) in &ordered_scenarios {
        let mut profile_entries = BTreeMap::new();
        for profile in &profiles {
            let mut primary_results = Vec::with_capacity(seeds.len());
            let mut per_seed_checks = Vec::with_capacity(seeds.len());

            for &seed in &seeds {
                let first = result_iter
                    .next()
                    .expect("primary task result must match task schedule");
                let dup = result_iter
                    .next()
                    .expect("duplicate task result must match task schedule");
                debug_assert_eq!(first.seed, seed);
                debug_assert_eq!(dup.seed, seed);

                let dup_passed = dup.trace_fingerprint == first.trace_fingerprint
                    && dup.opening_speed_scheduled == first.opening_speed_scheduled
                    && dup.opening_speed == first.opening_speed
                    && dup.durability == first.durability
                    && dup.hosting_cost == first.hosting_cost
                    && dup.edit_cost == first.edit_cost
                    && dup.safety == first.safety
                    && dup.stage2 == first.stage2;
                per_seed_checks.push(SeedDuplicateTraceCheck {
                    seed: first.seed,
                    passed: dup_passed,
                    first_fingerprint: first.trace_fingerprint.clone(),
                    second_fingerprint: dup.trace_fingerprint,
                });
                primary_results.push(first);
            }

            let provenance = ScorecardProvenance {
                simulator_version: SIMULATOR_VERSION.to_owned(),
                suite: tier.suite_name().to_owned(),
                scenario_name: scenario.manifest.name.clone(),
                profile_name: profile.config.name.clone(),
                scenario_manifest_sha256: scenario.sha256.clone(),
                link_profile_sha256: profile.sha256.clone(),
                seed_set_id: seed_set_id.clone(),
                seeds: seeds.clone(),
            };
            let report = ScorecardReport::from_seed_results(provenance, primary_results);
            let duplicate_seed_trace_check =
                DuplicateSeedTraceCheck::from_per_seed(per_seed_checks);
            profile_entries.insert(
                profile.config.name.clone(),
                SuiteProfileEntry {
                    report,
                    duplicate_seed_trace_check,
                },
            );
        }
        suite_scenarios.insert((*scenario_name).clone(), profile_entries);
    }

    Ok(SuiteScorecardReport::new(
        tier.suite_name(),
        seed_set_id,
        seeds,
        scenario_manifests_sha256,
        link_profiles_sha256,
        suite_scenarios,
    ))
}

fn dir_path_targets_holdout(path: &Path) -> bool {
    path.components().any(|c| match c {
        Component::Normal(name) => name
            .to_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("holdout")),
        _ => false,
    })
}

fn file_path_targets_holdout(path: &Path) -> bool {
    path.parent().is_some_and(dir_path_targets_holdout)
}

fn protected_holdout_roots(scenarios_dir: &Path) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    if let Ok(canon) = fs::canonicalize(Path::new("scenarios/holdout")) {
        roots.push(canon);
    }
    if let Ok(canon_dir) = fs::canonicalize(scenarios_dir)
        && let Some(parent) = canon_dir.parent()
        && let Ok(sibling) = fs::canonicalize(parent.join("holdout"))
        && !roots.contains(&sibling)
    {
        roots.push(sibling);
    }
    roots
}

fn ensure_dir_not_holdout(
    tier: SuiteTier,
    dir: &Path,
    protected_roots: &[PathBuf],
) -> Result<(), RunError> {
    if dir_path_targets_holdout(dir) {
        return Err(RunError::new(format!(
            "refusing to load holdout directory '{}' in '{}' suite (ADR 0008 isolates holdout scenarios under 'holdout')",
            dir.display(),
            tier.label()
        )));
    }
    if let Ok(canonical) = fs::canonicalize(dir)
        && (dir_path_targets_holdout(&canonical)
            || protected_roots.iter().any(|r| canonical.starts_with(r)))
    {
        return Err(RunError::new(format!(
            "refusing to load holdout directory '{}' (resolves to '{}') in '{}' suite (ADR 0008 isolates holdout scenarios under 'holdout')",
            dir.display(),
            canonical.display(),
            tier.label()
        )));
    }
    Ok(())
}

fn ensure_manifest_not_holdout(
    tier: SuiteTier,
    path: &Path,
    protected_roots: &[PathBuf],
) -> Result<(), RunError> {
    if file_path_targets_holdout(path) {
        return Err(RunError::new(format!(
            "refusing to load holdout manifest '{}' in '{}' suite (ADR 0008 isolates holdout scenarios under 'holdout')",
            path.display(),
            tier.label()
        )));
    }
    let canonical = fs::canonicalize(path).map_err(|err| {
        RunError::new(format!(
            "failed to resolve scenario manifest path '{}': {err}",
            path.display()
        ))
    })?;
    if file_path_targets_holdout(&canonical)
        || protected_roots.iter().any(|r| canonical.starts_with(r))
    {
        return Err(RunError::new(format!(
            "refusing to load holdout manifest '{}' (resolves to '{}') in '{}' suite (ADR 0008 isolates holdout scenarios under 'holdout')",
            path.display(),
            canonical.display(),
            tier.label()
        )));
    }
    Ok(())
}

fn discover_json_files(dir: &Path) -> Result<Vec<PathBuf>, RunError> {
    let entries = fs::read_dir(dir).map_err(|err| {
        RunError::new(format!(
            "failed to read scenarios directory '{}': {err}",
            dir.display()
        ))
    })?;
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|err| {
            RunError::new(format!(
                "failed to iterate scenarios directory '{}': {err}",
                dir.display()
            ))
        })?;
        let path = entry.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("json") {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

fn resolve_suite_seeds(
    tier: SuiteTier,
    scenarios: &BTreeMap<String, LoadedScenario>,
    seeds_override: Option<&[u64]>,
) -> Result<Vec<u64>, RunError> {
    if let Some(explicit) = seeds_override {
        if explicit.is_empty() {
            return Err(RunError::new("--seeds must specify at least one seed"));
        }
        return Ok(explicit.to_vec());
    }

    let mut resolved: Option<Vec<u64>> = None;
    let mut saw_missing = false;
    for (name, loaded) in scenarios {
        match &loaded.manifest.seeds {
            Some(s) => {
                if saw_missing {
                    return Err(RunError::new(format!(
                        "{} scenario '{name}' declares seeds while another scenario omits them; align manifests or pass --seeds",
                        tier.label()
                    )));
                }
                if let Some(prev) = &resolved {
                    if prev != s {
                        return Err(RunError::new(format!(
                            "{} scenario '{name}' declares seeds {s:?}, disagreeing with {prev:?}; align manifests or pass --seeds",
                            tier.label()
                        )));
                    }
                } else {
                    resolved = Some(s.clone());
                }
            }
            None => {
                if resolved.is_some() {
                    return Err(RunError::new(format!(
                        "{} scenario '{name}' omits seeds while another scenario declares them; align manifests or pass --seeds",
                        tier.label()
                    )));
                }
                saw_missing = true;
            }
        }
    }

    Ok(resolved.unwrap_or_else(|| tier.default_seeds().to_vec()))
}

fn resolve_suite_seed_set_id(
    tier: SuiteTier,
    scenarios: &BTreeMap<String, LoadedScenario>,
    override_id: Option<&str>,
) -> Result<String, RunError> {
    if let Some(explicit) = override_id {
        return Ok(explicit.to_owned());
    }

    let mut resolved: Option<String> = None;
    for (name, loaded) in scenarios {
        if let Some(id) = &loaded.manifest.seed_set_id {
            if let Some(prev) = &resolved {
                if prev != id {
                    return Err(RunError::new(format!(
                        "{} scenario '{name}' declares seed_set_id '{id}', disagreeing with '{prev}'; align manifests or pass --seed-set-id",
                        tier.label()
                    )));
                }
            } else {
                resolved = Some(id.clone());
            }
        }
    }

    Ok(resolved.unwrap_or_else(|| tier.default_seed_set_id().to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_extra_seeds_preserves_order_and_deduplicates() {
        assert_eq!(
            append_extra_seeds(&[90000, 90001], &[90001, 95000, 90000, 95001]),
            vec![90000, 90001, 95000, 95001]
        );
        assert_eq!(
            append_extra_seeds(&[90000, 90001], &[95000]),
            vec![90000, 90001, 95000]
        );
    }

    #[test]
    fn suite_tier_defaults_match_adr_0008() {
        assert_eq!(SuiteTier::Smoke.suite_name(), "pr_smoke");
        assert_eq!(SuiteTier::Smoke.default_seed_set_id(), "pr-smoke-v1");
        assert_eq!(
            SuiteTier::Smoke.default_seeds(),
            &[1000, 1001, 1002, 1003, 1004]
        );
        assert_eq!(SuiteTier::Smoke.required_profiles(), &["direct", "tor"]);

        assert_eq!(SuiteTier::Full.suite_name(), "full_adr");
        assert_eq!(SuiteTier::Full.default_seed_set_id(), "full-adr-v1");
        assert_eq!(SuiteTier::Full.default_seeds().len(), 20);
        assert_eq!(SuiteTier::Full.default_seeds()[0], 10000);
        assert_eq!(SuiteTier::Full.default_seeds()[19], 10019);
        assert_eq!(
            SuiteTier::Full.required_profiles(),
            &["direct", "tor", "dual"]
        );

        assert_eq!(SuiteTier::Holdout.suite_name(), "holdout");
        assert_eq!(SuiteTier::Holdout.default_seed_set_id(), "holdout-v1");
        assert_eq!(SuiteTier::Holdout.default_seeds().len(), 20);
        assert_eq!(SuiteTier::Holdout.default_seeds()[0], 90000);
        assert_eq!(SuiteTier::Holdout.default_seeds()[19], 90019);
        assert_eq!(
            SuiteTier::Holdout.required_profiles(),
            &["direct", "tor", "dual"]
        );
    }

    #[test]
    fn parallel_task_pool_preserves_canonical_order_and_surfaces_errors() {
        let seq = run_parallel_tasks(12, 1, |i| Ok(i * 10 + 3)).expect("seq");
        let par = run_parallel_tasks(12, 4, |i| Ok(i * 10 + 3)).expect("par");
        assert_eq!(seq, par);

        assert!(run_parallel_tasks(4, 0, Ok).is_err());

        let err = run_parallel_tasks(10, 4, |i| {
            if i == 3 || i == 7 {
                Err(RunError::new(format!("boom-{i}")))
            } else {
                Ok(i)
            }
        })
        .expect_err("must surface failure");
        assert!(
            err.message == "boom-3" || err.message == "boom-7",
            "unexpected error: {err}"
        );
    }

    #[test]
    fn holdout_seed_validation_rejects_reserved_tuning_ranges_and_allows_unseen_seeds() {
        // Default holdout range + genuinely unseen CI seeds outside reserved ranges pass.
        assert!(
            validate_holdout_seeds(&[90000, 90019, 95000, 99999, 123456, 999, 1100, 9999, 11000])
                .is_ok()
        );

        // PR smoke reserved tuning range boundaries (1000..=1099).
        for seed in [1000, 1004, 1099] {
            let err = validate_holdout_seeds(&[90000, seed]).expect_err("must reject smoke seed");
            assert!(err.message.contains("PR smoke tuning range"));
            assert!(err.message.contains(&seed.to_string()));
        }

        // Full ADR reserved tuning range boundaries (10000..=10999).
        for seed in [10000, 10019, 10999] {
            let err = validate_holdout_seeds(&[90000, seed]).expect_err("must reject full seed");
            assert!(err.message.contains("Full ADR tuning range"));
            assert!(err.message.contains(&seed.to_string()));
        }

        // Combined overlap reports both reserved ranges.
        let err = validate_holdout_seeds(&[90000, 1000, 10000]).expect_err("must reject both");
        assert!(err.message.contains("PR smoke tuning range"));
        assert!(err.message.contains("Full ADR tuning range"));
    }

    #[test]
    fn holdout_path_guards_detect_directory_and_file_ancestors() {
        assert!(dir_path_targets_holdout(Path::new("scenarios/holdout")));
        assert!(dir_path_targets_holdout(Path::new("/tmp/x/holdout")));
        assert!(dir_path_targets_holdout(Path::new("/tmp/x/Holdout/nested")));
        assert!(!dir_path_targets_holdout(Path::new("scenarios/smoke")));
        assert!(!dir_path_targets_holdout(Path::new(
            "/tmp/holdout-test/smoke"
        )));

        assert!(file_path_targets_holdout(Path::new(
            "scenarios/holdout/a.json"
        )));
        assert!(file_path_targets_holdout(Path::new(
            "/tmp/x/holdout/sub/a.json"
        )));
        assert!(!file_path_targets_holdout(Path::new(
            "scenarios/smoke/a.json"
        )));
    }
}
