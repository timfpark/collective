//! Multi-scenario, multi-profile ADR 0008 suite report aggregation, provenance
//! digesting, duplicate-seed trace repeatability checks, and zero-tolerance
//! safety-invariant JSON serialization.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::config::sha256_hex;
use crate::json::{JsonError, JsonValue};

use super::{SCORECARD_SCHEMA_VERSION, SIMULATOR_VERSION, ScorecardReport, SeedRunResult};

/// Duplicate same-seed trace-fingerprint repeatability result for a single seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedDuplicateTraceCheck {
    pub seed: u64,
    pub passed: bool,
    pub first_fingerprint: String,
    pub second_fingerprint: String,
}

/// Complete per-seed duplicate same-seed trace-fingerprint repeatability check
/// for one `(scenario, profile)` run (ADRs 0005, 0008).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DuplicateSeedTraceCheck {
    pub all_passed: bool,
    pub per_seed: Vec<SeedDuplicateTraceCheck>,
}

impl DuplicateSeedTraceCheck {
    /// Assemble a complete per-seed duplicate-check record.
    #[must_use]
    pub fn from_per_seed(per_seed: Vec<SeedDuplicateTraceCheck>) -> Self {
        let all_passed = !per_seed.is_empty() && per_seed.iter().all(|c| c.passed);
        Self {
            all_passed,
            per_seed,
        }
    }

    #[must_use]
    pub fn passed_count(&self) -> usize {
        self.per_seed.iter().filter(|c| c.passed).count()
    }

    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut per_seed_map = BTreeMap::new();
        for check in &self.per_seed {
            per_seed_map.insert(check.seed.to_string(), JsonValue::Bool(check.passed));
        }
        let mut obj = BTreeMap::new();
        obj.insert("all_passed".to_owned(), JsonValue::Bool(self.all_passed));
        obj.insert("per_seed".to_owned(), JsonValue::Object(per_seed_map));
        JsonValue::Object(obj)
    }
}

/// Compute a deterministic aggregate SHA-256 hex digest over a canonical
/// `BTreeMap<name, sha256>`.
///
/// When the map contains exactly one entry, returns that entry's exact raw
/// file SHA-256 so single-manifest provenance matches the file digest verbatim.
/// When multiple entries exist, hashes sorted `"{name}:{sha256}\n"` lines.
#[must_use]
pub fn aggregate_provenance_sha256(entries: &BTreeMap<String, String>) -> String {
    if entries.len() == 1 {
        return entries
            .values()
            .next()
            .expect("single entry exists")
            .clone();
    }
    let mut payload = String::new();
    for (name, digest) in entries {
        let _ = writeln!(payload, "{name}:{digest}");
    }
    sha256_hex(payload.as_bytes())
}

/// Provenance tuple binding a multi-scenario, multi-profile suite run
/// (e.g., `collective-sim-cli smoke`) to its exact inputs (ADR 0008).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SuiteProvenance {
    pub simulator_version: String,
    pub suite: String,
    pub scenario_manifest_sha256: String,
    pub link_profile_sha256: String,
    pub scenario_manifests_sha256: BTreeMap<String, String>,
    pub link_profiles_sha256: BTreeMap<String, String>,
    pub seed_set_id: String,
    pub seeds: Vec<u64>,
}

/// One `(scenario, profile)` execution entry inside a [`SuiteScorecardReport`].
#[derive(Clone, Debug, PartialEq)]
pub struct SuiteProfileEntry {
    pub report: ScorecardReport,
    pub duplicate_seed_trace_check: DuplicateSeedTraceCheck,
}

impl SuiteProfileEntry {
    #[must_use]
    pub const fn all_safety_invariants_passed(&self) -> bool {
        self.report.all_safety_invariants_passed && self.duplicate_seed_trace_check.all_passed
    }
}

/// Combined canonical ADR 0008 scorecard report spanning selected scenarios
/// across `direct` and `tor`, plus a separate `dual` profile for Full ADR and
/// Holdout. Provenance includes both per-file and aggregate input hashes.
#[derive(Clone, Debug, PartialEq)]
pub struct SuiteScorecardReport {
    pub provenance: SuiteProvenance,
    pub scenarios: BTreeMap<String, BTreeMap<String, SuiteProfileEntry>>,
    pub all_safety_invariants_passed: bool,
}

impl SuiteScorecardReport {
    /// Assemble a combined suite report from per-`(scenario, profile)` runs.
    #[must_use]
    pub fn new(
        suite: impl Into<String>,
        seed_set_id: impl Into<String>,
        seeds: Vec<u64>,
        scenario_manifests_sha256: BTreeMap<String, String>,
        link_profiles_sha256: BTreeMap<String, String>,
        scenarios: BTreeMap<String, BTreeMap<String, SuiteProfileEntry>>,
    ) -> Self {
        let scenario_manifest_sha256 = aggregate_provenance_sha256(&scenario_manifests_sha256);
        let link_profile_sha256 = aggregate_provenance_sha256(&link_profiles_sha256);
        let all_safety_invariants_passed = scenarios.values().all(|profiles| {
            profiles
                .values()
                .all(SuiteProfileEntry::all_safety_invariants_passed)
        });
        Self {
            provenance: SuiteProvenance {
                simulator_version: SIMULATOR_VERSION.to_owned(),
                suite: suite.into(),
                scenario_manifest_sha256,
                link_profile_sha256,
                scenario_manifests_sha256,
                link_profiles_sha256,
                seed_set_id: seed_set_id.into(),
                seeds,
            },
            scenarios,
            all_safety_invariants_passed,
        }
    }

    /// Build the ADR 0008 canonical sorted-key [`JsonValue`] tree.
    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut scenario_hashes = BTreeMap::new();
        for (name, sha) in &self.provenance.scenario_manifests_sha256 {
            scenario_hashes.insert(name.clone(), JsonValue::string(sha));
        }
        let mut profile_hashes = BTreeMap::new();
        for (name, sha) in &self.provenance.link_profiles_sha256 {
            profile_hashes.insert(name.clone(), JsonValue::string(sha));
        }

        let mut provenance = BTreeMap::new();
        provenance.insert(
            "link_profile_sha256".to_owned(),
            JsonValue::string(&self.provenance.link_profile_sha256),
        );
        provenance.insert(
            "link_profiles_sha256".to_owned(),
            JsonValue::Object(profile_hashes),
        );
        provenance.insert(
            "scenario_manifest_sha256".to_owned(),
            JsonValue::string(&self.provenance.scenario_manifest_sha256),
        );
        provenance.insert(
            "scenario_manifests_sha256".to_owned(),
            JsonValue::Object(scenario_hashes),
        );
        provenance.insert(
            "seed_set_id".to_owned(),
            JsonValue::string(&self.provenance.seed_set_id),
        );
        provenance.insert(
            "seeds".to_owned(),
            JsonValue::Array(
                self.provenance
                    .seeds
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        provenance.insert(
            "simulator_version".to_owned(),
            JsonValue::string(&self.provenance.simulator_version),
        );
        provenance.insert(
            "suite".to_owned(),
            JsonValue::string(&self.provenance.suite),
        );

        let mut scenarios_json = BTreeMap::new();
        for (scenario_name, profiles) in &self.scenarios {
            let mut profile_map = BTreeMap::new();
            for (profile_name, entry) in profiles {
                profile_map.insert(
                    profile_name.clone(),
                    entry
                        .report
                        .profile_entry_to_json(Some(&entry.duplicate_seed_trace_check)),
                );
            }
            scenarios_json.insert(scenario_name.clone(), JsonValue::Object(profile_map));
        }

        let mut root = BTreeMap::new();
        root.insert(
            "non_simulated_refs".to_owned(),
            JsonValue::Array(Vec::new()),
        );
        root.insert("provenance".to_owned(), JsonValue::Object(provenance));
        root.insert("scenarios".to_owned(), JsonValue::Object(scenarios_json));
        root.insert(
            "schema_version".to_owned(),
            JsonValue::uint(SCORECARD_SCHEMA_VERSION),
        );

        JsonValue::Object(root)
    }

    /// Serialize this suite report to canonical sorted-key UTF-8 JSON.
    pub fn to_canonical_json(&self) -> Result<String, JsonError> {
        self.to_json().to_canonical_pretty()
    }
}

pub(super) fn build_safety_invariants_json(
    seed_results: &[SeedRunResult],
    duplicate_seed_check: Option<&DuplicateSeedTraceCheck>,
) -> JsonValue {
    let summarize_counter = |values: Vec<u64>| -> JsonValue {
        let total: u64 = values.iter().copied().fold(0u64, u64::saturating_add);
        let max = values.iter().copied().max().unwrap_or(0);
        let mut obj = BTreeMap::new();
        obj.insert("max".to_owned(), JsonValue::uint(max));
        obj.insert(
            "per_seed".to_owned(),
            JsonValue::Array(values.into_iter().map(JsonValue::uint).collect()),
        );
        obj.insert("total".to_owned(), JsonValue::uint(total));
        JsonValue::Object(obj)
    };

    let all_passed = seed_results.iter().all(|r| r.safety.all_passed())
        && duplicate_seed_check.is_none_or(|c| c.all_passed);
    let mut obj = BTreeMap::new();
    obj.insert("all_passed".to_owned(), JsonValue::Bool(all_passed));
    obj.insert(
        "corrupt_accepted_count".to_owned(),
        summarize_counter(
            seed_results
                .iter()
                .map(|r| r.safety.corrupt_accepted_count)
                .collect(),
        ),
    );
    if let Some(check) = duplicate_seed_check {
        obj.insert("duplicate_seed_trace_check".to_owned(), check.to_json());
    }
    obj.insert(
        "max_honest_durable_bytes_per_seed".to_owned(),
        JsonValue::Array(
            seed_results
                .iter()
                .map(|r| JsonValue::uint(r.safety.max_honest_durable_bytes))
                .collect(),
        ),
    );
    obj.insert(
        "pinned_eviction_count".to_owned(),
        summarize_counter(
            seed_results
                .iter()
                .map(|r| r.safety.pinned_eviction_count)
                .collect(),
        ),
    );
    obj.insert(
        "storage_budget_violations".to_owned(),
        summarize_counter(
            seed_results
                .iter()
                .map(|r| r.safety.storage_budget_violations)
                .collect(),
        ),
    );
    JsonValue::Object(obj)
}
