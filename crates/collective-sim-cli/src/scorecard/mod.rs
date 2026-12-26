//! ADR 0008 scorecard metrics (Dimension 1 Opening Speed, Dimension 2
//! Durability, Dimension 3 Hosting Cost, Dimension 4 Edit Cost),
//! zero-tolerance safety-invariant scorer, and canonical sorted-key JSON
//! serializer.
//!
//! All percentile indexing, censoring checks, and across-seed ordering use
//! exact integer arithmetic (`u64`/`u128` with 256-bit cross-multiplication)
//! so scores repeat bit-for-bit across CPUs and separate OS processes.
//!
//! Submodules:
//! - `summaries`: exact integer nearest-rank percentiles, unit conversions, and
//!   across-seed latency/ratio/duration/scalar summary types.
//! - `opening_speed`: Dimension 1 (Opening Speed) per-seed scoring and JSON
//!   serialization.
//! - `durability`: Dimension 2 (Durability) per-seed and multi-seed reporting.
//! - `hosting_cost`: Dimension 3 (Hosting Cost) per-seed, edition-retirement
//!   diagnostics, and multi-seed reporting.
//! - `edit_cost`: Dimension 4 (Edit Cost) per-seed and multi-seed reporting.
//! - `suite_report`: multi-scenario/multi-profile suite aggregation,
//!   provenance hashing, duplicate-seed trace checks, and safety-invariant JSON.
//! - `render`: human-readable terminal summary rendering and formatting helpers.

mod durability;
mod edit_cost;
mod hosting_cost;
mod opening_speed;
mod render;
mod suite_report;
mod summaries;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt;

use crate::json::{JsonError, JsonValue};
use crate::stage2::SeedStage2Telemetry;

use self::suite_report::build_safety_invariants_json;

// Re-export the full public scorecard facade from submodules; in a binary
// crate some public types/helpers are only referenced via struct fields or
// `#[cfg(test)]` suites.
#[allow(unused_imports)]
pub use self::durability::{DurabilityReport, RecoveryScope, SeedDurability};
#[allow(unused_imports)]
pub use self::edit_cost::{EditCostReport, EditOutcomeRecord, SeedEditCost};
#[allow(unused_imports)]
pub use self::hosting_cost::{
    EditionRetirementDiagnosticsReport, HostingCostReport, ProtocolStateMetricSummary,
    SeedEditionRetirementDiagnostics, SeedHostingCost, TrafficMetricSummary,
    TrafficWindowBreakdown,
};
pub use self::opening_speed::SeedOpeningSpeed;
#[allow(unused_imports)]
pub use self::suite_report::{
    DuplicateSeedTraceCheck, SeedDuplicateTraceCheck, SuiteProfileEntry, SuiteProvenance,
    SuiteScorecardReport, aggregate_provenance_sha256,
};
#[allow(unused_imports)]
pub use self::summaries::{
    DurationSecondsMetricSummary, LatencyMetricSummary, RatioMetricSummary, RatioPair,
    RatioPairU128, ScalarU64MetricSummary, WideRatioMetricSummary, bytes_to_decimal_gb,
    is_percentile_censored, nanos_to_days, nanos_to_ms, nanos_to_secs, nearest_rank_index,
    nearest_rank_u64,
};

/// Scorecard schema version (ADR 0008).
pub const SCORECARD_SCHEMA_VERSION: u64 = 1;

/// Simulator version recorded in scorecard provenance.
pub const SIMULATOR_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Exact nanoseconds per virtual second (`10^9`).
pub const NANOS_PER_SEC: u64 = 1_000_000_000;

/// Exact nanoseconds per virtual day (`86_400 * 10^9`).
pub const NANOS_PER_DAY: u64 = 86_400 * NANOS_PER_SEC;

/// Minimum steady-state measurement window duration for reporting
/// `traffic_gb_per_useful_gb_per_day` (`0.25` days = 6 virtual hours, ADR 0008).
pub const MIN_STEADY_STATE_WINDOW_NS: u64 = NANOS_PER_DAY / 4;

/// Decimal gigabyte divisor (`1 GB = 10^9 bytes`, ADR 0008).
pub const BYTES_PER_DECIMAL_GB: f64 = 1_000_000_000.0;

/// Pre-sharding Stage 2 unit label for `shards_changed_per_edit_*` counting
/// `|Objects(R2) \ Objects(R1)|` before ADR 0014 sharding activates (ADR 0008).
pub const PRE_SHARDING_OBJECTS_UNIT: &str = "objects_pre_sharding";

/// Error returned when a scenario's raw measurements violate an ADR 0008
/// scoring precondition (such as `pre_depart_bytes == 0` or `U_corpus == 0`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScorecardError {
    pub message: String,
}

impl ScorecardError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ScorecardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ScorecardError {}

/// Per-host durable storage snapshot for an honest host at scenario end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HonestHostStorageCheck {
    pub host_id: u64,
    pub durable_bytes: u64,
    pub durable_object_bytes: u64,
    pub durable_metadata_bytes: u64,
    pub live_bytes: u64,
    pub budget_bytes: u64,
    pub within_budget: bool,
    pub pinned_count: u64,
    pub pinned_evictions: u64,
}

/// Zero-tolerance ADR 0008 safety-invariant evaluation for one seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedSafetyInvariants {
    /// Tampered or malformed objects accepted by honest reads or honest stores.
    pub corrupt_accepted_count: u64,
    /// Number of honest hosts exceeding `durable_bytes <= budget` (or `live_bytes <= budget`).
    pub storage_budget_violations: u64,
    /// Number of user-pinned CIDs evicted or missing from honest stores.
    pub pinned_eviction_count: u64,
    /// Maximum durable storage bytes observed across honest hosts.
    pub max_honest_durable_bytes: u64,
    /// Per-host storage and pin check details (honest hosts only).
    pub honest_host_checks: Vec<HonestHostStorageCheck>,
}

impl SeedSafetyInvariants {
    /// Return `true` iff every zero-tolerance safety invariant holds (`== 0`).
    #[must_use]
    pub const fn all_passed(&self) -> bool {
        self.corrupt_accepted_count == 0
            && self.storage_budget_violations == 0
            && self.pinned_eviction_count == 0
    }
}

/// Complete deterministic outcome of running one seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedRunResult {
    pub seed: u64,
    pub trace_fingerprint: String,
    pub trace_events: u64,
    /// `true` iff the scenario manifest scheduled a reader workload, activating
    /// Dimension 1 (`opening_speed`) in canonical JSON output.
    pub opening_speed_scheduled: bool,
    pub opening_speed: SeedOpeningSpeed,
    pub durability: Option<SeedDurability>,
    pub hosting_cost: Option<SeedHostingCost>,
    pub edit_cost: Option<SeedEditCost>,
    pub safety: SeedSafetyInvariants,
    pub total_honest_tx_bytes: u64,
    pub total_honest_rx_bytes: u64,
    pub total_honest_requests_sent: u64,
    pub stage2: SeedStage2Telemetry,
}

/// Provenance tuple binding a scorecard run to its exact inputs (ADR 0008).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScorecardProvenance {
    pub simulator_version: String,
    pub suite: String,
    pub scenario_name: String,
    pub profile_name: String,
    pub scenario_manifest_sha256: String,
    pub link_profile_sha256: String,
    pub seed_set_id: String,
    pub seeds: Vec<u64>,
}

/// Aggregated multi-seed ADR 0008 scorecard report.
#[derive(Clone, Debug, PartialEq)]
pub struct ScorecardReport {
    pub provenance: ScorecardProvenance,
    pub seed_results: Vec<SeedRunResult>,
    pub opening_speed_active: bool,
    pub ttfp_p50_ms: LatencyMetricSummary,
    pub ttfp_p95_ms: LatencyMetricSummary,
    pub ttfp_p99_ms: LatencyMetricSummary,
    pub read_success_rate: RatioMetricSummary,
    pub read_bandwidth_amplification: RatioMetricSummary,
    pub local_hit_rate: RatioMetricSummary,
    pub durability: Option<DurabilityReport>,
    pub hosting_cost: Option<HostingCostReport>,
    pub edit_cost: Option<EditCostReport>,
    pub all_safety_invariants_passed: bool,
}

impl ScorecardReport {
    /// Aggregate per-seed results into a complete ADR 0008 scorecard report.
    #[must_use]
    pub fn from_seed_results(
        provenance: ScorecardProvenance,
        seed_results: Vec<SeedRunResult>,
    ) -> Self {
        let opening_speed_active =
            !seed_results.is_empty() && seed_results.iter().all(|r| r.opening_speed_scheduled);
        let ttfp_p50_ms = LatencyMetricSummary::from_per_seed(
            seed_results
                .iter()
                .map(|r| r.opening_speed.ttfp_p50_ns)
                .collect(),
            seed_results
                .iter()
                .map(|r| r.opening_speed.ttfp_p50_censored)
                .collect(),
        );
        let ttfp_p95_ms = LatencyMetricSummary::from_per_seed(
            seed_results
                .iter()
                .map(|r| r.opening_speed.ttfp_p95_ns)
                .collect(),
            seed_results
                .iter()
                .map(|r| r.opening_speed.ttfp_p95_censored)
                .collect(),
        );
        let ttfp_p99_ms = LatencyMetricSummary::from_per_seed(
            seed_results
                .iter()
                .map(|r| r.opening_speed.ttfp_p99_ns)
                .collect(),
            seed_results
                .iter()
                .map(|r| r.opening_speed.ttfp_p99_censored)
                .collect(),
        );

        let read_success_rate = RatioMetricSummary::higher_is_better(
            seed_results
                .iter()
                .map(|r| {
                    RatioPair::new(
                        r.opening_speed.verified_complete_reads,
                        r.opening_speed.eligible_read_attempts,
                    )
                })
                .collect(),
        );

        let read_bandwidth_amplification = RatioMetricSummary::lower_is_better(
            seed_results
                .iter()
                .map(|r| {
                    if r.opening_speed.completed_remote_reads == 0 {
                        RatioPair::new(r.opening_speed.total_honest_read_wire_bytes, 0)
                    } else {
                        RatioPair::new(
                            r.opening_speed.total_honest_read_wire_bytes,
                            r.opening_speed.verified_useful_read_bytes,
                        )
                    }
                })
                .collect(),
        );

        let local_hit_rate = RatioMetricSummary::higher_is_better(
            seed_results
                .iter()
                .map(|r| {
                    RatioPair::new(
                        r.opening_speed.local_only_reads,
                        r.opening_speed.verified_complete_reads,
                    )
                })
                .collect(),
        );

        let durability =
            if !seed_results.is_empty() && seed_results.iter().all(|r| r.durability.is_some()) {
                let per_seed: Vec<&SeedDurability> = seed_results
                    .iter()
                    .filter_map(|r| r.durability.as_ref())
                    .collect();
                Some(DurabilityReport::from_per_seed(&per_seed))
            } else {
                None
            };

        let hosting_cost =
            if !seed_results.is_empty() && seed_results.iter().all(|r| r.hosting_cost.is_some()) {
                let per_seed: Vec<&SeedHostingCost> = seed_results
                    .iter()
                    .filter_map(|r| r.hosting_cost.as_ref())
                    .collect();
                Some(HostingCostReport::from_per_seed(&per_seed))
            } else {
                None
            };

        let edit_cost =
            if !seed_results.is_empty() && seed_results.iter().all(|r| r.edit_cost.is_some()) {
                let per_seed: Vec<&SeedEditCost> = seed_results
                    .iter()
                    .filter_map(|r| r.edit_cost.as_ref())
                    .collect();
                Some(EditCostReport::from_per_seed(&per_seed))
            } else {
                None
            };

        let all_safety_invariants_passed = seed_results.iter().all(|r| r.safety.all_passed());

        Self {
            provenance,
            seed_results,
            opening_speed_active,
            ttfp_p50_ms,
            ttfp_p95_ms,
            ttfp_p99_ms,
            read_success_rate,
            read_bandwidth_amplification,
            local_hit_rate,
            durability,
            hosting_cost,
            edit_cost,
            all_safety_invariants_passed,
        }
    }

    /// Build the canonical per-`(scenario, profile)` JSON object shared by
    /// single-run and multi-profile suite reports.
    ///
    /// `scenarios[scenario][profile]` contains `dimensions`, `safety_invariants`,
    /// and `trace_fingerprints` keyed by decimal seed. Only suites supply the
    /// `duplicate_seed_trace_check`. All per-seed arrays follow `provenance.seeds`,
    /// not the lexicographic order of the fingerprint keys.
    ///
    /// Unscheduled dimensions have `status: "not_yet_active"`. Active metrics
    /// retain raw integers alongside nearest-rank `median`, `p25`, `p75`, and
    /// `worst`. Null samples and zero-denominator ratios rank worst, not zero;
    /// `unmeasurable` indicates an undefined median. Times use `per_seed_ns`
    /// and exact `*_ns` summaries alongside millisecond or second displays.
    #[must_use]
    pub fn profile_entry_to_json(
        &self,
        duplicate_seed_check: Option<&DuplicateSeedTraceCheck>,
    ) -> JsonValue {
        let mut trace_fingerprints = BTreeMap::new();
        for res in &self.seed_results {
            trace_fingerprints.insert(
                res.seed.to_string(),
                JsonValue::string(&res.trace_fingerprint),
            );
        }

        let not_yet_active = || {
            let mut m = BTreeMap::new();
            m.insert("status".to_owned(), JsonValue::string("not_yet_active"));
            JsonValue::Object(m)
        };

        let mut dimensions = BTreeMap::new();
        dimensions.insert("attack_survival".to_owned(), not_yet_active());
        dimensions.insert(
            "durability".to_owned(),
            self.durability
                .as_ref()
                .map_or_else(&not_yet_active, DurabilityReport::to_json),
        );
        dimensions.insert("ease_of_use".to_owned(), not_yet_active());
        dimensions.insert(
            "edit_cost".to_owned(),
            self.edit_cost
                .as_ref()
                .map_or_else(&not_yet_active, EditCostReport::to_json),
        );
        dimensions.insert("fairness".to_owned(), not_yet_active());
        dimensions.insert(
            "hosting_cost".to_owned(),
            self.hosting_cost
                .as_ref()
                .map_or_else(&not_yet_active, HostingCostReport::to_json),
        );
        dimensions.insert(
            "opening_speed".to_owned(),
            if self.opening_speed_active {
                opening_speed::opening_speed_dimension_to_json(self)
            } else {
                not_yet_active()
            },
        );
        dimensions.insert("privacy".to_owned(), not_yet_active());

        let safety_invariants =
            build_safety_invariants_json(&self.seed_results, duplicate_seed_check);

        let mut profile_entry = BTreeMap::new();
        profile_entry.insert("dimensions".to_owned(), JsonValue::Object(dimensions));
        profile_entry.insert("safety_invariants".to_owned(), safety_invariants);
        profile_entry.insert(
            "trace_fingerprints".to_owned(),
            JsonValue::Object(trace_fingerprints),
        );
        JsonValue::Object(profile_entry)
    }

    /// Build the ADR 0008 canonical [`JsonValue`] tree (all object keys sorted).
    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut provenance = BTreeMap::new();
        provenance.insert(
            "link_profile_sha256".to_owned(),
            JsonValue::string(&self.provenance.link_profile_sha256),
        );
        provenance.insert(
            "scenario_manifest_sha256".to_owned(),
            JsonValue::string(&self.provenance.scenario_manifest_sha256),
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

        let mut scenario_entry = BTreeMap::new();
        scenario_entry.insert(
            self.provenance.profile_name.clone(),
            self.profile_entry_to_json(None),
        );

        let mut scenarios = BTreeMap::new();
        scenarios.insert(
            self.provenance.scenario_name.clone(),
            JsonValue::Object(scenario_entry),
        );

        let mut root = BTreeMap::new();
        root.insert(
            "non_simulated_refs".to_owned(),
            JsonValue::Array(Vec::new()),
        );
        root.insert("provenance".to_owned(), JsonValue::Object(provenance));
        root.insert("scenarios".to_owned(), JsonValue::Object(scenarios));
        root.insert(
            "schema_version".to_owned(),
            JsonValue::uint(SCORECARD_SCHEMA_VERSION),
        );

        JsonValue::Object(root)
    }

    /// Serialize this report to canonical sorted-key UTF-8 JSON.
    pub fn to_canonical_json(&self) -> Result<String, JsonError> {
        self.to_json().to_canonical_pretty()
    }
}
