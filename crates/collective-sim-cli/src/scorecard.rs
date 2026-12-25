//! Stage 1 Dimension 1 (Opening Speed) & zero-tolerance safety-invariant
//! scorer and ADR 0008 canonical JSON serializer.
//!
//! All percentile indexing, censoring checks, and across-seed ordering use
//! exact integer arithmetic (`u64`/`u128`) so scores repeat bit-for-bit across
//! CPUs and separate OS processes.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::config::sha256_hex;
use crate::json::{JsonError, JsonValue};
use crate::stage2::SeedStage2Telemetry;

/// Scorecard schema version (ADR 0008).
pub const SCORECARD_SCHEMA_VERSION: u64 = 1;

/// Simulator version recorded in scorecard provenance.
pub const SIMULATOR_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Compute exact nearest-rank percentile `p` in `1..=100` over a slice of
/// `u64` values (sorted internally ascending).
///
/// Per ADR 0008: for `N` values sorted ascending `x[1] <= ... <= x[N]` and
/// `p in (0, 100]`, selects `x[ceil((p / 100) * N)]` using exact integer
/// arithmetic. Returns `None` when `values` is empty.
#[must_use]
pub fn nearest_rank_u64(values: &[u64], p: u8) -> Option<u64> {
    assert!((1..=100).contains(&p), "percentile p must be in 1..=100");
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let idx = nearest_rank_index(sorted.len(), p);
    Some(sorted[idx])
}

/// Return the 0-based index selected by nearest-rank percentile `p` in
/// `1..=100` for `len > 0` sorted elements.
#[must_use]
pub fn nearest_rank_index(len: usize, p: u8) -> usize {
    assert!(len > 0, "nearest_rank_index requires len > 0");
    assert!((1..=100).contains(&p), "percentile p must be in 1..=100");
    let rank_1based = ((u128::from(p) * (len as u128)).div_ceil(100)) as usize;
    rank_1based.clamp(1, len) - 1
}

/// Exact integer check for ADR 0008 latency censoring: returns `true` iff
/// `read_success_rate < p / 100` (or `eligible == 0`).
#[must_use]
pub const fn is_percentile_censored(verified: u64, eligible: u64, p: u8) -> bool {
    if eligible == 0 {
        return true;
    }
    (verified as u128) * 100 < (p as u128) * (eligible as u128)
}

/// Convert exact integer nanoseconds to floating-point milliseconds for
/// display alongside raw integer nanosecond fields.
#[must_use]
pub fn nanos_to_ms(ns: u64) -> f64 {
    (ns as f64) / 1_000_000.0
}

/// Per-host durable storage snapshot for an honest host at scenario end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HonestHostStorageCheck {
    pub host_id: u64,
    pub durable_bytes: u64,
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

/// Exact integer Stage 1 Opening Speed measurements for a single seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedOpeningSpeed {
    /// Total eligible honest read attempts initiated during `[t_warm, t_end - T_read_max]`.
    pub eligible_read_attempts: u64,
    /// Eligible attempts that received, decoded, and CID-verified the full path `R -> B -> P`.
    pub verified_complete_reads: u64,
    /// Completed eligible reads that issued at least one outbound `PeerTransport` call.
    pub completed_remote_reads: u64,
    /// Completed eligible reads satisfied strictly from `LocalStore` (`0` peer bytes).
    pub local_only_reads: u64,
    /// Read attempts excluded because `t_start < t_warm`.
    pub excluded_warmup_attempts: u64,
    /// Read attempts excluded because `t_start + T_read_max > t_end` (end-of-run truncation).
    pub excluded_tail_attempts: u64,
    /// Corrupt peer responses rejected by raw-byte CID checks across eligible attempts.
    pub corrupt_rejections: u64,
    /// Exact integer nanosecond TTFP per verified complete eligible read (sorted ascending).
    pub ttfp_samples_ns: Vec<u64>,
    /// Nearest-rank 50th percentile TTFP in integer nanoseconds (`None` on zero completed reads).
    pub ttfp_p50_ns: Option<u64>,
    /// `true` whenever `read_success_rate < 50%` (or zero completed reads).
    pub ttfp_p50_censored: bool,
    /// Nearest-rank 95th percentile TTFP in integer nanoseconds (`None` on zero completed reads).
    pub ttfp_p95_ns: Option<u64>,
    /// `true` whenever `read_success_rate < 95%` (or zero completed reads).
    pub ttfp_p95_censored: bool,
    /// Diagnostic nearest-rank 99th percentile TTFP in integer nanoseconds.
    pub ttfp_p99_ns: Option<u64>,
    /// `true` whenever `read_success_rate < 99%` (or zero completed reads).
    pub ttfp_p99_censored: bool,
    /// Total honest reader `PeerTransport` wire bytes (`tx + rx`) across all
    /// eligible remote read attempts (including retries, corrupt responses, and
    /// failed/aborted attempts).
    pub total_honest_read_wire_bytes: u64,
    /// Total verified plaintext page bytes delivered by completed eligible
    /// remote reads.
    pub verified_useful_read_bytes: u64,
    /// Total CID-verified remote path objects fetched across eligible reads.
    pub total_remote_fetches: u64,
}

impl SeedOpeningSpeed {
    /// Compute per-seed Stage 1 Opening Speed metrics from raw integer samples.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn from_raw(
        eligible_read_attempts: u64,
        verified_complete_reads: u64,
        completed_remote_reads: u64,
        local_only_reads: u64,
        excluded_warmup_attempts: u64,
        excluded_tail_attempts: u64,
        corrupt_rejections: u64,
        mut ttfp_samples_ns: Vec<u64>,
        total_honest_read_wire_bytes: u64,
        verified_useful_read_bytes: u64,
        total_remote_fetches: u64,
    ) -> Self {
        ttfp_samples_ns.sort_unstable();
        let ttfp_p50_ns = nearest_rank_u64(&ttfp_samples_ns, 50);
        let ttfp_p95_ns = nearest_rank_u64(&ttfp_samples_ns, 95);
        let ttfp_p99_ns = nearest_rank_u64(&ttfp_samples_ns, 99);

        let ttfp_p50_censored = ttfp_p50_ns.is_none()
            || is_percentile_censored(verified_complete_reads, eligible_read_attempts, 50);
        let ttfp_p95_censored = ttfp_p95_ns.is_none()
            || is_percentile_censored(verified_complete_reads, eligible_read_attempts, 95);
        let ttfp_p99_censored = ttfp_p99_ns.is_none()
            || is_percentile_censored(verified_complete_reads, eligible_read_attempts, 99);

        Self {
            eligible_read_attempts,
            verified_complete_reads,
            completed_remote_reads,
            local_only_reads,
            excluded_warmup_attempts,
            excluded_tail_attempts,
            corrupt_rejections,
            ttfp_samples_ns,
            ttfp_p50_ns,
            ttfp_p50_censored,
            ttfp_p95_ns,
            ttfp_p95_censored,
            ttfp_p99_ns,
            ttfp_p99_censored,
            total_honest_read_wire_bytes,
            verified_useful_read_bytes,
            total_remote_fetches,
        }
    }

    /// Return `read_success_rate` in `[0.0, 1.0]`, or `None` when zero eligible
    /// reads were attempted.
    #[must_use]
    pub fn read_success_rate(&self) -> Option<f64> {
        if self.eligible_read_attempts == 0 {
            None
        } else {
            Some((self.verified_complete_reads as f64) / (self.eligible_read_attempts as f64))
        }
    }

    /// Return `read_bandwidth_amplification = total_honest_read_wire_bytes /
    /// verified_useful_read_bytes`, or `None` (`UNMEASURABLE`) when zero
    /// remote reads completed.
    #[must_use]
    pub fn read_bandwidth_amplification(&self) -> Option<f64> {
        if self.completed_remote_reads == 0 || self.verified_useful_read_bytes == 0 {
            None
        } else {
            Some(
                (self.total_honest_read_wire_bytes as f64)
                    / (self.verified_useful_read_bytes as f64),
            )
        }
    }
}

/// Complete deterministic outcome of running one seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedRunResult {
    pub seed: u64,
    pub trace_fingerprint: String,
    pub trace_events: u64,
    pub opening_speed: SeedOpeningSpeed,
    pub safety: SeedSafetyInvariants,
    pub total_honest_tx_bytes: u64,
    pub total_honest_rx_bytes: u64,
    pub total_honest_requests_sent: u64,
    pub stage2: SeedStage2Telemetry,
}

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

/// Combined canonical ADR 0008 scorecard report spanning all active scenarios
/// across both `direct` and `tor` link profiles.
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

    /// Render a concise human-readable terminal summary covering every
    /// `(scenario, profile)` run in the suite.
    #[must_use]
    pub fn render_summary(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "Suite: {} | Seed Set: {} | Seeds: {:?} | Safety Invariants: {}",
            self.provenance.suite,
            self.provenance.seed_set_id,
            self.provenance.seeds,
            if self.all_safety_invariants_passed {
                "PASS"
            } else {
                "FAIL"
            }
        );
        let _ = writeln!(
            out,
            "Provenance: scenario_sha256={} profile_sha256={}",
            &self.provenance.scenario_manifest_sha256[..16],
            &self.provenance.link_profile_sha256[..16],
        );
        for (scenario_name, profiles) in &self.scenarios {
            for (profile_name, entry) in profiles {
                let _ = writeln!(out);
                let _ = writeln!(
                    out,
                    "--- Scenario: {scenario_name} | Profile: {profile_name} | Duplicate-Seed Trace Check ({}/{} seeds): {} ---",
                    entry.duplicate_seed_trace_check.passed_count(),
                    entry.duplicate_seed_trace_check.per_seed.len(),
                    if entry.duplicate_seed_trace_check.all_passed {
                        "PASS"
                    } else {
                        "FAIL"
                    }
                );
                out.push_str(&entry.report.render_summary());
            }
        }
        out
    }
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

/// Across-seed latency summary (`median`, `p25`, `p75`, `worst`) with exact
/// raw integer nanosecond fields and censoring flags.
#[derive(Clone, Debug, PartialEq)]
pub struct LatencyMetricSummary {
    pub median_ns: Option<u64>,
    pub p25_ns: Option<u64>,
    pub p75_ns: Option<u64>,
    pub worst_ns: Option<u64>,
    pub censored: bool,
    pub unmeasurable: bool,
    pub per_seed_ns: Vec<Option<u64>>,
    pub per_seed_censored: Vec<bool>,
}

impl LatencyMetricSummary {
    /// Summarize per-seed latency values (lower is better; `None` sorts as
    /// `+infinity` so an unmeasurable seed always surfaces in `worst`).
    #[must_use]
    pub fn from_per_seed(per_seed_ns: Vec<Option<u64>>, per_seed_censored: Vec<bool>) -> Self {
        assert_eq!(per_seed_ns.len(), per_seed_censored.len());
        let mut sorted = per_seed_ns.clone();
        sorted.sort_by(|a, b| match (a, b) {
            (Some(x), Some(y)) => x.cmp(y),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        });

        let (p25_ns, median_ns, p75_ns, worst_ns) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)],
                sorted[nearest_rank_index(n, 50)],
                sorted[nearest_rank_index(n, 75)],
                sorted[n - 1],
            )
        };

        let censored = per_seed_censored.iter().any(|&c| c) || median_ns.is_none();
        let unmeasurable = median_ns.is_none();

        Self {
            median_ns,
            p25_ns,
            p75_ns,
            worst_ns,
            censored,
            unmeasurable,
            per_seed_ns,
            per_seed_censored,
        }
    }

    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut obj = BTreeMap::new();
        obj.insert("censored".to_owned(), JsonValue::Bool(self.censored));
        obj.insert(
            "median".to_owned(),
            JsonValue::opt_float(self.median_ns.map(nanos_to_ms)),
        );
        obj.insert("median_ns".to_owned(), JsonValue::opt_uint(self.median_ns));
        obj.insert(
            "p25".to_owned(),
            JsonValue::opt_float(self.p25_ns.map(nanos_to_ms)),
        );
        obj.insert("p25_ns".to_owned(), JsonValue::opt_uint(self.p25_ns));
        obj.insert(
            "p75".to_owned(),
            JsonValue::opt_float(self.p75_ns.map(nanos_to_ms)),
        );
        obj.insert("p75_ns".to_owned(), JsonValue::opt_uint(self.p75_ns));
        obj.insert(
            "per_seed_censored".to_owned(),
            JsonValue::Array(
                self.per_seed_censored
                    .iter()
                    .copied()
                    .map(JsonValue::Bool)
                    .collect(),
            ),
        );
        obj.insert(
            "per_seed_ns".to_owned(),
            JsonValue::Array(
                self.per_seed_ns
                    .iter()
                    .copied()
                    .map(JsonValue::opt_uint)
                    .collect(),
            ),
        );
        obj.insert(
            "unmeasurable".to_owned(),
            JsonValue::Bool(self.unmeasurable),
        );
        obj.insert(
            "worst".to_owned(),
            JsonValue::opt_float(self.worst_ns.map(nanos_to_ms)),
        );
        obj.insert("worst_ns".to_owned(), JsonValue::opt_uint(self.worst_ns));
        JsonValue::Object(obj)
    }
}

/// Exact integer ratio `(numerator, denominator)` used for deterministic
/// across-seed ordering without floating-point drift.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RatioPair {
    pub numerator: u64,
    pub denominator: u64,
}

impl RatioPair {
    #[must_use]
    pub const fn new(numerator: u64, denominator: u64) -> Self {
        Self {
            numerator,
            denominator,
        }
    }

    #[must_use]
    pub fn as_f64(self) -> Option<f64> {
        if self.denominator == 0 {
            None
        } else {
            Some((self.numerator as f64) / (self.denominator as f64))
        }
    }

    fn cmp_valid(self, other: Self) -> Ordering {
        let lhs = u128::from(self.numerator) * u128::from(other.denominator);
        let rhs = u128::from(other.numerator) * u128::from(self.denominator);
        lhs.cmp(&rhs)
    }
}

/// Across-seed summary for a ratio metric (`read_success_rate`,
/// `read_bandwidth_amplification`, or `local_hit_rate`).
#[derive(Clone, Debug, PartialEq)]
pub struct RatioMetricSummary {
    pub median: Option<f64>,
    pub p25: Option<f64>,
    pub p75: Option<f64>,
    pub worst: Option<f64>,
    pub unmeasurable: bool,
    pub per_seed_pairs: Vec<RatioPair>,
}

impl RatioMetricSummary {
    /// Summarize a **higher-is-better** ratio (such as `read_success_rate`).
    /// Undefined ratios (`denominator == 0`) sort as `-infinity` (worst).
    #[must_use]
    pub fn higher_is_better(per_seed_pairs: Vec<RatioPair>) -> Self {
        let mut sorted: Vec<Option<RatioPair>> = per_seed_pairs
            .iter()
            .copied()
            .map(|p| (p.denominator > 0).then_some(p))
            .collect();
        sorted.sort_by(|a, b| match (a, b) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(x), Some(y)) => x.cmp_valid(*y),
        });

        let (p25, median, p75, worst) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)].and_then(RatioPair::as_f64),
                sorted[nearest_rank_index(n, 50)].and_then(RatioPair::as_f64),
                sorted[nearest_rank_index(n, 75)].and_then(RatioPair::as_f64),
                sorted[0].and_then(RatioPair::as_f64),
            )
        };

        Self {
            median,
            p25,
            p75,
            worst,
            unmeasurable: median.is_none(),
            per_seed_pairs,
        }
    }

    /// Summarize a **lower-is-better** ratio (such as
    /// `read_bandwidth_amplification`). Undefined ratios (`denominator == 0`)
    /// sort as `+infinity` (worst).
    #[must_use]
    pub fn lower_is_better(per_seed_pairs: Vec<RatioPair>) -> Self {
        let mut sorted: Vec<Option<RatioPair>> = per_seed_pairs
            .iter()
            .copied()
            .map(|p| (p.denominator > 0).then_some(p))
            .collect();
        sorted.sort_by(|a, b| match (a, b) {
            (None, None) => Ordering::Equal,
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some(x), Some(y)) => x.cmp_valid(*y),
        });

        let (p25, median, p75, worst) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)].and_then(RatioPair::as_f64),
                sorted[nearest_rank_index(n, 50)].and_then(RatioPair::as_f64),
                sorted[nearest_rank_index(n, 75)].and_then(RatioPair::as_f64),
                sorted[n - 1].and_then(RatioPair::as_f64),
            )
        };

        Self {
            median,
            p25,
            p75,
            worst,
            unmeasurable: median.is_none(),
            per_seed_pairs,
        }
    }

    #[must_use]
    pub fn to_json(&self, per_seed_field: &str) -> JsonValue {
        let mut obj = BTreeMap::new();
        obj.insert("median".to_owned(), JsonValue::opt_float(self.median));
        obj.insert("p25".to_owned(), JsonValue::opt_float(self.p25));
        obj.insert("p75".to_owned(), JsonValue::opt_float(self.p75));
        obj.insert(
            per_seed_field.to_owned(),
            JsonValue::Array(
                self.per_seed_pairs
                    .iter()
                    .map(|p| {
                        JsonValue::Array(vec![
                            JsonValue::uint(p.numerator),
                            JsonValue::uint(p.denominator),
                        ])
                    })
                    .collect(),
            ),
        );
        obj.insert(
            "unmeasurable".to_owned(),
            JsonValue::Bool(self.unmeasurable),
        );
        obj.insert("worst".to_owned(), JsonValue::opt_float(self.worst));
        JsonValue::Object(obj)
    }
}

/// Aggregated multi-seed ADR 0008 Stage 1 scorecard report.
#[derive(Clone, Debug, PartialEq)]
pub struct ScorecardReport {
    pub provenance: ScorecardProvenance,
    pub seed_results: Vec<SeedRunResult>,
    pub ttfp_p50_ms: LatencyMetricSummary,
    pub ttfp_p95_ms: LatencyMetricSummary,
    pub ttfp_p99_ms: LatencyMetricSummary,
    pub read_success_rate: RatioMetricSummary,
    pub read_bandwidth_amplification: RatioMetricSummary,
    pub local_hit_rate: RatioMetricSummary,
    pub all_safety_invariants_passed: bool,
}

impl ScorecardReport {
    /// Aggregate per-seed results into a complete Stage 1 scorecard report.
    #[must_use]
    pub fn from_seed_results(
        provenance: ScorecardProvenance,
        seed_results: Vec<SeedRunResult>,
    ) -> Self {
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

        let all_safety_invariants_passed = seed_results.iter().all(|r| r.safety.all_passed());

        Self {
            provenance,
            seed_results,
            ttfp_p50_ms,
            ttfp_p95_ms,
            ttfp_p99_ms,
            read_success_rate,
            read_bandwidth_amplification,
            local_hit_rate,
            all_safety_invariants_passed,
        }
    }

    /// Build the canonical per-`(scenario, profile)` JSON object shared by
    /// single-run and multi-profile suite reports.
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

        let mut metrics = BTreeMap::new();
        metrics.insert(
            "read_bandwidth_amplification".to_owned(),
            self.read_bandwidth_amplification.to_json("per_seed_bytes"),
        );
        metrics.insert(
            "read_success_rate".to_owned(),
            self.read_success_rate.to_json("per_seed_counts"),
        );
        metrics.insert("ttfp_p50_ms".to_owned(), self.ttfp_p50_ms.to_json());
        metrics.insert("ttfp_p95_ms".to_owned(), self.ttfp_p95_ms.to_json());

        let mut diagnostics = BTreeMap::new();
        diagnostics.insert(
            "corrupt_rejections_per_seed".to_owned(),
            JsonValue::Array(
                self.seed_results
                    .iter()
                    .map(|r| JsonValue::uint(r.opening_speed.corrupt_rejections))
                    .collect(),
            ),
        );
        diagnostics.insert(
            "excluded_tail_attempts_per_seed".to_owned(),
            JsonValue::Array(
                self.seed_results
                    .iter()
                    .map(|r| JsonValue::uint(r.opening_speed.excluded_tail_attempts))
                    .collect(),
            ),
        );
        diagnostics.insert(
            "excluded_warmup_attempts_per_seed".to_owned(),
            JsonValue::Array(
                self.seed_results
                    .iter()
                    .map(|r| JsonValue::uint(r.opening_speed.excluded_warmup_attempts))
                    .collect(),
            ),
        );
        diagnostics.insert(
            "local_hit_rate".to_owned(),
            self.local_hit_rate.to_json("per_seed_counts"),
        );
        diagnostics.insert(
            "total_honest_rx_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.seed_results
                    .iter()
                    .map(|r| JsonValue::uint(r.total_honest_rx_bytes))
                    .collect(),
            ),
        );
        diagnostics.insert(
            "total_honest_tx_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.seed_results
                    .iter()
                    .map(|r| JsonValue::uint(r.total_honest_tx_bytes))
                    .collect(),
            ),
        );
        diagnostics.insert(
            "trace_events_per_seed".to_owned(),
            JsonValue::Array(
                self.seed_results
                    .iter()
                    .map(|r| JsonValue::uint(r.trace_events))
                    .collect(),
            ),
        );
        diagnostics.insert("ttfp_p99_ms".to_owned(), self.ttfp_p99_ms.to_json());

        let mut opening_speed_dim = BTreeMap::new();
        opening_speed_dim.insert("diagnostics".to_owned(), JsonValue::Object(diagnostics));
        opening_speed_dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
        opening_speed_dim.insert("status".to_owned(), JsonValue::string("active"));

        let not_yet_active = || {
            let mut m = BTreeMap::new();
            m.insert("status".to_owned(), JsonValue::string("not_yet_active"));
            JsonValue::Object(m)
        };

        let mut dimensions = BTreeMap::new();
        dimensions.insert("attack_survival".to_owned(), not_yet_active());
        dimensions.insert("durability".to_owned(), not_yet_active());
        dimensions.insert("ease_of_use".to_owned(), not_yet_active());
        dimensions.insert("edit_cost".to_owned(), not_yet_active());
        dimensions.insert("fairness".to_owned(), not_yet_active());
        dimensions.insert("hosting_cost".to_owned(), not_yet_active());
        dimensions.insert(
            "opening_speed".to_owned(),
            JsonValue::Object(opening_speed_dim),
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

    /// Render a concise human-readable terminal summary including trace
    /// fingerprints, Opening Speed metrics, and safety-invariant status.
    #[must_use]
    pub fn render_summary(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "Scenario: {} | Profile: {} | Suite: {} | Seeds: {}",
            self.provenance.scenario_name,
            self.provenance.profile_name,
            self.provenance.suite,
            self.seed_results.len()
        );
        let _ = writeln!(
            out,
            "Provenance: scenario_sha256={} profile_sha256={}",
            &self.provenance.scenario_manifest_sha256[..16],
            &self.provenance.link_profile_sha256[..16],
        );
        let _ = writeln!(out, "Dimension 1 (Opening Speed):");
        let _ = writeln!(
            out,
            "  read_success_rate:            median={} p25={} p75={} worst={}",
            fmt_opt_pct(self.read_success_rate.median),
            fmt_opt_pct(self.read_success_rate.p25),
            fmt_opt_pct(self.read_success_rate.p75),
            fmt_opt_pct(self.read_success_rate.worst),
        );
        let _ = writeln!(
            out,
            "  ttfp_p50_ms:                  median={} p25={} p75={} worst={} censored={}",
            fmt_opt_ms(self.ttfp_p50_ms.median_ns),
            fmt_opt_ms(self.ttfp_p50_ms.p25_ns),
            fmt_opt_ms(self.ttfp_p50_ms.p75_ns),
            fmt_opt_ms(self.ttfp_p50_ms.worst_ns),
            self.ttfp_p50_ms.censored,
        );
        let _ = writeln!(
            out,
            "  ttfp_p95_ms:                  median={} p25={} p75={} worst={} censored={}",
            fmt_opt_ms(self.ttfp_p95_ms.median_ns),
            fmt_opt_ms(self.ttfp_p95_ms.p25_ns),
            fmt_opt_ms(self.ttfp_p95_ms.p75_ns),
            fmt_opt_ms(self.ttfp_p95_ms.worst_ns),
            self.ttfp_p95_ms.censored,
        );
        let _ = writeln!(
            out,
            "  read_bandwidth_amplification: median={} p25={} p75={} worst={}",
            fmt_opt_ratio(self.read_bandwidth_amplification.median),
            fmt_opt_ratio(self.read_bandwidth_amplification.p25),
            fmt_opt_ratio(self.read_bandwidth_amplification.p75),
            fmt_opt_ratio(self.read_bandwidth_amplification.worst),
        );

        let total_corrupt_accepted: u64 = self
            .seed_results
            .iter()
            .map(|r| r.safety.corrupt_accepted_count)
            .sum();
        let total_budget_violations: u64 = self
            .seed_results
            .iter()
            .map(|r| r.safety.storage_budget_violations)
            .sum();
        let total_pinned_evictions: u64 = self
            .seed_results
            .iter()
            .map(|r| r.safety.pinned_eviction_count)
            .sum();
        let total_corrupt_rejections: u64 = self
            .seed_results
            .iter()
            .map(|r| r.opening_speed.corrupt_rejections)
            .sum();

        let _ = writeln!(
            out,
            "Safety Invariants: {} (corrupt_accepted={}, budget_violations={}, pinned_evictions={}, corrupt_rejected={})",
            if self.all_safety_invariants_passed {
                "PASS"
            } else {
                "FAIL"
            },
            total_corrupt_accepted,
            total_budget_violations,
            total_pinned_evictions,
            total_corrupt_rejections,
        );

        let _ = writeln!(out, "Trace Fingerprints:");
        for res in &self.seed_results {
            let _ = writeln!(
                out,
                "  seed={}: {} (events={}, reads={}/{} [{}], p50={}, p95={}, amp={})",
                res.seed,
                res.trace_fingerprint,
                res.trace_events,
                res.opening_speed.verified_complete_reads,
                res.opening_speed.eligible_read_attempts,
                fmt_opt_pct(res.opening_speed.read_success_rate()),
                fmt_opt_ms(res.opening_speed.ttfp_p50_ns),
                fmt_opt_ms(res.opening_speed.ttfp_p95_ns),
                fmt_opt_ratio(res.opening_speed.read_bandwidth_amplification()),
            );
        }

        if self
            .seed_results
            .iter()
            .any(|r| r.stage2.has_stage2_activity())
        {
            let _ = writeln!(out, "Stage 2 Driver Telemetry:");
            for res in &self.seed_results {
                let s2 = &res.stage2;
                let st = &s2.storage_timeline;
                let w = s2.community_window_wire;
                let _ = writeln!(
                    out,
                    "  seed={}: window_ns={} mean_durable={}B storage_ratio={} wire_total={}B (tx={}B rx={}B ctrl={}B payload={}B ctrl_frac={}) sleeps={}/{}",
                    res.seed,
                    st.window_duration_ns(),
                    st.time_weighted_mean_durable_bytes()
                        .map_or_else(|| "UNMEASURABLE".to_owned(), |v| format!("{v:.1}")),
                    fmt_opt_ratio(st.storage_gb_per_useful_gb()),
                    w.total_wire_bytes(),
                    w.total_tx_bytes(),
                    w.total_rx_bytes(),
                    w.control_total_bytes(),
                    w.payload_total_bytes(),
                    fmt_opt_pct(w.control_traffic_fraction()),
                    s2.sleep_outages.total_sleep_events,
                    s2.sleep_outages.total_wake_events,
                );
                for dep in &s2.departures {
                    let _ = writeln!(
                        out,
                        "    departure[{}]: departed={:?} loss={} below_k2={} recovery={} completed={}",
                        dep.departure_index,
                        dep.departed_hosts,
                        fmt_opt_pct(dep.data_loss_fraction()),
                        fmt_opt_ms(dep.time_below_k2_ns),
                        fmt_opt_ms(dep.recovery_time_ns),
                        dep.recovery_completed,
                    );
                }
                for edit in &s2.edits {
                    let _ = writeln!(
                        out,
                        "    edit[{}]: objects_changed={} tx_bytes={} prop_time={} converged={}",
                        edit.edit_index,
                        edit.objects_changed,
                        edit.bytes_sent_per_edit,
                        fmt_opt_ms(edit.propagation_duration_ns),
                        edit.converged,
                    );
                }
            }
        }

        out
    }
}

fn build_safety_invariants_json(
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

fn fmt_opt_ms(ns: Option<u64>) -> String {
    match ns {
        Some(v) => format!("{:.3}ms", nanos_to_ms(v)),
        None => "UNMEASURABLE".to_owned(),
    }
}

fn fmt_opt_pct(rate: Option<f64>) -> String {
    match rate {
        Some(v) => format!("{:.2}%", v * 100.0),
        None => "UNMEASURABLE".to_owned(),
    }
}

fn fmt_opt_ratio(ratio: Option<f64>) -> String {
    match ratio {
        Some(v) => format!("{v:.3}x"),
        None => "UNMEASURABLE".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_matches_adr_0008_exact_formula() {
        assert_eq!(nearest_rank_u64(&[], 50), None);
        assert_eq!(nearest_rank_u64(&[42], 50), Some(42));
        assert_eq!(nearest_rank_u64(&[42], 95), Some(42));

        let five = [500, 100, 300, 400, 200];
        assert_eq!(nearest_rank_u64(&five, 25), Some(200));
        assert_eq!(nearest_rank_u64(&five, 50), Some(300));
        assert_eq!(nearest_rank_u64(&five, 75), Some(400));
        assert_eq!(nearest_rank_u64(&five, 95), Some(500));

        let twenty: Vec<u64> = (1..=20).map(|x| x * 10).collect();
        assert_eq!(nearest_rank_u64(&twenty, 50), Some(100));
        assert_eq!(nearest_rank_u64(&twenty, 95), Some(190));
        assert_eq!(nearest_rank_u64(&twenty, 100), Some(200));
    }

    #[test]
    fn censoring_uses_exact_integer_boundaries() {
        assert!(!is_percentile_censored(95, 100, 95));
        assert!(is_percentile_censored(94, 100, 95));
        assert!(!is_percentile_censored(19, 20, 95));
        assert!(is_percentile_censored(18, 20, 95));
        assert!(!is_percentile_censored(1, 2, 50));
        assert!(is_percentile_censored(49, 100, 50));
        assert!(is_percentile_censored(0, 0, 50));
    }

    #[test]
    fn zero_completed_reads_emits_null_unmeasurable_and_censored() {
        let seed_os = SeedOpeningSpeed::from_raw(5, 0, 0, 0, 0, 0, 0, Vec::new(), 1200, 0, 0);
        assert_eq!(seed_os.ttfp_p50_ns, None);
        assert_eq!(seed_os.ttfp_p95_ns, None);
        assert!(seed_os.ttfp_p50_censored);
        assert!(seed_os.ttfp_p95_censored);
        assert_eq!(seed_os.read_bandwidth_amplification(), None);
        assert_eq!(seed_os.read_success_rate(), Some(0.0));

        let report = ScorecardReport::from_seed_results(
            ScorecardProvenance {
                simulator_version: "0.1.0".to_owned(),
                suite: "pr_smoke".to_owned(),
                scenario_name: "zero-complete".to_owned(),
                profile_name: "direct".to_owned(),
                scenario_manifest_sha256: "a".repeat(64),
                link_profile_sha256: "b".repeat(64),
                seed_set_id: "test".to_owned(),
                seeds: vec![1],
            },
            vec![SeedRunResult {
                seed: 1,
                trace_fingerprint: "c".repeat(64),
                trace_events: 10,
                opening_speed: seed_os,
                safety: SeedSafetyInvariants {
                    corrupt_accepted_count: 0,
                    storage_budget_violations: 0,
                    pinned_eviction_count: 0,
                    max_honest_durable_bytes: 0,
                    honest_host_checks: Vec::new(),
                },
                total_honest_tx_bytes: 1200,
                total_honest_rx_bytes: 0,
                total_honest_requests_sent: 0,
                stage2: SeedStage2Telemetry::default(),
            }],
        );

        assert!(report.ttfp_p50_ms.unmeasurable);
        assert!(report.ttfp_p95_ms.unmeasurable);
        assert!(report.read_bandwidth_amplification.unmeasurable);
        assert!(report.render_summary().contains("UNMEASURABLE"));

        let json_str = report.to_canonical_json().expect("canonical json");
        let parsed = JsonValue::parse(&json_str).expect("valid json");
        let p95 = &parsed.as_object().unwrap()["scenarios"]
            .as_object()
            .unwrap()["zero-complete"]
            .as_object()
            .unwrap()["direct"]
            .as_object()
            .unwrap()["dimensions"]
            .as_object()
            .unwrap()["opening_speed"]
            .as_object()
            .unwrap()["metrics"]
            .as_object()
            .unwrap()["ttfp_p95_ms"]
            .as_object()
            .unwrap();
        assert!(p95["median"].is_null());
        assert_eq!(p95["censored"].as_bool(), Some(true));
        assert_eq!(p95["unmeasurable"].as_bool(), Some(true));
    }

    #[test]
    fn mixed_unmeasurable_seed_surfaces_in_worst() {
        let summary = LatencyMetricSummary::from_per_seed(
            vec![Some(10_000_000), None, Some(20_000_000)],
            vec![false, true, false],
        );
        assert_eq!(summary.p25_ns, Some(10_000_000));
        assert_eq!(summary.median_ns, Some(20_000_000));
        assert_eq!(summary.p75_ns, None);
        assert_eq!(summary.worst_ns, None);
        assert!(summary.censored);
        assert!(!summary.unmeasurable);
    }
}
