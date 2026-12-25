//! ADR 0008 scorecard metrics (Dimension 1 Opening Speed, Dimension 2
//! Durability, Dimension 3 Hosting Cost, Dimension 4 Edit Cost),
//! zero-tolerance safety-invariant scorer, and canonical sorted-key JSON
//! serializer.
//!
//! All percentile indexing, censoring checks, and across-seed ordering use
//! exact integer arithmetic (`u64`/`u128` with 256-bit cross-multiplication)
//! so scores repeat bit-for-bit across CPUs and separate OS processes.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

use crate::config::sha256_hex;
use crate::json::{JsonError, JsonValue};
use crate::stage2::{
    DepartureRepairTelemetry, EditWindowTelemetry, EditionRetirementTelemetry, SeedStage2Telemetry,
    WireByteSplit, fold_outstanding_orphaned_objects,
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

/// Convert exact integer nanoseconds to floating-point virtual seconds for
/// display alongside raw integer nanosecond fields.
#[must_use]
pub fn nanos_to_secs(ns: u64) -> f64 {
    (ns as f64) / (NANOS_PER_SEC as f64)
}

/// Convert exact integer nanoseconds to floating-point virtual days.
#[must_use]
pub fn nanos_to_days(ns: u64) -> f64 {
    (ns as f64) / (NANOS_PER_DAY as f64)
}

/// Convert exact integer bytes to decimal gigabytes (`1 GB = 10^9 bytes`,
/// ADR 0008).
#[must_use]
pub fn bytes_to_decimal_gb(bytes: u64) -> f64 {
    (bytes as f64) / BYTES_PER_DECIMAL_GB
}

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

/// Scope of post-departure recovery metrics (ADR 0008 Dimension 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryScope {
    /// Zero permanent data loss (`data_loss_fraction == 0`).
    Full,
    /// Permanent data loss occurred (`data_loss_fraction > 0`); recovery
    /// metrics evaluate the surviving recoverable subset.
    PartialAfterLoss,
}

impl RecoveryScope {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::PartialAfterLoss => "partial_after_loss",
        }
    }
}

/// Exact integer ADR 0008 Dimension 2 (Durability) measurements for one seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedDurability {
    /// Total logical plaintext bytes across retained editions prior to departure (`> 0`).
    pub pre_depart_bytes: u64,
    /// Logical plaintext bytes whose complete Merkle paths from retained roots
    /// survive in the flushed durable union across surviving honest hosts at
    /// `t_depart + W_repair`.
    pub verifiable_surviving_bytes: u64,
    /// Exact lost logical bytes (`pre_depart_bytes - verifiable_surviving_bytes`).
    pub lost_bytes: u64,
    /// Exact `t_restored - t_depart` in nanoseconds (`None` if unrecovered by
    /// `t_depart + W_repair`).
    pub recovery_time_ns: Option<u64>,
    /// Exact `t_safe_k2 - t_depart` in nanoseconds (`Some(0)` if no surviving
    /// recoverable object ever fell to 1 copy; `None` if unrecovered).
    pub time_below_k2_ns: Option<u64>,
    /// `true` iff 100% of surviving recoverable objects reached `>= k_target`
    /// flushed copies on distinct surviving honest hosts by `t_depart + W_repair`
    /// without later dropping below `k_target` from non-departure actions.
    pub recovery_completed: bool,
    /// Tagged `PartialAfterLoss` whenever `data_loss_fraction > 0`.
    pub recovery_scope: RecoveryScope,
    /// Count of surviving recoverable objects tracked for redundancy repair.
    pub recoverable_objects: u64,
    /// Count of tracked objects permanently lost (including orphaned descendants
    /// beneath a lost interior node).
    pub permanently_lost_objects: u64,
    /// Surviving recoverable objects still below `k_target` at `t_depart + W_repair`
    /// (`0` whenever `recovery_completed == true`).
    pub unrestored_objects_at_deadline: u64,
    pub configured_k_target: u64,
    pub effective_k_target: u64,
    pub departed_host_count: u64,
    pub departed_original_publisher: bool,
    pub departure_wave_count: u64,
}

impl SeedDurability {
    /// Compute per-seed Dimension 2 (Durability) metrics from finalized
    /// post-departure repair wave telemetry.
    ///
    /// Rejects empty departure lists and any wave with `pre_depart_bytes == 0`
    /// per ADR 0008.
    pub fn from_departures(
        departures: &[DepartureRepairTelemetry],
    ) -> Result<Self, ScorecardError> {
        if departures.is_empty() {
            return Err(ScorecardError::new(
                "durability scoring requires at least one finalized departure wave",
            ));
        }

        for dep in departures {
            if dep.pre_depart_bytes == 0 {
                return Err(ScorecardError::new(format!(
                    "invalid durability scenario: departure[{}] has pre_depart_bytes == 0 (ADR 0008)",
                    dep.departure_index
                )));
            }
        }

        // Select the worst (maximum) data_loss_fraction across waves using
        // exact integer ratio comparison (collapsing to wave 0 for single-wave
        // scenarios; tie-breaking to the latest wave).
        let mut worst_loss_wave = &departures[0];
        let mut worst_loss_pair = RatioPair::new(
            worst_loss_wave
                .pre_depart_bytes
                .saturating_sub(worst_loss_wave.verifiable_surviving_bytes),
            worst_loss_wave.pre_depart_bytes,
        );
        for dep in &departures[1..] {
            let pair = RatioPair::new(
                dep.pre_depart_bytes
                    .saturating_sub(dep.verifiable_surviving_bytes),
                dep.pre_depart_bytes,
            );
            if pair.cmp_valid(worst_loss_pair) != Ordering::Less {
                worst_loss_wave = dep;
                worst_loss_pair = pair;
            }
        }

        let any_loss = departures
            .iter()
            .any(|d| d.verifiable_surviving_bytes < d.pre_depart_bytes);
        let recovery_scope = if any_loss {
            RecoveryScope::PartialAfterLoss
        } else {
            RecoveryScope::Full
        };

        let recovery_completed = departures.iter().all(|d| d.recovery_completed);
        let recovery_time_ns = if recovery_completed {
            departures
                .iter()
                .try_fold(0u64, |acc, d| d.recovery_time_ns.map(|t| acc.max(t)))
        } else {
            None
        };
        let time_below_k2_ns = departures
            .iter()
            .try_fold(0u64, |acc, d| d.time_below_k2_ns.map(|t| acc.max(t)));

        // Select the worst unrestored_object_fraction across waves so partial
        // unrecovered redundancy is never diluted across waves.
        let mut selected_unrestored = 0u64;
        let mut selected_recoverable = departures.last().expect("non-empty").recoverable_objects;
        let mut worst_unrestored_pair: Option<RatioPair> = None;
        for dep in departures {
            let unrestored = if dep.recovery_completed {
                0
            } else {
                dep.unrestored_objects_at_deadline
            };
            let pair = RatioPair::new(unrestored, dep.recoverable_objects);
            let is_worse = match worst_unrestored_pair {
                None => true,
                Some(prev) => match (pair.denominator > 0, prev.denominator > 0) {
                    (false, true) => true,
                    (true, false) => false,
                    (false, false) => true,
                    (true, true) => pair.cmp_valid(prev) != Ordering::Less,
                },
            };
            if is_worse {
                worst_unrestored_pair = Some(pair);
                selected_unrestored = unrestored;
                selected_recoverable = dep.recoverable_objects;
            }
        }

        let permanently_lost_objects = departures
            .iter()
            .map(|d| d.permanently_lost_objects)
            .max()
            .unwrap_or(0);
        let configured_k_target = departures
            .iter()
            .map(|d| d.configured_k_target as u64)
            .max()
            .unwrap_or(0);
        let effective_k_target = departures
            .iter()
            .map(|d| d.k_target as u64)
            .min()
            .unwrap_or(0);
        let departed_host_count = departures
            .iter()
            .map(|d| d.departed_hosts.len() as u64)
            .fold(0u64, u64::saturating_add);
        let departed_original_publisher = departures.iter().any(|d| d.departed_original_publisher);

        Ok(Self {
            pre_depart_bytes: worst_loss_wave.pre_depart_bytes,
            verifiable_surviving_bytes: worst_loss_wave.verifiable_surviving_bytes,
            lost_bytes: worst_loss_pair.numerator,
            recovery_time_ns,
            time_below_k2_ns,
            recovery_completed,
            recovery_scope,
            recoverable_objects: selected_recoverable,
            permanently_lost_objects,
            unrestored_objects_at_deadline: selected_unrestored,
            configured_k_target,
            effective_k_target,
            departed_host_count,
            departed_original_publisher,
            departure_wave_count: departures.len() as u64,
        })
    }

    /// Return `data_loss_fraction = 1 - (verifiable_surviving_bytes / pre_depart_bytes)`.
    #[cfg(test)]
    #[must_use]
    pub fn data_loss_fraction(&self) -> f64 {
        (self.lost_bytes as f64) / (self.pre_depart_bytes as f64)
    }

    /// Return diagnostic `unrestored_object_fraction = unrestored / recoverable`,
    /// or `None` when zero surviving recoverable objects remain.
    #[cfg(test)]
    #[must_use]
    pub fn unrestored_object_fraction(&self) -> Option<f64> {
        RatioPair::new(
            self.unrestored_objects_at_deadline,
            self.recoverable_objects,
        )
        .as_f64()
    }

    /// Return `recovery_time_s`, or `None` if unrecovered by `t_depart + W_repair`.
    #[cfg(test)]
    #[must_use]
    pub fn recovery_time_s(&self) -> Option<f64> {
        self.recovery_time_ns.map(nanos_to_secs)
    }

    /// Return `time_below_k2_s`, or `None` if unrecovered by `t_depart + W_repair`.
    #[cfg(test)]
    #[must_use]
    pub fn time_below_k2_s(&self) -> Option<f64> {
        self.time_below_k2_ns.map(nanos_to_secs)
    }
}

/// Per-seed logical-vs.-physical edition-retirement diagnostics (ADR 0008
/// Dimension 3 Hosting Cost).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedEditionRetirementDiagnostics {
    /// Number of scheduled edition-retirement events executed in this seed.
    pub retirement_count: u64,
    /// Total physical objects deleted across retirement events in this seed.
    pub total_objects_deleted: u64,
    /// Total physical bytes reclaimed across retirement events in this seed.
    pub total_bytes_reclaimed: u64,
    /// Outstanding uncollected physical orphan bytes still held across
    /// surviving honest hosts at the end of this seed (deduplicated by
    /// `(host_id, cid)` across retirement events and reconciled against final
    /// durable storage, removing any bytes reclaimed by later events).
    pub total_remaining_orphaned_bytes: u64,
    /// Start of the post-grace measurement sub-window
    /// (`max(grace_boundary_ns).max(t_warm_ns)`).
    pub post_grace_start_ns: u64,
    /// Duration of `[post_grace_start_ns, t_end_ns]` in exact nanoseconds
    /// (`0` when the grace boundary falls at or after `t_end_ns`).
    pub post_grace_duration_ns: u64,
    /// Exact piecewise-constant durable-byte integral over `[post_grace_start_ns, t_end_ns]`.
    pub post_grace_durable_byte_ns: u128,
    /// Exact piecewise-constant `U_corpus` integral over `[post_grace_start_ns, t_end_ns]`.
    pub post_grace_u_corpus_byte_ns: u128,
    /// Per-event raw retirement telemetry records in canonical index order.
    pub events: Vec<EditionRetirementTelemetry>,
}

impl SeedEditionRetirementDiagnostics {
    /// Build per-seed retirement diagnostics from finalized Stage 2 telemetry.
    /// Returns `None` when no retirement events were scheduled.
    #[must_use]
    pub fn from_stage2(stage2: &SeedStage2Telemetry) -> Option<Self> {
        if stage2.edition_retirements.is_empty() {
            return None;
        }
        let tl = &stage2.storage_timeline;
        let mut total_objects_deleted = 0u64;
        let mut total_bytes_reclaimed = 0u64;
        let mut max_grace_boundary_ns = 0u64;

        for ret in &stage2.edition_retirements {
            total_objects_deleted = total_objects_deleted.saturating_add(ret.total_objects_deleted);
            total_bytes_reclaimed = total_bytes_reclaimed.saturating_add(ret.total_bytes_reclaimed);
            max_grace_boundary_ns = max_grace_boundary_ns.max(ret.grace_boundary_ns());
        }

        let total_remaining_orphaned_bytes =
            stage2.final_remaining_orphaned_bytes.unwrap_or_else(|| {
                fold_outstanding_orphaned_objects(&stage2.edition_retirements)
                    .values()
                    .copied()
                    .fold(0u64, u64::saturating_add)
            });

        let post_grace_start_ns = max_grace_boundary_ns.max(tl.t_warm_ns);
        let post_grace_duration_ns = tl.t_end_ns.saturating_sub(post_grace_start_ns);
        let (post_grace_durable_byte_ns, post_grace_u_corpus_byte_ns) =
            tl.integrate_range(post_grace_start_ns, tl.t_end_ns);

        Some(Self {
            retirement_count: stage2.edition_retirements.len() as u64,
            total_objects_deleted,
            total_bytes_reclaimed,
            total_remaining_orphaned_bytes,
            post_grace_start_ns,
            post_grace_duration_ns,
            post_grace_durable_byte_ns,
            post_grace_u_corpus_byte_ns,
            events: stage2.edition_retirements.clone(),
        })
    }

    /// Exact integer ratio for post-grace time-weighted storage cost
    /// (`post_grace_durable_byte_ns / post_grace_u_corpus_byte_ns`).
    #[must_use]
    pub const fn post_grace_storage_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            self.post_grace_durable_byte_ns,
            self.post_grace_u_corpus_byte_ns,
        )
    }
}

/// Exact integer ADR 0008 Dimension 3 (Hosting Cost) measurements for one seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedHostingCost {
    /// Exact `[t_warm, t_end]` measurement window duration in nanoseconds (`> 0`).
    pub window_duration_ns: u64,
    /// `true` iff `window_days >= 0.25` (`window_duration_ns >= MIN_STEADY_STATE_WINDOW_NS`).
    pub steady_state_daily_rate_applicable: bool,
    /// Exact active retained corpus `U_corpus` at `t_warm` in logical plaintext bytes.
    pub u_corpus_at_warm_bytes: u64,
    /// Exact active retained corpus `U_corpus` at `t_end` in logical plaintext bytes.
    pub u_corpus_at_end_bytes: u64,
    /// Exact piecewise-constant integral `sum(total_honest_durable_bytes * dt_ns)`
    /// over `[t_warm, t_end]`.
    pub window_durable_byte_ns: u128,
    /// Exact piecewise-constant integral `sum(u_corpus_bytes * dt_ns)` over
    /// `[t_warm, t_end]` (`> 0`).
    pub window_u_corpus_byte_ns: u128,
    /// Number of durable storage samples recorded in the timeline.
    pub durable_storage_samples: u64,
    /// Total honest host egress (`tx`) wire bytes over `[t_warm, t_end]`.
    pub window_egress_bytes: u64,
    /// Total honest host ingress (`rx`) wire bytes over `[t_warm, t_end]`.
    pub window_ingress_bytes: u64,
    /// Total honest host wire bytes (`tx + rx`) over `[t_warm, t_end]`.
    pub window_total_wire_bytes: u64,
    /// Non-object-payload control-plane wire bytes (`tx + rx`) over `[t_warm, t_end]`.
    pub window_control_bytes: u64,
    /// Object-payload wire bytes (`tx + rx`) over `[t_warm, t_end]`.
    pub window_payload_bytes: u64,
    /// Exact deduplicated union of honest-host egress (`tx`) wire bytes accrued
    /// during active departure repair windows within `[t_warm, t_end]`.
    pub repair_window_egress_bytes: u64,
    /// Exact deduplicated union of honest-host ingress (`rx`) wire bytes accrued
    /// during active departure repair windows within `[t_warm, t_end]`.
    pub repair_window_ingress_bytes: u64,
    /// Exact deduplicated union of honest-host wire bytes (`tx + rx`) accrued
    /// during active departure repair windows within `[t_warm, t_end]`.
    pub repair_window_total_wire_bytes: u64,
    /// Exact deduplicated union of control-plane wire bytes (`tx + rx`) during
    /// active departure repair windows within `[t_warm, t_end]`.
    pub repair_window_control_bytes: u64,
    /// Exact deduplicated union of object-payload wire bytes (`tx + rx`) during
    /// active departure repair windows within `[t_warm, t_end]`.
    pub repair_window_payload_bytes: u64,
    /// Exact non-repair (steady-state) honest-host egress (`tx`) wire bytes
    /// within `[t_warm, t_end]` (`window_egress_bytes - repair_window_egress_bytes`).
    pub steady_state_egress_bytes: u64,
    /// Exact non-repair (steady-state) honest-host ingress (`rx`) wire bytes
    /// within `[t_warm, t_end]` (`window_ingress_bytes - repair_window_ingress_bytes`).
    pub steady_state_ingress_bytes: u64,
    /// Exact non-repair (steady-state) honest-host wire bytes (`tx + rx`)
    /// within `[t_warm, t_end]` (`window_total_wire_bytes - repair_window_total_wire_bytes`).
    pub steady_state_total_wire_bytes: u64,
    /// Exact non-repair (steady-state) control-plane wire bytes (`tx + rx`)
    /// within `[t_warm, t_end]`.
    pub steady_state_control_bytes: u64,
    /// Exact non-repair (steady-state) object-payload wire bytes (`tx + rx`)
    /// within `[t_warm, t_end]`.
    pub steady_state_payload_bytes: u64,
    /// Per-wave raw repair-window wire byte splits (`[t_depart, min(deadline, t_end)]`).
    /// Overlapping waves may share bytes here; `repair_window_*` holds the
    /// deduplicated union so bytes are never charged twice.
    pub per_wave_repair_wire: Vec<WireByteSplit>,
    /// Number of surviving honest hosts at `t_end` sampled for protocol state.
    pub surviving_honest_hosts: u64,
    /// Sum of canonical protocol state bytes across surviving honest hosts at `t_end`.
    pub total_state_bytes: u64,
    /// Nearest-rank median protocol state bytes across surviving honest hosts.
    pub state_bytes_p50: Option<u64>,
    /// Maximum protocol state bytes across surviving honest hosts.
    pub state_bytes_max: u64,
    /// Sum of protocol index entries across surviving honest hosts at `t_end`.
    pub total_index_entries: u64,
    /// Nearest-rank median protocol index entries across surviving honest hosts.
    pub index_entries_p50: Option<u64>,
    /// Maximum protocol index entries across surviving honest hosts.
    pub index_entries_max: u64,
    /// Optional logical-vs.-physical edition-retirement diagnostics (`None`
    /// when no retirement events are scheduled).
    pub edition_retirements: Option<SeedEditionRetirementDiagnostics>,
}

impl SeedHostingCost {
    /// Compute per-seed Dimension 3 (Hosting Cost) metrics from Stage 2
    /// continuous durable-storage, wire-split, and protocol-state telemetry.
    ///
    /// Rejects `window_duration_ns == 0` and `U_corpus == 0` per ADR 0008.
    pub fn from_stage2(stage2: &SeedStage2Telemetry) -> Result<Self, ScorecardError> {
        let tl = &stage2.storage_timeline;
        let window_duration_ns = tl.window_duration_ns();
        if window_duration_ns == 0 {
            return Err(ScorecardError::new(
                "invalid hosting cost scenario: measurement window [t_warm, t_end] has zero duration",
            ));
        }
        if tl.window_u_corpus_byte_ns == 0 || tl.has_zero_u_corpus_segment_in_window() {
            return Err(ScorecardError::new(
                "invalid hosting cost scenario: U_corpus == 0 during [t_warm, t_end] (ADR 0008)",
            ));
        }

        let steady_state_daily_rate_applicable = window_duration_ns >= MIN_STEADY_STATE_WINDOW_NS;
        let w = stage2.community_window_wire;
        let rw = WireByteSplit {
            control_tx_bytes: stage2
                .repair_window_wire
                .control_tx_bytes
                .min(w.control_tx_bytes),
            control_rx_bytes: stage2
                .repair_window_wire
                .control_rx_bytes
                .min(w.control_rx_bytes),
            payload_tx_bytes: stage2
                .repair_window_wire
                .payload_tx_bytes
                .min(w.payload_tx_bytes),
            payload_rx_bytes: stage2
                .repair_window_wire
                .payload_rx_bytes
                .min(w.payload_rx_bytes),
        };
        let ss = w.saturating_sub(rw);
        let per_wave_repair_wire: Vec<WireByteSplit> = stage2
            .departures
            .iter()
            .map(|d| d.repair_window_wire)
            .collect();

        let states = &stage2.replication.per_host_protocol_state;
        let surviving_honest_hosts = states.len() as u64;
        let state_samples: Vec<u64> = states.values().map(|d| d.state_bytes).collect();
        let index_samples: Vec<u64> = states.values().map(|d| d.index_entries).collect();

        let total_state_bytes = state_samples
            .iter()
            .copied()
            .fold(0u64, u64::saturating_add);
        let state_bytes_p50 = nearest_rank_u64(&state_samples, 50);
        let state_bytes_max = state_samples.iter().copied().max().unwrap_or(0);

        let total_index_entries = index_samples
            .iter()
            .copied()
            .fold(0u64, u64::saturating_add);
        let index_entries_p50 = nearest_rank_u64(&index_samples, 50);
        let index_entries_max = index_samples.iter().copied().max().unwrap_or(0);

        Ok(Self {
            window_duration_ns,
            steady_state_daily_rate_applicable,
            u_corpus_at_warm_bytes: tl.u_corpus_at_warm_bytes,
            u_corpus_at_end_bytes: tl.u_corpus_at_end_bytes,
            window_durable_byte_ns: tl.window_durable_byte_ns,
            window_u_corpus_byte_ns: tl.window_u_corpus_byte_ns,
            durable_storage_samples: tl.samples.len() as u64,
            window_egress_bytes: w.total_tx_bytes(),
            window_ingress_bytes: w.total_rx_bytes(),
            window_total_wire_bytes: w.total_wire_bytes(),
            window_control_bytes: w.control_total_bytes(),
            window_payload_bytes: w.payload_total_bytes(),
            repair_window_egress_bytes: rw.total_tx_bytes(),
            repair_window_ingress_bytes: rw.total_rx_bytes(),
            repair_window_total_wire_bytes: rw.total_wire_bytes(),
            repair_window_control_bytes: rw.control_total_bytes(),
            repair_window_payload_bytes: rw.payload_total_bytes(),
            steady_state_egress_bytes: ss.total_tx_bytes(),
            steady_state_ingress_bytes: ss.total_rx_bytes(),
            steady_state_total_wire_bytes: ss.total_wire_bytes(),
            steady_state_control_bytes: ss.control_total_bytes(),
            steady_state_payload_bytes: ss.payload_total_bytes(),
            per_wave_repair_wire,
            surviving_honest_hosts,
            total_state_bytes,
            state_bytes_p50,
            state_bytes_max,
            total_index_entries,
            index_entries_p50,
            index_entries_max,
            edition_retirements: SeedEditionRetirementDiagnostics::from_stage2(stage2),
        })
    }

    /// Exact integer ratio for `storage_gb_per_useful_gb`.
    #[must_use]
    pub const fn storage_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(self.window_durable_byte_ns, self.window_u_corpus_byte_ns)
    }

    /// Exact integer ratio for `traffic_gb_per_useful_gb` (`(tx + rx) / U_corpus`).
    #[must_use]
    pub const fn traffic_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            (self.window_total_wire_bytes as u128) * (self.window_duration_ns as u128),
            self.window_u_corpus_byte_ns,
        )
    }

    /// Exact integer ratio for egress (`tx / U_corpus`).
    #[must_use]
    pub const fn egress_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            (self.window_egress_bytes as u128) * (self.window_duration_ns as u128),
            self.window_u_corpus_byte_ns,
        )
    }

    /// Exact integer ratio for ingress (`rx / U_corpus`).
    #[must_use]
    pub const fn ingress_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            (self.window_ingress_bytes as u128) * (self.window_duration_ns as u128),
            self.window_u_corpus_byte_ns,
        )
    }

    /// Exact integer ratio for deduplicated repair-window wire traffic (`(tx + rx) / U_corpus`).
    #[must_use]
    pub const fn repair_traffic_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            (self.repair_window_total_wire_bytes as u128) * (self.window_duration_ns as u128),
            self.window_u_corpus_byte_ns,
        )
    }

    /// Exact integer ratio for deduplicated repair-window egress (`tx / U_corpus`).
    #[must_use]
    pub const fn repair_egress_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            (self.repair_window_egress_bytes as u128) * (self.window_duration_ns as u128),
            self.window_u_corpus_byte_ns,
        )
    }

    /// Exact integer ratio for deduplicated repair-window ingress (`rx / U_corpus`).
    #[must_use]
    pub const fn repair_ingress_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            (self.repair_window_ingress_bytes as u128) * (self.window_duration_ns as u128),
            self.window_u_corpus_byte_ns,
        )
    }

    /// Exact integer ratio for non-repair steady-state wire traffic (`(tx + rx) / U_corpus`).
    #[must_use]
    pub const fn steady_state_traffic_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            (self.steady_state_total_wire_bytes as u128) * (self.window_duration_ns as u128),
            self.window_u_corpus_byte_ns,
        )
    }

    /// Exact integer ratio for non-repair steady-state egress (`tx / U_corpus`).
    #[must_use]
    pub const fn steady_state_egress_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            (self.steady_state_egress_bytes as u128) * (self.window_duration_ns as u128),
            self.window_u_corpus_byte_ns,
        )
    }

    /// Exact integer ratio for non-repair steady-state ingress (`rx / U_corpus`).
    #[must_use]
    pub const fn steady_state_ingress_ratio_pair(&self) -> RatioPairU128 {
        RatioPairU128::new(
            (self.steady_state_ingress_bytes as u128) * (self.window_duration_ns as u128),
            self.window_u_corpus_byte_ns,
        )
    }

    /// Exact integer ratio for `traffic_gb_per_useful_gb_per_day` when
    /// `window_days >= 0.25`, else `None`.
    #[must_use]
    pub const fn traffic_per_day_ratio_pair(&self) -> Option<RatioPairU128> {
        if self.steady_state_daily_rate_applicable {
            Some(RatioPairU128::new(
                (self.window_total_wire_bytes as u128) * (NANOS_PER_DAY as u128),
                self.window_u_corpus_byte_ns,
            ))
        } else {
            None
        }
    }

    /// Exact integer ratio for daily egress (`egress_gb_per_useful_gb / window_days`).
    #[must_use]
    pub const fn egress_per_day_ratio_pair(&self) -> Option<RatioPairU128> {
        if self.steady_state_daily_rate_applicable {
            Some(RatioPairU128::new(
                (self.window_egress_bytes as u128) * (NANOS_PER_DAY as u128),
                self.window_u_corpus_byte_ns,
            ))
        } else {
            None
        }
    }

    /// Exact integer ratio for daily ingress (`ingress_gb_per_useful_gb / window_days`).
    #[must_use]
    pub const fn ingress_per_day_ratio_pair(&self) -> Option<RatioPairU128> {
        if self.steady_state_daily_rate_applicable {
            Some(RatioPairU128::new(
                (self.window_ingress_bytes as u128) * (NANOS_PER_DAY as u128),
                self.window_u_corpus_byte_ns,
            ))
        } else {
            None
        }
    }

    /// Exact integer ratio for `control_traffic_fraction`.
    #[must_use]
    pub const fn control_traffic_pair(&self) -> RatioPair {
        RatioPair::new(self.window_control_bytes, self.window_total_wire_bytes)
    }

    /// Exact integer ratio for mean `state_bytes_per_host`.
    #[must_use]
    pub const fn state_bytes_per_host_pair(&self) -> RatioPair {
        RatioPair::new(self.total_state_bytes, self.surviving_honest_hosts)
    }

    /// Exact integer ratio for mean `index_entries_per_host`.
    #[must_use]
    pub const fn index_entries_per_host_pair(&self) -> RatioPair {
        RatioPair::new(self.total_index_entries, self.surviving_honest_hosts)
    }

    /// Time-weighted mean durable bytes in decimal gigabytes (`1 GB = 10^9 B`).
    #[must_use]
    pub fn mean_durable_gb(&self) -> f64 {
        ((self.window_durable_byte_ns as f64) / (self.window_duration_ns as f64))
            / BYTES_PER_DECIMAL_GB
    }

    /// Time-weighted mean `U_corpus` in decimal gigabytes (`1 GB = 10^9 B`).
    #[must_use]
    pub fn u_corpus_mean_gb(&self) -> f64 {
        ((self.window_u_corpus_byte_ns as f64) / (self.window_duration_ns as f64))
            / BYTES_PER_DECIMAL_GB
    }

    /// Return `storage_gb_per_useful_gb`.
    #[cfg(test)]
    #[must_use]
    pub fn storage_gb_per_useful_gb(&self) -> f64 {
        self.storage_ratio_pair()
            .as_f64()
            .expect("validated U_corpus > 0")
    }

    /// Return `traffic_gb_per_useful_gb`.
    #[cfg(test)]
    #[must_use]
    pub fn traffic_gb_per_useful_gb(&self) -> f64 {
        self.traffic_ratio_pair()
            .as_f64()
            .expect("validated U_corpus > 0")
    }

    /// Return `traffic_gb_per_useful_gb_per_day` when `window_days >= 0.25`.
    #[cfg(test)]
    #[must_use]
    pub fn traffic_gb_per_useful_gb_per_day(&self) -> Option<f64> {
        self.traffic_per_day_ratio_pair()
            .and_then(RatioPairU128::as_f64)
    }
}

/// Exact integer per-edit outcome preserved as Dimension 4 diagnostics before
/// per-seed and across-seed aggregation (ADR 0008).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditOutcomeRecord {
    pub edit_index: usize,
    pub scheduled_at_ns: u64,
    pub committed: bool,
    pub converged: bool,
    pub k_target: u64,
    /// Exact `|Objects(R2) \ Objects(R1)|` (`None` when uncommitted).
    pub objects_changed: Option<u64>,
    /// Exact raw bytes of newly created R2 objects (`None` when uncommitted).
    pub new_object_bytes: Option<u64>,
    /// Exact honest-host `PeerTransport` `tx` bytes observed during the edit
    /// window (`[t_edit, t_propagated]` if converged, `[t_edit, min(deadline,
    /// t_end)]` if committed & unconverged, `0` if uncommitted).
    pub observed_tx_bytes: u64,
    pub observed_control_tx_bytes: u64,
    pub observed_payload_tx_bytes: u64,
    /// Completed `bytes_sent_per_edit` (`Some(tx)` iff committed & converged;
    /// `None` if uncommitted or unconverged so failed edits never masquerade
    /// as completed or zero-byte edit costs).
    pub bytes_sent_per_edit: Option<u64>,
    /// Exact `t_propagated - t_edit` in nanoseconds (`Some` iff committed &
    /// converged; `None` if uncommitted or unconverged).
    pub propagation_duration_ns: Option<u64>,
}

impl EditOutcomeRecord {
    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut obj = BTreeMap::new();
        obj.insert(
            "bytes_sent_per_edit".to_owned(),
            JsonValue::opt_uint(self.bytes_sent_per_edit),
        );
        obj.insert("committed".to_owned(), JsonValue::Bool(self.committed));
        obj.insert("converged".to_owned(), JsonValue::Bool(self.converged));
        obj.insert(
            "edit_index".to_owned(),
            JsonValue::uint(self.edit_index as u64),
        );
        obj.insert("k_target".to_owned(), JsonValue::uint(self.k_target));
        obj.insert(
            "new_object_bytes".to_owned(),
            JsonValue::opt_uint(self.new_object_bytes),
        );
        obj.insert(
            "objects_changed".to_owned(),
            JsonValue::opt_uint(self.objects_changed),
        );
        obj.insert(
            "observed_control_tx_bytes".to_owned(),
            JsonValue::uint(self.observed_control_tx_bytes),
        );
        obj.insert(
            "observed_payload_tx_bytes".to_owned(),
            JsonValue::uint(self.observed_payload_tx_bytes),
        );
        obj.insert(
            "observed_tx_bytes".to_owned(),
            JsonValue::uint(self.observed_tx_bytes),
        );
        obj.insert(
            "propagation_duration_ns".to_owned(),
            JsonValue::opt_uint(self.propagation_duration_ns),
        );
        obj.insert(
            "scheduled_at_ns".to_owned(),
            JsonValue::uint(self.scheduled_at_ns),
        );
        JsonValue::Object(obj)
    }
}

/// Exact integer ADR 0008 Dimension 4 (Edit Cost) measurements for one seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedEditCost {
    /// Total scheduled edits in this seed (`>= 1`).
    pub scheduled_edit_count: u64,
    /// Number of scheduled edits that locally committed `R2 != R1`.
    pub committed_edit_count: u64,
    /// Number of scheduled edits that committed AND reached `k_target >= 2`
    /// CID-verified flushed copies on distinct honest hosts within
    /// `W_edit_max`.
    pub converged_edit_count: u64,
    /// `true` iff every scheduled edit in this seed committed AND converged.
    pub edit_converged: bool,
    /// Nearest-rank p50 of `|Objects(R2) \ Objects(R1)|` across scheduled
    /// edits (`None` if any scheduled edit is uncommitted).
    pub shards_changed_per_edit_p50: Option<u64>,
    /// Nearest-rank p95 of `|Objects(R2) \ Objects(R1)|` across scheduled
    /// edits (`None` if any scheduled edit is uncommitted).
    pub shards_changed_per_edit_p95: Option<u64>,
    /// Nearest-rank p50 of honest-host `PeerTransport` `tx` bytes from
    /// `t_edit` to `t_propagated` across scheduled edits (`None` if any
    /// scheduled edit is uncommitted or unconverged).
    pub bytes_sent_per_edit_p50: Option<u64>,
    /// Nearest-rank p95 of honest-host `PeerTransport` `tx` bytes from
    /// `t_edit` to `t_propagated` across scheduled edits (`None` if any
    /// scheduled edit is uncommitted or unconverged).
    pub bytes_sent_per_edit_p95: Option<u64>,
    /// Nearest-rank p50 of `t_propagated - t_edit` in exact nanoseconds
    /// (`None` whenever `!edit_converged`).
    pub edit_propagation_time_p50_ns: Option<u64>,
    /// Nearest-rank p95 of `t_propagated - t_edit` in exact nanoseconds
    /// (`None` whenever `!edit_converged`).
    pub edit_propagation_time_p95_ns: Option<u64>,
    /// Per-edit raw counts, bytes, nanoseconds, and outcomes preserved before
    /// per-seed and across-seed aggregation.
    pub per_edit: Vec<EditOutcomeRecord>,
}

impl SeedEditCost {
    /// Compute per-seed Dimension 4 (Edit Cost) metrics from finalized
    /// [`EditWindowTelemetry`] records.
    ///
    /// Rejects empty edit lists, `k_target < 2`, and any committed no-op edit
    /// (`R2 == R1` or `objects_changed == 0`) per ADR 0008. Preserves
    /// uncommitted edits as convergence failures (`edit_converged = false`),
    /// never as no-ops, never dropping failed edits, and never inventing zeros.
    pub fn from_edits(edits: &[EditWindowTelemetry]) -> Result<Self, ScorecardError> {
        if edits.is_empty() {
            return Err(ScorecardError::new(
                "edit cost scoring requires at least one scheduled edit",
            ));
        }

        let mut committed_edit_count = 0u64;
        let mut converged_edit_count = 0u64;
        let mut changed_samples = Vec::with_capacity(edits.len());
        let mut bytes_sent_samples = Vec::with_capacity(edits.len());
        let mut propagation_ns_samples = Vec::with_capacity(edits.len());
        let mut per_edit = Vec::with_capacity(edits.len());

        for edit in edits {
            if edit.k_target < 2 {
                return Err(ScorecardError::new(format!(
                    "invalid edit cost benchmark: edit[{}] has k_target={} < 2 (ADR 0008)",
                    edit.edit_index, edit.k_target
                )));
            }
            if edit.bytes_sent_per_edit != edit.window_wire.total_tx_bytes() {
                return Err(ScorecardError::new(format!(
                    "inconsistent edit[{}] telemetry: bytes_sent_per_edit ({}) != window_wire.total_tx_bytes() ({})",
                    edit.edit_index,
                    edit.bytes_sent_per_edit,
                    edit.window_wire.total_tx_bytes()
                )));
            }

            if edit.committed {
                let (Some(prev_cid), Some(new_cid)) = (&edit.previous_root_cid, &edit.new_root_cid)
                else {
                    return Err(ScorecardError::new(format!(
                        "invalid edit cost telemetry: committed edit[{}] is missing previous_root_cid or new_root_cid",
                        edit.edit_index
                    )));
                };
                if prev_cid == new_cid || edit.objects_changed == 0 {
                    return Err(ScorecardError::new(format!(
                        "invalid edit cost benchmark: edit[{}] committed a no-op (R2 == R1, objects_changed={}; ADR 0008 requires R2 != R1)",
                        edit.edit_index, edit.objects_changed
                    )));
                }
                committed_edit_count = committed_edit_count.saturating_add(1);
                changed_samples.push(edit.objects_changed);

                if edit.converged {
                    let Some(prop_ns) = edit.propagation_duration_ns else {
                        return Err(ScorecardError::new(format!(
                            "inconsistent edit[{}] telemetry: converged=true with missing propagation_duration_ns",
                            edit.edit_index
                        )));
                    };
                    converged_edit_count = converged_edit_count.saturating_add(1);
                    bytes_sent_samples.push(edit.bytes_sent_per_edit);
                    propagation_ns_samples.push(prop_ns);
                    per_edit.push(EditOutcomeRecord {
                        edit_index: edit.edit_index,
                        scheduled_at_ns: edit.scheduled_at_ns,
                        committed: true,
                        converged: true,
                        k_target: edit.k_target as u64,
                        objects_changed: Some(edit.objects_changed),
                        new_object_bytes: Some(edit.new_object_bytes),
                        observed_tx_bytes: edit.bytes_sent_per_edit,
                        observed_control_tx_bytes: edit.window_wire.control_tx_bytes,
                        observed_payload_tx_bytes: edit.window_wire.payload_tx_bytes,
                        bytes_sent_per_edit: Some(edit.bytes_sent_per_edit),
                        propagation_duration_ns: Some(prop_ns),
                    });
                } else {
                    if edit.propagation_duration_ns.is_some() {
                        return Err(ScorecardError::new(format!(
                            "inconsistent edit[{}] telemetry: converged=false with non-null propagation_duration_ns",
                            edit.edit_index
                        )));
                    }
                    per_edit.push(EditOutcomeRecord {
                        edit_index: edit.edit_index,
                        scheduled_at_ns: edit.scheduled_at_ns,
                        committed: true,
                        converged: false,
                        k_target: edit.k_target as u64,
                        objects_changed: Some(edit.objects_changed),
                        new_object_bytes: Some(edit.new_object_bytes),
                        observed_tx_bytes: edit.bytes_sent_per_edit,
                        observed_control_tx_bytes: edit.window_wire.control_tx_bytes,
                        observed_payload_tx_bytes: edit.window_wire.payload_tx_bytes,
                        bytes_sent_per_edit: None,
                        propagation_duration_ns: None,
                    });
                }
            } else {
                if edit.converged || edit.propagation_duration_ns.is_some() {
                    return Err(ScorecardError::new(format!(
                        "inconsistent edit[{}] telemetry: uncommitted edit cannot be converged",
                        edit.edit_index
                    )));
                }
                // Preserve uncommitted edits as convergence failures, never
                // rejecting them as committed no-ops and never inventing zeros.
                per_edit.push(EditOutcomeRecord {
                    edit_index: edit.edit_index,
                    scheduled_at_ns: edit.scheduled_at_ns,
                    committed: false,
                    converged: false,
                    k_target: edit.k_target as u64,
                    objects_changed: None,
                    new_object_bytes: None,
                    observed_tx_bytes: edit.bytes_sent_per_edit,
                    observed_control_tx_bytes: edit.window_wire.control_tx_bytes,
                    observed_payload_tx_bytes: edit.window_wire.payload_tx_bytes,
                    bytes_sent_per_edit: None,
                    propagation_duration_ns: None,
                });
            }
        }

        let scheduled_edit_count = edits.len() as u64;
        let all_committed = committed_edit_count == scheduled_edit_count;
        let edit_converged = converged_edit_count == scheduled_edit_count;

        let (shards_changed_per_edit_p50, shards_changed_per_edit_p95) = if all_committed {
            (
                nearest_rank_u64(&changed_samples, 50),
                nearest_rank_u64(&changed_samples, 95),
            )
        } else {
            (None, None)
        };

        let (
            bytes_sent_per_edit_p50,
            bytes_sent_per_edit_p95,
            edit_propagation_time_p50_ns,
            edit_propagation_time_p95_ns,
        ) = if edit_converged {
            (
                nearest_rank_u64(&bytes_sent_samples, 50),
                nearest_rank_u64(&bytes_sent_samples, 95),
                nearest_rank_u64(&propagation_ns_samples, 50),
                nearest_rank_u64(&propagation_ns_samples, 95),
            )
        } else {
            (None, None, None, None)
        };

        Ok(Self {
            scheduled_edit_count,
            committed_edit_count,
            converged_edit_count,
            edit_converged,
            shards_changed_per_edit_p50,
            shards_changed_per_edit_p95,
            bytes_sent_per_edit_p50,
            bytes_sent_per_edit_p95,
            edit_propagation_time_p50_ns,
            edit_propagation_time_p95_ns,
            per_edit,
        })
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
    pub fn to_json_map(&self, per_seed_field: &str) -> BTreeMap<String, JsonValue> {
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
        obj
    }

    #[must_use]
    pub fn to_json(&self, per_seed_field: &str) -> JsonValue {
        JsonValue::Object(self.to_json_map(per_seed_field))
    }
}

/// Exact overflow-free 256-bit product `(hi, lo)` of two `u128` integers.
#[must_use]
const fn mul_u128_wide(x: u128, y: u128) -> (u128, u128) {
    let x_lo = (x as u64) as u128;
    let x_hi = x >> 64;
    let y_lo = (y as u64) as u128;
    let y_hi = y >> 64;

    let lo_lo = x_lo * y_lo;
    let hi_lo = x_hi * y_lo;
    let lo_hi = x_lo * y_hi;
    let hi_hi = x_hi * y_hi;

    let cross = (lo_lo >> 64) + ((hi_lo as u64) as u128) + ((lo_hi as u64) as u128);
    let lo = ((lo_lo as u64) as u128) | (cross << 64);
    let hi = hi_hi + (hi_lo >> 64) + (lo_hi >> 64) + (cross >> 64);
    (hi, lo)
}

/// Exact 128-bit integer ratio `(numerator, denominator)` used for
/// overflow-free across-seed ordering of byte-nanosecond integrals
/// (`storage_gb_per_useful_gb`, `traffic_gb_per_useful_gb`, and
/// `traffic_gb_per_useful_gb_per_day`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RatioPairU128 {
    pub numerator: u128,
    pub denominator: u128,
}

impl RatioPairU128 {
    #[must_use]
    pub const fn new(numerator: u128, denominator: u128) -> Self {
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

    #[must_use]
    pub const fn cmp_valid(self, other: Self) -> Ordering {
        let lhs = mul_u128_wide(self.numerator, other.denominator);
        let rhs = mul_u128_wide(other.numerator, self.denominator);
        if lhs.0 < rhs.0 {
            Ordering::Less
        } else if lhs.0 > rhs.0 {
            Ordering::Greater
        } else if lhs.1 < rhs.1 {
            Ordering::Less
        } else if lhs.1 > rhs.1 {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }
}

/// Across-seed summary for a 128-bit integer ratio metric (`storage_gb_per_useful_gb`,
/// `traffic_gb_per_useful_gb`, `traffic_gb_per_useful_gb_per_day`).
#[derive(Clone, Debug, PartialEq)]
pub struct WideRatioMetricSummary {
    pub median: Option<f64>,
    pub p25: Option<f64>,
    pub p75: Option<f64>,
    pub worst: Option<f64>,
    pub unmeasurable: bool,
    pub per_seed_pairs: Vec<RatioPairU128>,
}

impl WideRatioMetricSummary {
    /// Summarize a **lower-is-better** 128-bit ratio. Undefined ratios
    /// (`denominator == 0`) sort as `+infinity` (worst).
    #[must_use]
    pub fn lower_is_better(per_seed_pairs: Vec<RatioPairU128>) -> Self {
        let mut sorted: Vec<Option<RatioPairU128>> = per_seed_pairs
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
                sorted[nearest_rank_index(n, 25)].and_then(RatioPairU128::as_f64),
                sorted[nearest_rank_index(n, 50)].and_then(RatioPairU128::as_f64),
                sorted[nearest_rank_index(n, 75)].and_then(RatioPairU128::as_f64),
                sorted[n - 1].and_then(RatioPairU128::as_f64),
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
    pub fn to_json_map(&self, per_seed_field: &str) -> BTreeMap<String, JsonValue> {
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
                            JsonValue::uint128(p.numerator),
                            JsonValue::uint128(p.denominator),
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
        obj
    }

    #[must_use]
    pub fn to_json(&self, per_seed_field: &str) -> JsonValue {
        JsonValue::Object(self.to_json_map(per_seed_field))
    }
}

/// Across-seed duration summary displayed in virtual seconds (`median`, `p25`,
/// `p75`, `worst`) alongside exact raw integer nanoseconds (`*_ns`).
#[derive(Clone, Debug, PartialEq)]
pub struct DurationSecondsMetricSummary {
    pub median_ns: Option<u64>,
    pub p25_ns: Option<u64>,
    pub p75_ns: Option<u64>,
    pub worst_ns: Option<u64>,
    pub unmeasurable: bool,
    pub per_seed_ns: Vec<Option<u64>>,
}

impl DurationSecondsMetricSummary {
    /// Summarize lower-is-better per-seed nanosecond durations (`None` sorts as
    /// `+infinity` so an unrecovered seed always surfaces in `worst`).
    #[must_use]
    pub fn from_per_seed(per_seed_ns: Vec<Option<u64>>) -> Self {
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

        Self {
            median_ns,
            p25_ns,
            p75_ns,
            worst_ns,
            unmeasurable: median_ns.is_none(),
            per_seed_ns,
        }
    }

    #[must_use]
    pub fn to_json_map(&self) -> BTreeMap<String, JsonValue> {
        let mut obj = BTreeMap::new();
        obj.insert(
            "median".to_owned(),
            JsonValue::opt_float(self.median_ns.map(nanos_to_secs)),
        );
        obj.insert("median_ns".to_owned(), JsonValue::opt_uint(self.median_ns));
        obj.insert(
            "p25".to_owned(),
            JsonValue::opt_float(self.p25_ns.map(nanos_to_secs)),
        );
        obj.insert("p25_ns".to_owned(), JsonValue::opt_uint(self.p25_ns));
        obj.insert(
            "p75".to_owned(),
            JsonValue::opt_float(self.p75_ns.map(nanos_to_secs)),
        );
        obj.insert("p75_ns".to_owned(), JsonValue::opt_uint(self.p75_ns));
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
            JsonValue::opt_float(self.worst_ns.map(nanos_to_secs)),
        );
        obj.insert("worst_ns".to_owned(), JsonValue::opt_uint(self.worst_ns));
        obj
    }
}

/// Aggregated multi-seed ADR 0008 Dimension 2 (Durability) report.
#[derive(Clone, Debug, PartialEq)]
pub struct DurabilityReport {
    pub data_loss_fraction: RatioMetricSummary,
    pub recovery_time_s: DurationSecondsMetricSummary,
    pub time_below_k2_s: DurationSecondsMetricSummary,
    pub recovery_completed: bool,
    pub per_seed_recovery_completed: Vec<bool>,
    pub recovery_scope: RecoveryScope,
    pub per_seed_recovery_scope: Vec<RecoveryScope>,
    pub unrestored_object_fraction: RatioMetricSummary,
    pub pre_depart_bytes_per_seed: Vec<u64>,
    pub verifiable_surviving_bytes_per_seed: Vec<u64>,
    pub permanently_lost_objects_per_seed: Vec<u64>,
    pub recoverable_objects_per_seed: Vec<u64>,
    pub unrestored_objects_per_seed: Vec<u64>,
    pub configured_k_target_per_seed: Vec<u64>,
    pub effective_k_target_per_seed: Vec<u64>,
    pub departed_host_count_per_seed: Vec<u64>,
    pub departed_original_publisher_per_seed: Vec<bool>,
    pub departure_waves_per_seed: Vec<u64>,
}

impl DurabilityReport {
    #[must_use]
    pub fn from_per_seed(seeds: &[&SeedDurability]) -> Self {
        let data_loss_fraction = RatioMetricSummary::lower_is_better(
            seeds
                .iter()
                .map(|d| RatioPair::new(d.lost_bytes, d.pre_depart_bytes))
                .collect(),
        );
        let recovery_time_s = DurationSecondsMetricSummary::from_per_seed(
            seeds.iter().map(|d| d.recovery_time_ns).collect(),
        );
        let time_below_k2_s = DurationSecondsMetricSummary::from_per_seed(
            seeds.iter().map(|d| d.time_below_k2_ns).collect(),
        );
        let per_seed_recovery_completed: Vec<bool> =
            seeds.iter().map(|d| d.recovery_completed).collect();
        let recovery_completed = !per_seed_recovery_completed.is_empty()
            && per_seed_recovery_completed.iter().all(|&c| c);
        let per_seed_recovery_scope: Vec<RecoveryScope> =
            seeds.iter().map(|d| d.recovery_scope).collect();
        let recovery_scope = if per_seed_recovery_scope.contains(&RecoveryScope::PartialAfterLoss) {
            RecoveryScope::PartialAfterLoss
        } else {
            RecoveryScope::Full
        };
        let unrestored_object_fraction = RatioMetricSummary::lower_is_better(
            seeds
                .iter()
                .map(|d| RatioPair::new(d.unrestored_objects_at_deadline, d.recoverable_objects))
                .collect(),
        );

        Self {
            data_loss_fraction,
            recovery_time_s,
            time_below_k2_s,
            recovery_completed,
            per_seed_recovery_completed,
            recovery_scope,
            per_seed_recovery_scope,
            unrestored_object_fraction,
            pre_depart_bytes_per_seed: seeds.iter().map(|d| d.pre_depart_bytes).collect(),
            verifiable_surviving_bytes_per_seed: seeds
                .iter()
                .map(|d| d.verifiable_surviving_bytes)
                .collect(),
            permanently_lost_objects_per_seed: seeds
                .iter()
                .map(|d| d.permanently_lost_objects)
                .collect(),
            recoverable_objects_per_seed: seeds.iter().map(|d| d.recoverable_objects).collect(),
            unrestored_objects_per_seed: seeds
                .iter()
                .map(|d| d.unrestored_objects_at_deadline)
                .collect(),
            configured_k_target_per_seed: seeds.iter().map(|d| d.configured_k_target).collect(),
            effective_k_target_per_seed: seeds.iter().map(|d| d.effective_k_target).collect(),
            departed_host_count_per_seed: seeds.iter().map(|d| d.departed_host_count).collect(),
            departed_original_publisher_per_seed: seeds
                .iter()
                .map(|d| d.departed_original_publisher)
                .collect(),
            departure_waves_per_seed: seeds.iter().map(|d| d.departure_wave_count).collect(),
        }
    }

    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut recovery_time_map = self.recovery_time_s.to_json_map();
        recovery_time_map.insert(
            "per_seed_recovery_completed".to_owned(),
            JsonValue::Array(
                self.per_seed_recovery_completed
                    .iter()
                    .copied()
                    .map(JsonValue::Bool)
                    .collect(),
            ),
        );
        recovery_time_map.insert(
            "per_seed_recovery_scope".to_owned(),
            JsonValue::Array(
                self.per_seed_recovery_scope
                    .iter()
                    .map(|s| JsonValue::string(s.as_str()))
                    .collect(),
            ),
        );
        recovery_time_map.insert(
            "recovery_completed".to_owned(),
            JsonValue::Bool(self.recovery_completed),
        );
        recovery_time_map.insert(
            "recovery_scope".to_owned(),
            JsonValue::string(self.recovery_scope.as_str()),
        );

        let mut time_below_k2_map = self.time_below_k2_s.to_json_map();
        time_below_k2_map.insert(
            "per_seed_recovery_scope".to_owned(),
            JsonValue::Array(
                self.per_seed_recovery_scope
                    .iter()
                    .map(|s| JsonValue::string(s.as_str()))
                    .collect(),
            ),
        );
        time_below_k2_map.insert(
            "recovery_scope".to_owned(),
            JsonValue::string(self.recovery_scope.as_str()),
        );

        let mut metrics = BTreeMap::new();
        metrics.insert(
            "data_loss_fraction".to_owned(),
            self.data_loss_fraction.to_json("per_seed_bytes"),
        );
        metrics.insert(
            "recovery_time_s".to_owned(),
            JsonValue::Object(recovery_time_map),
        );
        metrics.insert(
            "time_below_k2_s".to_owned(),
            JsonValue::Object(time_below_k2_map),
        );

        let mut diagnostics = BTreeMap::new();
        diagnostics.insert(
            "configured_k_target_per_seed".to_owned(),
            JsonValue::Array(
                self.configured_k_target_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "departed_host_count_per_seed".to_owned(),
            JsonValue::Array(
                self.departed_host_count_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "departed_original_publisher_per_seed".to_owned(),
            JsonValue::Array(
                self.departed_original_publisher_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::Bool)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "departure_waves_per_seed".to_owned(),
            JsonValue::Array(
                self.departure_waves_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "effective_k_target_per_seed".to_owned(),
            JsonValue::Array(
                self.effective_k_target_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "permanently_lost_objects_per_seed".to_owned(),
            JsonValue::Array(
                self.permanently_lost_objects_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "pre_depart_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.pre_depart_bytes_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "recoverable_objects_per_seed".to_owned(),
            JsonValue::Array(
                self.recoverable_objects_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "unrestored_object_fraction".to_owned(),
            self.unrestored_object_fraction.to_json("per_seed_counts"),
        );
        diagnostics.insert(
            "unrestored_objects_per_seed".to_owned(),
            JsonValue::Array(
                self.unrestored_objects_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "verifiable_surviving_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.verifiable_surviving_bytes_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );

        let mut dim = BTreeMap::new();
        dim.insert("diagnostics".to_owned(), JsonValue::Object(diagnostics));
        dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
        dim.insert(
            "recovery_completed".to_owned(),
            JsonValue::Bool(self.recovery_completed),
        );
        dim.insert(
            "recovery_scope".to_owned(),
            JsonValue::string(self.recovery_scope.as_str()),
        );
        dim.insert("status".to_owned(), JsonValue::string("active"));
        JsonValue::Object(dim)
    }
}

/// Across-seed Hosting Cost traffic summary pairing total (`tx + rx`) wire
/// ratios with separate `egress` (`tx`) and `ingress` (`rx`) breakdowns
/// (ADR 0008 Dimension 3).
#[derive(Clone, Debug, PartialEq)]
pub struct TrafficMetricSummary {
    pub total: WideRatioMetricSummary,
    pub egress: WideRatioMetricSummary,
    pub ingress: WideRatioMetricSummary,
    pub per_seed_wire_bytes: Vec<u64>,
    pub per_seed_egress_bytes: Vec<u64>,
    pub per_seed_ingress_bytes: Vec<u64>,
}

impl TrafficMetricSummary {
    #[must_use]
    pub fn to_json_map(&self) -> BTreeMap<String, JsonValue> {
        let mut egress_map = self.egress.to_json_map("per_seed_byte_ns");
        egress_map.insert(
            "per_seed_bytes".to_owned(),
            JsonValue::Array(
                self.per_seed_egress_bytes
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );

        let mut ingress_map = self.ingress.to_json_map("per_seed_byte_ns");
        ingress_map.insert(
            "per_seed_bytes".to_owned(),
            JsonValue::Array(
                self.per_seed_ingress_bytes
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );

        let mut obj = self.total.to_json_map("per_seed_byte_ns");
        obj.insert("egress".to_owned(), JsonValue::Object(egress_map));
        obj.insert("ingress".to_owned(), JsonValue::Object(ingress_map));
        obj.insert(
            "per_seed_wire_bytes".to_owned(),
            JsonValue::Array(
                self.per_seed_wire_bytes
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        obj
    }

    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        JsonValue::Object(self.to_json_map())
    }
}

/// Across-seed wire breakdown for an isolated sub-window (`repair_window_traffic`
/// or `steady_state_traffic`), pairing exact `TrafficMetricSummary` ratios with
/// control-vs.-payload byte totals and optional per-wave raw deltas.
#[derive(Clone, Debug, PartialEq)]
pub struct TrafficWindowBreakdown {
    pub traffic: TrafficMetricSummary,
    pub per_seed_control_bytes: Vec<u64>,
    pub per_seed_payload_bytes: Vec<u64>,
    pub per_seed_waves: Option<Vec<Vec<WireByteSplit>>>,
}

impl TrafficWindowBreakdown {
    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut obj = self.traffic.to_json_map();
        obj.insert(
            "per_seed_control_bytes".to_owned(),
            JsonValue::Array(
                self.per_seed_control_bytes
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        obj.insert(
            "per_seed_payload_bytes".to_owned(),
            JsonValue::Array(
                self.per_seed_payload_bytes
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        if let Some(waves_per_seed) = &self.per_seed_waves {
            obj.insert(
                "per_seed_waves".to_owned(),
                JsonValue::Array(
                    waves_per_seed
                        .iter()
                        .map(|waves| {
                            JsonValue::Array(
                                waves
                                    .iter()
                                    .map(|w| {
                                        let mut m = BTreeMap::new();
                                        m.insert(
                                            "control_rx_bytes".to_owned(),
                                            JsonValue::uint(w.control_rx_bytes),
                                        );
                                        m.insert(
                                            "control_tx_bytes".to_owned(),
                                            JsonValue::uint(w.control_tx_bytes),
                                        );
                                        m.insert(
                                            "egress_bytes".to_owned(),
                                            JsonValue::uint(w.total_tx_bytes()),
                                        );
                                        m.insert(
                                            "ingress_bytes".to_owned(),
                                            JsonValue::uint(w.total_rx_bytes()),
                                        );
                                        m.insert(
                                            "payload_rx_bytes".to_owned(),
                                            JsonValue::uint(w.payload_rx_bytes),
                                        );
                                        m.insert(
                                            "payload_tx_bytes".to_owned(),
                                            JsonValue::uint(w.payload_tx_bytes),
                                        );
                                        m.insert(
                                            "total_wire_bytes".to_owned(),
                                            JsonValue::uint(w.total_wire_bytes()),
                                        );
                                        JsonValue::Object(m)
                                    })
                                    .collect(),
                            )
                        })
                        .collect(),
                ),
            );
        }
        JsonValue::Object(obj)
    }
}

/// Across-seed summary for per-host protocol state diagnostics
/// (`state_bytes_per_host` and `index_entries_per_host`, ADR 0008 Dimension 3).
#[derive(Clone, Debug, PartialEq)]
pub struct ProtocolStateMetricSummary {
    pub summary: RatioMetricSummary,
    pub per_seed_p50: Vec<Option<u64>>,
    pub per_seed_max: Vec<u64>,
}

impl ProtocolStateMetricSummary {
    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut obj = self.summary.to_json_map("per_seed_counts");
        obj.insert(
            "per_seed_max".to_owned(),
            JsonValue::Array(
                self.per_seed_max
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        obj.insert(
            "per_seed_p50".to_owned(),
            JsonValue::Array(
                self.per_seed_p50
                    .iter()
                    .copied()
                    .map(JsonValue::opt_uint)
                    .collect(),
            ),
        );
        JsonValue::Object(obj)
    }
}

/// Aggregated multi-seed logical-vs.-physical edition-retirement diagnostics
/// surfaced under `hosting_cost.diagnostics.edition_retirements` (ADR 0008
/// Dimension 3 Hosting Cost).
#[derive(Clone, Debug, PartialEq)]
pub struct EditionRetirementDiagnosticsReport {
    pub total_objects_deleted: ScalarU64MetricSummary,
    pub total_bytes_reclaimed: ScalarU64MetricSummary,
    pub total_remaining_orphaned_bytes: ScalarU64MetricSummary,
    pub post_grace_storage_gb_per_useful_gb: WideRatioMetricSummary,
    pub post_grace_start_ns_per_seed: Vec<u64>,
    pub post_grace_duration_ns_per_seed: Vec<u64>,
    pub per_seed_events: Vec<Vec<EditionRetirementTelemetry>>,
}

impl EditionRetirementDiagnosticsReport {
    /// Aggregate per-seed retirement diagnostics across seeds. Returns `None`
    /// when no seed executed any edition-retirement event.
    #[must_use]
    pub fn from_per_seed(seeds: &[&SeedHostingCost]) -> Option<Self> {
        if seeds.iter().all(|s| s.edition_retirements.is_none()) {
            return None;
        }
        let total_objects_deleted = ScalarU64MetricSummary::higher_is_better(
            seeds
                .iter()
                .map(|s| {
                    Some(
                        s.edition_retirements
                            .as_ref()
                            .map_or(0, |r| r.total_objects_deleted),
                    )
                })
                .collect(),
        );
        let total_bytes_reclaimed = ScalarU64MetricSummary::higher_is_better(
            seeds
                .iter()
                .map(|s| {
                    Some(
                        s.edition_retirements
                            .as_ref()
                            .map_or(0, |r| r.total_bytes_reclaimed),
                    )
                })
                .collect(),
        );
        let total_remaining_orphaned_bytes = ScalarU64MetricSummary::from_per_seed(
            seeds
                .iter()
                .map(|s| {
                    Some(
                        s.edition_retirements
                            .as_ref()
                            .map_or(0, |r| r.total_remaining_orphaned_bytes),
                    )
                })
                .collect(),
        );
        let post_grace_storage_gb_per_useful_gb = WideRatioMetricSummary::lower_is_better(
            seeds
                .iter()
                .map(|s| {
                    s.edition_retirements.as_ref().map_or(
                        RatioPairU128::new(0, 0),
                        SeedEditionRetirementDiagnostics::post_grace_storage_ratio_pair,
                    )
                })
                .collect(),
        );
        let post_grace_start_ns_per_seed = seeds
            .iter()
            .map(|s| {
                s.edition_retirements
                    .as_ref()
                    .map_or(0, |r| r.post_grace_start_ns)
            })
            .collect();
        let post_grace_duration_ns_per_seed = seeds
            .iter()
            .map(|s| {
                s.edition_retirements
                    .as_ref()
                    .map_or(0, |r| r.post_grace_duration_ns)
            })
            .collect();
        let per_seed_events = seeds
            .iter()
            .map(|s| {
                s.edition_retirements
                    .as_ref()
                    .map_or_else(Vec::new, |r| r.events.clone())
            })
            .collect();

        Some(Self {
            total_objects_deleted,
            total_bytes_reclaimed,
            total_remaining_orphaned_bytes,
            post_grace_storage_gb_per_useful_gb,
            post_grace_start_ns_per_seed,
            post_grace_duration_ns_per_seed,
            per_seed_events,
        })
    }

    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut obj = BTreeMap::new();
        obj.insert(
            "per_seed_events".to_owned(),
            JsonValue::Array(
                self.per_seed_events
                    .iter()
                    .map(|events| {
                        JsonValue::Array(
                            events
                                .iter()
                                .map(|ev| {
                                    let mut m = BTreeMap::new();
                                    m.insert(
                                        "edition_index".to_owned(),
                                        JsonValue::uint(ev.edition_index as u64),
                                    );
                                    m.insert(
                                        "grace_boundary_ns".to_owned(),
                                        JsonValue::uint(ev.grace_boundary_ns()),
                                    );
                                    m.insert(
                                        "grace_period_ns".to_owned(),
                                        JsonValue::uint(ev.grace_period_ns),
                                    );
                                    m.insert(
                                        "hosts_deferred_incomplete".to_owned(),
                                        JsonValue::uint(ev.hosts_deferred_incomplete),
                                    );
                                    m.insert(
                                        "hosts_retired".to_owned(),
                                        JsonValue::uint(ev.hosts_retired),
                                    );
                                    m.insert(
                                        "hosts_skipped_offline".to_owned(),
                                        JsonValue::uint(ev.hosts_skipped_offline),
                                    );
                                    m.insert("mode".to_owned(), JsonValue::string(ev.mode_str()));
                                    m.insert(
                                        "retirement_index".to_owned(),
                                        JsonValue::uint(ev.retirement_index as u64),
                                    );
                                    m.insert(
                                        "t_retire_ns".to_owned(),
                                        JsonValue::uint(ev.t_retire_ns),
                                    );
                                    m.insert(
                                        "total_bytes_reclaimed".to_owned(),
                                        JsonValue::uint(ev.total_bytes_reclaimed),
                                    );
                                    m.insert(
                                        "total_objects_deleted".to_owned(),
                                        JsonValue::uint(ev.total_objects_deleted),
                                    );
                                    m.insert(
                                        "total_remaining_orphaned_bytes".to_owned(),
                                        JsonValue::uint(ev.total_remaining_orphaned_bytes),
                                    );
                                    m.insert(
                                        "u_corpus_drop_at_ns".to_owned(),
                                        JsonValue::opt_uint(ev.u_corpus_drop_at_ns),
                                    );
                                    JsonValue::Object(m)
                                })
                                .collect(),
                        )
                    })
                    .collect(),
            ),
        );
        obj.insert(
            "post_grace_duration_ns_per_seed".to_owned(),
            JsonValue::Array(
                self.post_grace_duration_ns_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        obj.insert(
            "post_grace_start_ns_per_seed".to_owned(),
            JsonValue::Array(
                self.post_grace_start_ns_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        obj.insert(
            "post_grace_storage_gb_per_useful_gb".to_owned(),
            self.post_grace_storage_gb_per_useful_gb
                .to_json("per_seed_byte_ns"),
        );
        obj.insert(
            "total_bytes_reclaimed".to_owned(),
            JsonValue::Object(
                self.total_bytes_reclaimed
                    .to_json_map("per_seed_bytes", "bytes"),
            ),
        );
        obj.insert(
            "total_objects_deleted".to_owned(),
            JsonValue::Object(
                self.total_objects_deleted
                    .to_json_map("per_seed_counts", "count"),
            ),
        );
        obj.insert(
            "total_remaining_orphaned_bytes".to_owned(),
            JsonValue::Object(
                self.total_remaining_orphaned_bytes
                    .to_json_map("per_seed_bytes", "bytes"),
            ),
        );
        JsonValue::Object(obj)
    }
}

/// Aggregated multi-seed ADR 0008 Dimension 3 (Hosting Cost) report.
#[derive(Clone, Debug, PartialEq)]
pub struct HostingCostReport {
    pub window_duration_ns: u64,
    pub steady_state_daily_rate_applicable: bool,
    pub storage_gb_per_useful_gb: WideRatioMetricSummary,
    pub traffic_gb_per_useful_gb: TrafficMetricSummary,
    pub traffic_gb_per_useful_gb_per_day: Option<TrafficMetricSummary>,
    pub repair_window_traffic: TrafficWindowBreakdown,
    pub steady_state_traffic: TrafficWindowBreakdown,
    pub control_traffic_fraction: RatioMetricSummary,
    pub state_bytes_per_host: ProtocolStateMetricSummary,
    pub index_entries_per_host: ProtocolStateMetricSummary,
    pub edition_retirements: Option<EditionRetirementDiagnosticsReport>,
    pub u_corpus_at_warm_bytes_per_seed: Vec<u64>,
    pub u_corpus_at_end_bytes_per_seed: Vec<u64>,
    pub u_corpus_mean_gb_per_seed: Vec<f64>,
    pub mean_durable_gb_per_seed: Vec<f64>,
    pub window_egress_bytes_per_seed: Vec<u64>,
    pub window_ingress_bytes_per_seed: Vec<u64>,
    pub window_control_bytes_per_seed: Vec<u64>,
    pub window_payload_bytes_per_seed: Vec<u64>,
    pub durable_storage_samples_per_seed: Vec<u64>,
}

impl HostingCostReport {
    #[must_use]
    pub fn from_per_seed(seeds: &[&SeedHostingCost]) -> Self {
        let window_duration_ns = seeds.first().map_or(0, |s| s.window_duration_ns);
        let steady_state_daily_rate_applicable =
            !seeds.is_empty() && seeds.iter().all(|s| s.steady_state_daily_rate_applicable);

        let storage_gb_per_useful_gb = WideRatioMetricSummary::lower_is_better(
            seeds.iter().map(|s| s.storage_ratio_pair()).collect(),
        );

        let per_seed_wire_bytes: Vec<u64> =
            seeds.iter().map(|s| s.window_total_wire_bytes).collect();
        let per_seed_egress_bytes: Vec<u64> = seeds.iter().map(|s| s.window_egress_bytes).collect();
        let per_seed_ingress_bytes: Vec<u64> =
            seeds.iter().map(|s| s.window_ingress_bytes).collect();

        let traffic_gb_per_useful_gb = TrafficMetricSummary {
            total: WideRatioMetricSummary::lower_is_better(
                seeds.iter().map(|s| s.traffic_ratio_pair()).collect(),
            ),
            egress: WideRatioMetricSummary::lower_is_better(
                seeds.iter().map(|s| s.egress_ratio_pair()).collect(),
            ),
            ingress: WideRatioMetricSummary::lower_is_better(
                seeds.iter().map(|s| s.ingress_ratio_pair()).collect(),
            ),
            per_seed_wire_bytes: per_seed_wire_bytes.clone(),
            per_seed_egress_bytes: per_seed_egress_bytes.clone(),
            per_seed_ingress_bytes: per_seed_ingress_bytes.clone(),
        };

        let traffic_gb_per_useful_gb_per_day = if steady_state_daily_rate_applicable {
            Some(TrafficMetricSummary {
                total: WideRatioMetricSummary::lower_is_better(
                    seeds
                        .iter()
                        .map(|s| {
                            s.traffic_per_day_ratio_pair()
                                .expect("steady-state daily rate verified applicable")
                        })
                        .collect(),
                ),
                egress: WideRatioMetricSummary::lower_is_better(
                    seeds
                        .iter()
                        .map(|s| {
                            s.egress_per_day_ratio_pair()
                                .expect("steady-state daily rate verified applicable")
                        })
                        .collect(),
                ),
                ingress: WideRatioMetricSummary::lower_is_better(
                    seeds
                        .iter()
                        .map(|s| {
                            s.ingress_per_day_ratio_pair()
                                .expect("steady-state daily rate verified applicable")
                        })
                        .collect(),
                ),
                per_seed_wire_bytes,
                per_seed_egress_bytes: per_seed_egress_bytes.clone(),
                per_seed_ingress_bytes: per_seed_ingress_bytes.clone(),
            })
        } else {
            None
        };

        let repair_window_traffic = TrafficWindowBreakdown {
            traffic: TrafficMetricSummary {
                total: WideRatioMetricSummary::lower_is_better(
                    seeds
                        .iter()
                        .map(|s| s.repair_traffic_ratio_pair())
                        .collect(),
                ),
                egress: WideRatioMetricSummary::lower_is_better(
                    seeds.iter().map(|s| s.repair_egress_ratio_pair()).collect(),
                ),
                ingress: WideRatioMetricSummary::lower_is_better(
                    seeds
                        .iter()
                        .map(|s| s.repair_ingress_ratio_pair())
                        .collect(),
                ),
                per_seed_wire_bytes: seeds
                    .iter()
                    .map(|s| s.repair_window_total_wire_bytes)
                    .collect(),
                per_seed_egress_bytes: seeds.iter().map(|s| s.repair_window_egress_bytes).collect(),
                per_seed_ingress_bytes: seeds
                    .iter()
                    .map(|s| s.repair_window_ingress_bytes)
                    .collect(),
            },
            per_seed_control_bytes: seeds
                .iter()
                .map(|s| s.repair_window_control_bytes)
                .collect(),
            per_seed_payload_bytes: seeds
                .iter()
                .map(|s| s.repair_window_payload_bytes)
                .collect(),
            per_seed_waves: Some(
                seeds
                    .iter()
                    .map(|s| s.per_wave_repair_wire.clone())
                    .collect(),
            ),
        };

        let steady_state_traffic = TrafficWindowBreakdown {
            traffic: TrafficMetricSummary {
                total: WideRatioMetricSummary::lower_is_better(
                    seeds
                        .iter()
                        .map(|s| s.steady_state_traffic_ratio_pair())
                        .collect(),
                ),
                egress: WideRatioMetricSummary::lower_is_better(
                    seeds
                        .iter()
                        .map(|s| s.steady_state_egress_ratio_pair())
                        .collect(),
                ),
                ingress: WideRatioMetricSummary::lower_is_better(
                    seeds
                        .iter()
                        .map(|s| s.steady_state_ingress_ratio_pair())
                        .collect(),
                ),
                per_seed_wire_bytes: seeds
                    .iter()
                    .map(|s| s.steady_state_total_wire_bytes)
                    .collect(),
                per_seed_egress_bytes: seeds.iter().map(|s| s.steady_state_egress_bytes).collect(),
                per_seed_ingress_bytes: seeds
                    .iter()
                    .map(|s| s.steady_state_ingress_bytes)
                    .collect(),
            },
            per_seed_control_bytes: seeds.iter().map(|s| s.steady_state_control_bytes).collect(),
            per_seed_payload_bytes: seeds.iter().map(|s| s.steady_state_payload_bytes).collect(),
            per_seed_waves: None,
        };

        let control_traffic_fraction = RatioMetricSummary::lower_is_better(
            seeds.iter().map(|s| s.control_traffic_pair()).collect(),
        );

        let state_bytes_per_host = ProtocolStateMetricSummary {
            summary: RatioMetricSummary::lower_is_better(
                seeds
                    .iter()
                    .map(|s| s.state_bytes_per_host_pair())
                    .collect(),
            ),
            per_seed_p50: seeds.iter().map(|s| s.state_bytes_p50).collect(),
            per_seed_max: seeds.iter().map(|s| s.state_bytes_max).collect(),
        };

        let index_entries_per_host = ProtocolStateMetricSummary {
            summary: RatioMetricSummary::lower_is_better(
                seeds
                    .iter()
                    .map(|s| s.index_entries_per_host_pair())
                    .collect(),
            ),
            per_seed_p50: seeds.iter().map(|s| s.index_entries_p50).collect(),
            per_seed_max: seeds.iter().map(|s| s.index_entries_max).collect(),
        };

        let edition_retirements = EditionRetirementDiagnosticsReport::from_per_seed(seeds);

        Self {
            window_duration_ns,
            steady_state_daily_rate_applicable,
            storage_gb_per_useful_gb,
            traffic_gb_per_useful_gb,
            traffic_gb_per_useful_gb_per_day,
            repair_window_traffic,
            steady_state_traffic,
            control_traffic_fraction,
            state_bytes_per_host,
            index_entries_per_host,
            edition_retirements,
            u_corpus_at_warm_bytes_per_seed: seeds
                .iter()
                .map(|s| s.u_corpus_at_warm_bytes)
                .collect(),
            u_corpus_at_end_bytes_per_seed: seeds.iter().map(|s| s.u_corpus_at_end_bytes).collect(),
            u_corpus_mean_gb_per_seed: seeds.iter().map(|s| s.u_corpus_mean_gb()).collect(),
            mean_durable_gb_per_seed: seeds.iter().map(|s| s.mean_durable_gb()).collect(),
            window_egress_bytes_per_seed: per_seed_egress_bytes,
            window_ingress_bytes_per_seed: per_seed_ingress_bytes,
            window_control_bytes_per_seed: seeds.iter().map(|s| s.window_control_bytes).collect(),
            window_payload_bytes_per_seed: seeds.iter().map(|s| s.window_payload_bytes).collect(),
            durable_storage_samples_per_seed: seeds
                .iter()
                .map(|s| s.durable_storage_samples)
                .collect(),
        }
    }

    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut metrics = BTreeMap::new();
        metrics.insert(
            "storage_gb_per_useful_gb".to_owned(),
            self.storage_gb_per_useful_gb.to_json("per_seed_byte_ns"),
        );
        metrics.insert(
            "traffic_gb_per_useful_gb".to_owned(),
            self.traffic_gb_per_useful_gb.to_json(),
        );
        if let Some(daily) = &self.traffic_gb_per_useful_gb_per_day {
            metrics.insert(
                "traffic_gb_per_useful_gb_per_day".to_owned(),
                daily.to_json(),
            );
        }

        let mut diagnostics = BTreeMap::new();
        diagnostics.insert(
            "control_traffic_fraction".to_owned(),
            self.control_traffic_fraction.to_json("per_seed_bytes"),
        );
        diagnostics.insert(
            "durable_storage_samples_per_seed".to_owned(),
            JsonValue::Array(
                self.durable_storage_samples_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        if let Some(ret) = &self.edition_retirements {
            diagnostics.insert("edition_retirements".to_owned(), ret.to_json());
        }
        diagnostics.insert(
            "index_entries_per_host".to_owned(),
            self.index_entries_per_host.to_json(),
        );
        diagnostics.insert(
            "mean_durable_gb_per_seed".to_owned(),
            JsonValue::Array(
                self.mean_durable_gb_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::float)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "repair_window_traffic".to_owned(),
            self.repair_window_traffic.to_json(),
        );
        diagnostics.insert(
            "state_bytes_per_host".to_owned(),
            self.state_bytes_per_host.to_json(),
        );
        diagnostics.insert(
            "steady_state_daily_rate_applicable".to_owned(),
            JsonValue::Bool(self.steady_state_daily_rate_applicable),
        );
        diagnostics.insert(
            "steady_state_traffic".to_owned(),
            self.steady_state_traffic.to_json(),
        );
        diagnostics.insert(
            "u_corpus_at_end_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.u_corpus_at_end_bytes_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "u_corpus_at_warm_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.u_corpus_at_warm_bytes_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "u_corpus_mean_gb_per_seed".to_owned(),
            JsonValue::Array(
                self.u_corpus_mean_gb_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::float)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "window_control_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.window_control_bytes_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "window_days".to_owned(),
            JsonValue::float(nanos_to_days(self.window_duration_ns)),
        );
        diagnostics.insert(
            "window_duration_ns".to_owned(),
            JsonValue::uint(self.window_duration_ns),
        );
        diagnostics.insert(
            "window_egress_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.window_egress_bytes_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "window_egress_gb_per_seed".to_owned(),
            JsonValue::Array(
                self.window_egress_bytes_per_seed
                    .iter()
                    .copied()
                    .map(|b| JsonValue::float(bytes_to_decimal_gb(b)))
                    .collect(),
            ),
        );
        diagnostics.insert(
            "window_ingress_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.window_ingress_bytes_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "window_ingress_gb_per_seed".to_owned(),
            JsonValue::Array(
                self.window_ingress_bytes_per_seed
                    .iter()
                    .copied()
                    .map(|b| JsonValue::float(bytes_to_decimal_gb(b)))
                    .collect(),
            ),
        );
        diagnostics.insert(
            "window_payload_bytes_per_seed".to_owned(),
            JsonValue::Array(
                self.window_payload_bytes_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );

        let mut dim = BTreeMap::new();
        dim.insert("diagnostics".to_owned(), JsonValue::Object(diagnostics));
        dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
        dim.insert("status".to_owned(), JsonValue::string("active"));
        JsonValue::Object(dim)
    }
}

/// Across-seed summary for an exact lower-is-better integer count or byte
/// metric (`shards_changed_per_edit_*`, `bytes_sent_per_edit_*`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScalarU64MetricSummary {
    pub median: Option<u64>,
    pub p25: Option<u64>,
    pub p75: Option<u64>,
    pub worst: Option<u64>,
    pub unmeasurable: bool,
    pub per_seed: Vec<Option<u64>>,
}

impl ScalarU64MetricSummary {
    /// Summarize lower-is-better per-seed `u64` values (`None` sorts as
    /// `+infinity` so an unmeasurable/unconverged seed always surfaces in
    /// `worst`).
    #[must_use]
    pub fn from_per_seed(per_seed: Vec<Option<u64>>) -> Self {
        let mut sorted = per_seed.clone();
        sorted.sort_by(|a, b| match (a, b) {
            (Some(x), Some(y)) => x.cmp(y),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        });

        let (p25, median, p75, worst) = if sorted.is_empty() {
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

        Self {
            median,
            p25,
            p75,
            worst,
            unmeasurable: median.is_none(),
            per_seed,
        }
    }

    /// Summarize higher-is-better per-seed `u64` values (`None` sorts as
    /// `-infinity` so the lowest/missing seed always surfaces in `worst`).
    #[must_use]
    pub fn higher_is_better(per_seed: Vec<Option<u64>>) -> Self {
        let mut sorted = per_seed.clone();
        sorted.sort_by(|a, b| match (a, b) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(x), Some(y)) => x.cmp(y),
        });

        let (p25, median, p75, worst) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)],
                sorted[nearest_rank_index(n, 50)],
                sorted[nearest_rank_index(n, 75)],
                sorted[0],
            )
        };

        Self {
            median,
            p25,
            p75,
            worst,
            unmeasurable: median.is_none(),
            per_seed,
        }
    }

    #[must_use]
    pub fn to_json_map(&self, per_seed_field: &str, unit: &str) -> BTreeMap<String, JsonValue> {
        let mut obj = BTreeMap::new();
        obj.insert("median".to_owned(), JsonValue::opt_uint(self.median));
        obj.insert("p25".to_owned(), JsonValue::opt_uint(self.p25));
        obj.insert("p75".to_owned(), JsonValue::opt_uint(self.p75));
        obj.insert(
            per_seed_field.to_owned(),
            JsonValue::Array(
                self.per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::opt_uint)
                    .collect(),
            ),
        );
        obj.insert("unit".to_owned(), JsonValue::string(unit));
        obj.insert(
            "unmeasurable".to_owned(),
            JsonValue::Bool(self.unmeasurable),
        );
        obj.insert("worst".to_owned(), JsonValue::opt_uint(self.worst));
        obj
    }
}

/// Aggregated multi-seed ADR 0008 Dimension 4 (Edit Cost) report.
#[derive(Clone, Debug, PartialEq)]
pub struct EditCostReport {
    pub edit_converged: bool,
    pub per_seed_edit_converged: Vec<bool>,
    pub shards_changed_per_edit_p50: ScalarU64MetricSummary,
    pub shards_changed_per_edit_p95: ScalarU64MetricSummary,
    pub bytes_sent_per_edit_p50: ScalarU64MetricSummary,
    pub bytes_sent_per_edit_p95: ScalarU64MetricSummary,
    pub edit_propagation_time_p50_s: DurationSecondsMetricSummary,
    pub edit_propagation_time_p95_s: DurationSecondsMetricSummary,
    pub scheduled_edits_per_seed: Vec<u64>,
    pub committed_edits_per_seed: Vec<u64>,
    pub converged_edits_per_seed: Vec<u64>,
    pub per_seed_edits: Vec<Vec<EditOutcomeRecord>>,
}

impl EditCostReport {
    #[must_use]
    pub fn from_per_seed(seeds: &[&SeedEditCost]) -> Self {
        let per_seed_edit_converged: Vec<bool> = seeds.iter().map(|e| e.edit_converged).collect();
        let edit_converged =
            !per_seed_edit_converged.is_empty() && per_seed_edit_converged.iter().all(|&c| c);

        let shards_changed_per_edit_p50 = ScalarU64MetricSummary::from_per_seed(
            seeds
                .iter()
                .map(|e| e.shards_changed_per_edit_p50)
                .collect(),
        );
        let shards_changed_per_edit_p95 = ScalarU64MetricSummary::from_per_seed(
            seeds
                .iter()
                .map(|e| e.shards_changed_per_edit_p95)
                .collect(),
        );
        let bytes_sent_per_edit_p50 = ScalarU64MetricSummary::from_per_seed(
            seeds.iter().map(|e| e.bytes_sent_per_edit_p50).collect(),
        );
        let bytes_sent_per_edit_p95 = ScalarU64MetricSummary::from_per_seed(
            seeds.iter().map(|e| e.bytes_sent_per_edit_p95).collect(),
        );
        let edit_propagation_time_p50_s = DurationSecondsMetricSummary::from_per_seed(
            seeds
                .iter()
                .map(|e| e.edit_propagation_time_p50_ns)
                .collect(),
        );
        let edit_propagation_time_p95_s = DurationSecondsMetricSummary::from_per_seed(
            seeds
                .iter()
                .map(|e| e.edit_propagation_time_p95_ns)
                .collect(),
        );

        Self {
            edit_converged,
            per_seed_edit_converged,
            shards_changed_per_edit_p50,
            shards_changed_per_edit_p95,
            bytes_sent_per_edit_p50,
            bytes_sent_per_edit_p95,
            edit_propagation_time_p50_s,
            edit_propagation_time_p95_s,
            scheduled_edits_per_seed: seeds.iter().map(|e| e.scheduled_edit_count).collect(),
            committed_edits_per_seed: seeds.iter().map(|e| e.committed_edit_count).collect(),
            converged_edits_per_seed: seeds.iter().map(|e| e.converged_edit_count).collect(),
            per_seed_edits: seeds.iter().map(|e| e.per_edit.clone()).collect(),
        }
    }

    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let per_seed_conv_json = || {
            JsonValue::Array(
                self.per_seed_edit_converged
                    .iter()
                    .copied()
                    .map(JsonValue::Bool)
                    .collect(),
            )
        };

        let mut prop_p50_map = self.edit_propagation_time_p50_s.to_json_map();
        prop_p50_map.insert(
            "edit_converged".to_owned(),
            JsonValue::Bool(self.edit_converged),
        );
        prop_p50_map.insert("per_seed_edit_converged".to_owned(), per_seed_conv_json());
        prop_p50_map.insert("unit".to_owned(), JsonValue::string("s"));

        let mut prop_p95_map = self.edit_propagation_time_p95_s.to_json_map();
        prop_p95_map.insert(
            "edit_converged".to_owned(),
            JsonValue::Bool(self.edit_converged),
        );
        prop_p95_map.insert("per_seed_edit_converged".to_owned(), per_seed_conv_json());
        prop_p95_map.insert("unit".to_owned(), JsonValue::string("s"));

        let mut metrics = BTreeMap::new();
        metrics.insert(
            "bytes_sent_per_edit_p50".to_owned(),
            JsonValue::Object(
                self.bytes_sent_per_edit_p50
                    .to_json_map("per_seed_bytes", "bytes"),
            ),
        );
        metrics.insert(
            "bytes_sent_per_edit_p95".to_owned(),
            JsonValue::Object(
                self.bytes_sent_per_edit_p95
                    .to_json_map("per_seed_bytes", "bytes"),
            ),
        );
        metrics.insert(
            "edit_propagation_time_p50_s".to_owned(),
            JsonValue::Object(prop_p50_map),
        );
        metrics.insert(
            "edit_propagation_time_p95_s".to_owned(),
            JsonValue::Object(prop_p95_map),
        );
        metrics.insert(
            "shards_changed_per_edit_p50".to_owned(),
            JsonValue::Object(
                self.shards_changed_per_edit_p50
                    .to_json_map("per_seed_counts", PRE_SHARDING_OBJECTS_UNIT),
            ),
        );
        metrics.insert(
            "shards_changed_per_edit_p95".to_owned(),
            JsonValue::Object(
                self.shards_changed_per_edit_p95
                    .to_json_map("per_seed_counts", PRE_SHARDING_OBJECTS_UNIT),
            ),
        );

        let mut diagnostics = BTreeMap::new();
        diagnostics.insert(
            "committed_edits_per_seed".to_owned(),
            JsonValue::Array(
                self.committed_edits_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "converged_edits_per_seed".to_owned(),
            JsonValue::Array(
                self.converged_edits_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        diagnostics.insert(
            "per_seed_edits".to_owned(),
            JsonValue::Array(
                self.per_seed_edits
                    .iter()
                    .map(|edits| {
                        JsonValue::Array(edits.iter().map(EditOutcomeRecord::to_json).collect())
                    })
                    .collect(),
            ),
        );
        diagnostics.insert(
            "scheduled_edits_per_seed".to_owned(),
            JsonValue::Array(
                self.scheduled_edits_per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );

        let mut dim = BTreeMap::new();
        dim.insert("diagnostics".to_owned(), JsonValue::Object(diagnostics));
        dim.insert(
            "edit_converged".to_owned(),
            JsonValue::Bool(self.edit_converged),
        );
        dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
        dim.insert("per_seed_edit_converged".to_owned(), per_seed_conv_json());
        dim.insert("status".to_owned(), JsonValue::string("active"));
        JsonValue::Object(dim)
    }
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
                JsonValue::Object(opening_speed_dim)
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
        if self.opening_speed_active {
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
        }

        if let Some(dur) = &self.durability {
            let _ = writeln!(out, "Dimension 2 (Durability):");
            let _ = writeln!(
                out,
                "  data_loss_fraction:           median={} p25={} p75={} worst={}",
                fmt_opt_pct(dur.data_loss_fraction.median),
                fmt_opt_pct(dur.data_loss_fraction.p25),
                fmt_opt_pct(dur.data_loss_fraction.p75),
                fmt_opt_pct(dur.data_loss_fraction.worst),
            );
            let _ = writeln!(
                out,
                "  recovery_time_s:              median={} p25={} p75={} worst={} completed={} scope={}",
                fmt_opt_secs(dur.recovery_time_s.median_ns),
                fmt_opt_secs(dur.recovery_time_s.p25_ns),
                fmt_opt_secs(dur.recovery_time_s.p75_ns),
                fmt_opt_secs(dur.recovery_time_s.worst_ns),
                dur.recovery_completed,
                dur.recovery_scope.as_str(),
            );
            let _ = writeln!(
                out,
                "  time_below_k2_s:              median={} p25={} p75={} worst={} scope={}",
                fmt_opt_secs(dur.time_below_k2_s.median_ns),
                fmt_opt_secs(dur.time_below_k2_s.p25_ns),
                fmt_opt_secs(dur.time_below_k2_s.p75_ns),
                fmt_opt_secs(dur.time_below_k2_s.worst_ns),
                dur.recovery_scope.as_str(),
            );
            let _ = writeln!(
                out,
                "  unrestored_object_fraction:   median={} worst={}",
                fmt_opt_pct(dur.unrestored_object_fraction.median),
                fmt_opt_pct(dur.unrestored_object_fraction.worst),
            );
        }

        if let Some(hc) = &self.hosting_cost {
            let _ = writeln!(out, "Dimension 3 (Hosting Cost):");
            let _ = writeln!(
                out,
                "  storage_gb_per_useful_gb:     median={} p25={} p75={} worst={}",
                fmt_opt_gb_ratio(hc.storage_gb_per_useful_gb.median),
                fmt_opt_gb_ratio(hc.storage_gb_per_useful_gb.p25),
                fmt_opt_gb_ratio(hc.storage_gb_per_useful_gb.p75),
                fmt_opt_gb_ratio(hc.storage_gb_per_useful_gb.worst),
            );
            let _ = writeln!(
                out,
                "  traffic_gb_per_useful_gb:     median={} (egress={}, ingress={}) p25={} p75={} worst={}",
                fmt_opt_gb_ratio(hc.traffic_gb_per_useful_gb.total.median),
                fmt_opt_gb_ratio(hc.traffic_gb_per_useful_gb.egress.median),
                fmt_opt_gb_ratio(hc.traffic_gb_per_useful_gb.ingress.median),
                fmt_opt_gb_ratio(hc.traffic_gb_per_useful_gb.total.p25),
                fmt_opt_gb_ratio(hc.traffic_gb_per_useful_gb.total.p75),
                fmt_opt_gb_ratio(hc.traffic_gb_per_useful_gb.total.worst),
            );
            if let Some(daily) = &hc.traffic_gb_per_useful_gb_per_day {
                let _ = writeln!(
                    out,
                    "  traffic_gb_per_useful_gb/day: median={} p25={} p75={} worst={}",
                    fmt_opt_gb_ratio(daily.total.median),
                    fmt_opt_gb_ratio(daily.total.p25),
                    fmt_opt_gb_ratio(daily.total.p75),
                    fmt_opt_gb_ratio(daily.total.worst),
                );
            }
            let _ = writeln!(
                out,
                "  control_traffic_fraction:     median={} worst={}",
                fmt_opt_pct(hc.control_traffic_fraction.median),
                fmt_opt_pct(hc.control_traffic_fraction.worst),
            );
            let _ = writeln!(
                out,
                "  state_bytes_per_host:         median={} worst={}",
                fmt_opt_scalar(hc.state_bytes_per_host.summary.median, "B"),
                fmt_opt_scalar(hc.state_bytes_per_host.summary.worst, "B"),
            );
            let _ = writeln!(
                out,
                "  index_entries_per_host:       median={} worst={}",
                fmt_opt_scalar(hc.index_entries_per_host.summary.median, ""),
                fmt_opt_scalar(hc.index_entries_per_host.summary.worst, ""),
            );
            if let Some(ret) = &hc.edition_retirements {
                let _ = writeln!(
                    out,
                    "  retirement_bytes_reclaimed:   median={} worst={}",
                    fmt_opt_u64(ret.total_bytes_reclaimed.median, "B"),
                    fmt_opt_u64(ret.total_bytes_reclaimed.worst, "B"),
                );
                let _ = writeln!(
                    out,
                    "  retirement_orphaned_bytes:    median={} worst={}",
                    fmt_opt_u64(ret.total_remaining_orphaned_bytes.median, "B"),
                    fmt_opt_u64(ret.total_remaining_orphaned_bytes.worst, "B"),
                );
                let _ = writeln!(
                    out,
                    "  post_grace_storage_gb/useful: median={} p25={} p75={} worst={}",
                    fmt_opt_gb_ratio(ret.post_grace_storage_gb_per_useful_gb.median),
                    fmt_opt_gb_ratio(ret.post_grace_storage_gb_per_useful_gb.p25),
                    fmt_opt_gb_ratio(ret.post_grace_storage_gb_per_useful_gb.p75),
                    fmt_opt_gb_ratio(ret.post_grace_storage_gb_per_useful_gb.worst),
                );
            }
        }

        if let Some(ec) = &self.edit_cost {
            let _ = writeln!(
                out,
                "Dimension 4 (Edit Cost, converged={}):",
                ec.edit_converged
            );
            let _ = writeln!(
                out,
                "  shards_changed_per_edit_p50:  median={} p25={} p75={} worst={} (unit={PRE_SHARDING_OBJECTS_UNIT})",
                fmt_opt_u64(ec.shards_changed_per_edit_p50.median, ""),
                fmt_opt_u64(ec.shards_changed_per_edit_p50.p25, ""),
                fmt_opt_u64(ec.shards_changed_per_edit_p50.p75, ""),
                fmt_opt_u64(ec.shards_changed_per_edit_p50.worst, ""),
            );
            let _ = writeln!(
                out,
                "  shards_changed_per_edit_p95:  median={} p25={} p75={} worst={} (unit={PRE_SHARDING_OBJECTS_UNIT})",
                fmt_opt_u64(ec.shards_changed_per_edit_p95.median, ""),
                fmt_opt_u64(ec.shards_changed_per_edit_p95.p25, ""),
                fmt_opt_u64(ec.shards_changed_per_edit_p95.p75, ""),
                fmt_opt_u64(ec.shards_changed_per_edit_p95.worst, ""),
            );
            let _ = writeln!(
                out,
                "  bytes_sent_per_edit_p50:      median={} p25={} p75={} worst={}",
                fmt_opt_u64(ec.bytes_sent_per_edit_p50.median, "B"),
                fmt_opt_u64(ec.bytes_sent_per_edit_p50.p25, "B"),
                fmt_opt_u64(ec.bytes_sent_per_edit_p50.p75, "B"),
                fmt_opt_u64(ec.bytes_sent_per_edit_p50.worst, "B"),
            );
            let _ = writeln!(
                out,
                "  bytes_sent_per_edit_p95:      median={} p25={} p75={} worst={}",
                fmt_opt_u64(ec.bytes_sent_per_edit_p95.median, "B"),
                fmt_opt_u64(ec.bytes_sent_per_edit_p95.p25, "B"),
                fmt_opt_u64(ec.bytes_sent_per_edit_p95.p75, "B"),
                fmt_opt_u64(ec.bytes_sent_per_edit_p95.worst, "B"),
            );
            let _ = writeln!(
                out,
                "  edit_propagation_time_p50_s:  median={} p25={} p75={} worst={}",
                fmt_opt_secs(ec.edit_propagation_time_p50_s.median_ns),
                fmt_opt_secs(ec.edit_propagation_time_p50_s.p25_ns),
                fmt_opt_secs(ec.edit_propagation_time_p50_s.p75_ns),
                fmt_opt_secs(ec.edit_propagation_time_p50_s.worst_ns),
            );
            let _ = writeln!(
                out,
                "  edit_propagation_time_p95_s:  median={} p25={} p75={} worst={}",
                fmt_opt_secs(ec.edit_propagation_time_p95_s.median_ns),
                fmt_opt_secs(ec.edit_propagation_time_p95_s.p25_ns),
                fmt_opt_secs(ec.edit_propagation_time_p95_s.p75_ns),
                fmt_opt_secs(ec.edit_propagation_time_p95_s.worst_ns),
            );
        }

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
                for ret in &s2.edition_retirements {
                    let _ = writeln!(
                        out,
                        "    retirement[{}]: edition={} mode={} reclaimed={}B orphaned={}B deleted={} hosts_retired={}",
                        ret.retirement_index,
                        ret.edition_index,
                        ret.mode_str(),
                        ret.total_bytes_reclaimed,
                        ret.total_remaining_orphaned_bytes,
                        ret.total_objects_deleted,
                        ret.hosts_retired,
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

fn fmt_opt_secs(ns: Option<u64>) -> String {
    match ns {
        Some(v) => format!("{:.3}s", nanos_to_secs(v)),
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

fn fmt_opt_gb_ratio(ratio: Option<f64>) -> String {
    match ratio {
        Some(v) => format!("{v:.3} GB/GB"),
        None => "UNMEASURABLE".to_owned(),
    }
}

fn fmt_opt_scalar(val: Option<f64>, suffix: &str) -> String {
    match val {
        Some(v) if suffix.is_empty() => format!("{v:.2}"),
        Some(v) => format!("{v:.2} {suffix}"),
        None => "UNMEASURABLE".to_owned(),
    }
}

fn fmt_opt_u64(val: Option<u64>, suffix: &str) -> String {
    match val {
        Some(v) if suffix.is_empty() => format!("{v}"),
        Some(v) => format!("{v} {suffix}"),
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
                opening_speed_scheduled: true,
                opening_speed: seed_os,
                durability: None,
                hosting_cost: None,
                edit_cost: None,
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

    #[test]
    fn wide_u128_ratio_comparison_avoids_overflow_at_extremes() {
        let big_num: u128 = 10u128.pow(30);
        let big_den: u128 = 3 * 10u128.pow(29);
        let a = RatioPairU128::new(big_num, big_den);
        let b = RatioPairU128::new(big_num + 1, big_den);
        assert_eq!(a.cmp_valid(b), Ordering::Less);
        assert_eq!(b.cmp_valid(a), Ordering::Greater);
        assert_eq!(a.cmp_valid(a), Ordering::Equal);

        let max_pair = RatioPairU128::new(u128::MAX, u128::MAX);
        let one = RatioPairU128::new(1, 1);
        assert_eq!(max_pair.cmp_valid(one), Ordering::Equal);
    }

    #[test]
    fn durability_rejects_zero_pre_depart_bytes_and_scores_unrecovered_and_partial_loss() {
        let zero_dep = DepartureRepairTelemetry {
            departure_index: 0,
            t_depart_ns: 1_000,
            repair_horizon_ns: 10_000,
            deadline_ns: 11_000,
            configured_k_target: 3,
            k_target: 3,
            departed_hosts: vec![0],
            departed_original_publisher: true,
            pre_depart_bytes: 0,
            verifiable_surviving_bytes: 0,
            pre_depart_occurrences: 0,
            verifiable_surviving_occurrences: 0,
            lost_occurrences: 0,
            lost_occurrence_keys: Vec::new(),
            permanently_lost_objects: 0,
            recoverable_objects: 0,
            unrestored_objects_at_deadline: 0,
            t_safe_k2_ns: None,
            time_below_k2_ns: None,
            t_restored_ns: None,
            recovery_time_ns: None,
            recovery_completed: false,
            repair_window_wire: WireByteSplit::default(),
            replica_timeline: Vec::new(),
        };
        assert!(SeedDurability::from_departures(&[]).is_err());
        assert!(SeedDurability::from_departures(&[zero_dep]).is_err());

        // Partial loss + unrecovered redundancy (2 of 8 surviving objects still < k_target).
        let unrecovered_partial = DepartureRepairTelemetry {
            departure_index: 0,
            t_depart_ns: 10 * NANOS_PER_SEC,
            repair_horizon_ns: 60 * NANOS_PER_SEC,
            deadline_ns: 70 * NANOS_PER_SEC,
            configured_k_target: 3,
            k_target: 3,
            departed_hosts: vec![0, 1],
            departed_original_publisher: true,
            pre_depart_bytes: 16_384,
            verifiable_surviving_bytes: 12_288,
            pre_depart_occurrences: 4,
            verifiable_surviving_occurrences: 3,
            lost_occurrences: 1,
            lost_occurrence_keys: vec![(0, 0)],
            permanently_lost_objects: 2,
            recoverable_objects: 8,
            unrestored_objects_at_deadline: 2,
            t_safe_k2_ns: Some(15 * NANOS_PER_SEC),
            time_below_k2_ns: Some(5 * NANOS_PER_SEC),
            t_restored_ns: None,
            recovery_time_ns: None,
            recovery_completed: false,
            repair_window_wire: WireByteSplit::default(),
            replica_timeline: Vec::new(),
        };
        let scored =
            SeedDurability::from_departures(&[unrecovered_partial]).expect("valid durability");
        assert_eq!(scored.lost_bytes, 4_096);
        assert_eq!(scored.data_loss_fraction(), 0.25);
        assert_eq!(scored.recovery_scope, RecoveryScope::PartialAfterLoss);
        assert!(!scored.recovery_completed);
        assert_eq!(scored.recovery_time_ns, None);
        assert_eq!(scored.recovery_time_s(), None);
        assert_eq!(scored.time_below_k2_ns, Some(5 * NANOS_PER_SEC));
        assert_eq!(scored.time_below_k2_s(), Some(5.0));
        assert_eq!(scored.unrestored_object_fraction(), Some(0.25));
    }

    #[test]
    fn hosting_cost_rejects_zero_u_corpus_and_handles_daily_rate_threshold_and_compare_parse() {
        use crate::compare::ParsedScorecardReport;
        use crate::stage2::{
            DurableStorageSample, DurableStorageTimeline, ReplicationConvergenceTelemetry,
            WireByteSplit,
        };
        use collective_host::HostProtocolStateDiagnostics;

        // 1. Reject U_corpus == 0.
        let zero_stage2 = SeedStage2Telemetry {
            storage_timeline: DurableStorageTimeline::from_samples(
                1_000,
                10_000,
                vec![DurableStorageSample {
                    at_ns: 1_000,
                    total_honest_durable_bytes: 5_000,
                    total_honest_durable_object_bytes: 5_000,
                    total_honest_durable_metadata_bytes: 0,
                    surviving_honest_hosts: 2,
                    u_corpus_bytes: 0,
                }],
            ),
            ..SeedStage2Telemetry::default()
        };
        assert!(SeedHostingCost::from_stage2(&zero_stage2).is_err());

        // 2. Reject a scenario where U_corpus drops to 0 partway through [t_warm, t_end].
        let partial_zero = SeedStage2Telemetry {
            storage_timeline: DurableStorageTimeline::from_samples(
                1_000,
                10_000,
                vec![
                    DurableStorageSample {
                        at_ns: 1_000,
                        total_honest_durable_bytes: 5_000,
                        total_honest_durable_object_bytes: 5_000,
                        total_honest_durable_metadata_bytes: 0,
                        surviving_honest_hosts: 2,
                        u_corpus_bytes: 2_000,
                    },
                    DurableStorageSample {
                        at_ns: 6_000,
                        total_honest_durable_bytes: 5_000,
                        total_honest_durable_object_bytes: 5_000,
                        total_honest_durable_metadata_bytes: 0,
                        surviving_honest_hosts: 2,
                        u_corpus_bytes: 0,
                    },
                ],
            ),
            ..SeedStage2Telemetry::default()
        };
        assert!(SeedHostingCost::from_stage2(&partial_zero).is_err());

        // 3. Steady-state window at exact 0.25 days (6h) computes exact daily rate
        //    and round-trips through canonical JSON and ParsedScorecardReport.
        let t_warm = 60 * NANOS_PER_SEC;
        let t_end = t_warm + MIN_STEADY_STATE_WINDOW_NS; // exact 0.25 days
        let mut state_map = BTreeMap::new();
        for host_id in 0..3u64 {
            state_map.insert(
                host_id,
                HostProtocolStateDiagnostics {
                    state_bytes: 200 + host_id * 100,
                    index_entries: 4 + host_id * 2,
                    known_peers_count: 2,
                    tracked_roots_count: 2 + host_id * 2,
                    volunteered_roots_count: 0,
                    retired_roots_count: 0,
                    unflushed_objects_count: 0,
                },
            );
        }
        let steady = SeedStage2Telemetry {
            storage_timeline: DurableStorageTimeline::from_samples(
                t_warm,
                t_end,
                vec![
                    DurableStorageSample {
                        at_ns: 0,
                        total_honest_durable_bytes: 3_300_000,
                        total_honest_durable_object_bytes: 3_200_000,
                        total_honest_durable_metadata_bytes: 100_000,
                        surviving_honest_hosts: 3,
                        u_corpus_bytes: 1_000_000,
                    },
                    DurableStorageSample {
                        at_ns: t_end,
                        total_honest_durable_bytes: 3_300_000,
                        total_honest_durable_object_bytes: 3_200_000,
                        total_honest_durable_metadata_bytes: 100_000,
                        surviving_honest_hosts: 3,
                        u_corpus_bytes: 1_000_000,
                    },
                ],
            ),
            community_window_wire: WireByteSplit {
                control_tx_bytes: 50_000,
                control_rx_bytes: 50_000,
                payload_tx_bytes: 200_000,
                payload_rx_bytes: 200_000,
            },
            replication: ReplicationConvergenceTelemetry {
                enabled: true,
                k_target: 3,
                per_host_protocol_state: state_map,
                ..ReplicationConvergenceTelemetry::default()
            },
            ..SeedStage2Telemetry::default()
        };

        let hc = SeedHostingCost::from_stage2(&steady).expect("valid steady-state hosting cost");
        assert!(hc.steady_state_daily_rate_applicable);
        assert!((hc.storage_gb_per_useful_gb() - 3.3).abs() < 1e-12);
        assert!((hc.traffic_gb_per_useful_gb() - 0.5).abs() < 1e-12);
        // 0.5 GB/useful GB over 0.25 days == 2.0 GB/useful GB/day.
        assert!((hc.traffic_gb_per_useful_gb_per_day().unwrap() - 2.0).abs() < 1e-12);
        assert!((hc.mean_durable_gb() - 0.0033).abs() < 1e-12);
        assert!((hc.u_corpus_mean_gb() - 0.001).abs() < 1e-12);

        // Short window (< 0.25 days) omits daily rate.
        let mut short = steady.clone();
        short.storage_timeline = DurableStorageTimeline::from_samples(
            t_warm,
            t_warm + MIN_STEADY_STATE_WINDOW_NS - 1,
            steady.storage_timeline.samples.clone(),
        );
        let hc_short = SeedHostingCost::from_stage2(&short).expect("valid short hosting cost");
        assert!(!hc_short.steady_state_daily_rate_applicable);
        assert_eq!(hc_short.traffic_gb_per_useful_gb_per_day(), None);

        let dep_ok = DepartureRepairTelemetry {
            departure_index: 0,
            t_depart_ns: t_warm + 10 * NANOS_PER_SEC,
            repair_horizon_ns: 60 * NANOS_PER_SEC,
            deadline_ns: t_warm + 70 * NANOS_PER_SEC,
            configured_k_target: 3,
            k_target: 3,
            departed_hosts: vec![2],
            departed_original_publisher: false,
            pre_depart_bytes: 1_000_000,
            verifiable_surviving_bytes: 1_000_000,
            pre_depart_occurrences: 10,
            verifiable_surviving_occurrences: 10,
            lost_occurrences: 0,
            lost_occurrence_keys: Vec::new(),
            permanently_lost_objects: 0,
            recoverable_objects: 10,
            unrestored_objects_at_deadline: 0,
            t_safe_k2_ns: Some(t_warm + 10 * NANOS_PER_SEC),
            time_below_k2_ns: Some(0),
            t_restored_ns: Some(t_warm + 14 * NANOS_PER_SEC),
            recovery_time_ns: Some(4 * NANOS_PER_SEC),
            recovery_completed: true,
            repair_window_wire: WireByteSplit::default(),
            replica_timeline: Vec::new(),
        };
        let dur = SeedDurability::from_departures(&[dep_ok]).expect("valid durability");

        let report = ScorecardReport::from_seed_results(
            ScorecardProvenance {
                simulator_version: "0.1.0".to_owned(),
                suite: "full_adr".to_owned(),
                scenario_name: "steady-stage2".to_owned(),
                profile_name: "direct".to_owned(),
                scenario_manifest_sha256: "a".repeat(64),
                link_profile_sha256: "b".repeat(64),
                seed_set_id: "test-v1".to_owned(),
                seeds: vec![1000],
            },
            vec![SeedRunResult {
                seed: 1000,
                trace_fingerprint: "c".repeat(64),
                trace_events: 100,
                opening_speed_scheduled: true,
                opening_speed: SeedOpeningSpeed::from_raw(
                    1,
                    1,
                    1,
                    0,
                    0,
                    0,
                    0,
                    vec![10_000_000],
                    2000,
                    1000,
                    1,
                ),
                durability: Some(dur),
                hosting_cost: Some(hc),
                edit_cost: None,
                safety: SeedSafetyInvariants {
                    corrupt_accepted_count: 0,
                    storage_budget_violations: 0,
                    pinned_eviction_count: 0,
                    max_honest_durable_bytes: 1_100_000,
                    honest_host_checks: Vec::new(),
                },
                total_honest_tx_bytes: 250_000,
                total_honest_rx_bytes: 250_000,
                total_honest_requests_sent: 10,
                stage2: steady,
            }],
        );

        let canonical = report.to_canonical_json().expect("canonical json");
        let parsed_cmp = ParsedScorecardReport::parse_str(&canonical)
            .expect("compare::ParsedScorecardReport must parse active Dimension 2 & 3 metrics");
        let entry = &parsed_cmp.scenarios["steady-stage2"]["direct"];
        assert_eq!(
            entry.dimensions["durability"].metrics["recovery_time_s"].median,
            Some(4.0)
        );
        assert_eq!(
            entry.dimensions["durability"].metrics["time_below_k2_s"].median,
            Some(0.0)
        );
        assert_eq!(
            entry.dimensions["durability"].metrics["data_loss_fraction"].median,
            Some(0.0)
        );
        assert!(
            (entry.dimensions["hosting_cost"].metrics["storage_gb_per_useful_gb"]
                .median
                .unwrap()
                - 3.3)
                .abs()
                < 1e-12
        );
        assert!(
            (entry.dimensions["hosting_cost"].metrics["traffic_gb_per_useful_gb"]
                .median
                .unwrap()
                - 0.5)
                .abs()
                < 1e-12
        );
        assert!(
            (entry.dimensions["hosting_cost"].metrics["traffic_gb_per_useful_gb_per_day"]
                .median
                .unwrap()
                - 2.0)
                .abs()
                < 1e-12
        );
    }

    #[test]
    fn edit_cost_scores_multi_edit_nearest_rank_rejects_noops_and_preserves_mixed_and_uncommitted_diagnostics()
     {
        use crate::compare::{MetricUnit, ParsedScorecardReport};
        use collective_object::Cid;

        let cid_r1 = Cid::from_draft_sha256(b"edition-r1");
        let cid_r2 = Cid::from_draft_sha256(b"edition-r2");
        let cid_r3 = Cid::from_draft_sha256(b"edition-r3");
        let cid_r4 = Cid::from_draft_sha256(b"edition-r4");
        let cid_r5 = Cid::from_draft_sha256(b"edition-r5");

        let make_edit = |idx: usize,
                         committed: bool,
                         converged: bool,
                         prev: Option<Cid>,
                         next: Option<Cid>,
                         objs: u64,
                         ctrl_tx: u64,
                         pay_tx: u64,
                         prop_ns: Option<u64>,
                         k_target: usize| EditWindowTelemetry {
            edit_index: idx,
            scheduled_at_ns: (idx as u64 + 1) * NANOS_PER_SEC,
            committed,
            edition_index: committed.then_some(idx + 1),
            editor_host: 0,
            t_edit_ns: committed.then_some((idx as u64 + 1) * NANOS_PER_SEC),
            deadline_ns: committed.then_some((idx as u64 + 11) * NANOS_PER_SEC),
            k_target,
            previous_root_cid: prev,
            new_root_cid: next,
            new_envelope_cid: None,
            mutated_leaf_indices: vec![idx],
            objects_changed: objs,
            new_object_bytes: objs * 1024,
            propagation_target_objects: objs,
            t_propagated_ns: prop_ns.map(|d| (idx as u64 + 1) * NANOS_PER_SEC + d),
            propagation_duration_ns: prop_ns,
            converged,
            window_wire: WireByteSplit {
                control_tx_bytes: ctrl_tx,
                control_rx_bytes: 50,
                payload_tx_bytes: pay_tx,
                payload_rx_bytes: 500,
            },
            bytes_sent_per_edit: ctrl_tx + pay_tx,
        };

        // 1. Multi-edit converged seed: nearest-rank p50 & p95 across 4 edits
        //    (must NOT sum edits!).
        //    objects_changed: [3, 4, 4, 7] -> p50 = idx 1 = 4, p95 = idx 3 = 7
        //    bytes_sent:      [1100, 2200, 3300, 9900] -> p50 = 2200, p95 = 9900
        //    prop_ns:         [1s, 2s, 4s, 9s] -> p50 = 2s, p95 = 9s
        let multi_ok = [
            make_edit(
                0,
                true,
                true,
                Some(cid_r1.clone()),
                Some(cid_r2.clone()),
                4,
                200,
                2000,
                Some(2 * NANOS_PER_SEC),
                3,
            ),
            make_edit(
                1,
                true,
                true,
                Some(cid_r2.clone()),
                Some(cid_r3.clone()),
                7,
                900,
                9000,
                Some(9 * NANOS_PER_SEC),
                3,
            ),
            make_edit(
                2,
                true,
                true,
                Some(cid_r3.clone()),
                Some(cid_r4.clone()),
                3,
                100,
                1000,
                Some(NANOS_PER_SEC),
                3,
            ),
            make_edit(
                3,
                true,
                true,
                Some(cid_r4.clone()),
                Some(cid_r5.clone()),
                4,
                300,
                3000,
                Some(4 * NANOS_PER_SEC),
                3,
            ),
        ];
        let scored_ok = SeedEditCost::from_edits(&multi_ok).expect("converged multi-edit");
        assert!(scored_ok.edit_converged);
        assert_eq!(scored_ok.scheduled_edit_count, 4);
        assert_eq!(scored_ok.committed_edit_count, 4);
        assert_eq!(scored_ok.converged_edit_count, 4);
        assert_eq!(scored_ok.shards_changed_per_edit_p50, Some(4));
        assert_eq!(scored_ok.shards_changed_per_edit_p95, Some(7));
        assert_eq!(scored_ok.bytes_sent_per_edit_p50, Some(2200));
        assert_eq!(scored_ok.bytes_sent_per_edit_p95, Some(9900));
        assert_eq!(
            scored_ok.edit_propagation_time_p50_ns,
            Some(2 * NANOS_PER_SEC)
        );
        assert_eq!(
            scored_ok.edit_propagation_time_p95_ns,
            Some(9 * NANOS_PER_SEC)
        );
        assert_eq!(scored_ok.per_edit.len(), 4);

        // 2. Mixed successful/failed edit seed (Edit 0 converged, Edit 1 committed
        //    but unconverged within W_edit_max): sets edit_converged=false,
        //    nulls propagation & completed bytes_sent percentiles, preserves
        //    exact committed objects_changed across BOTH edits and preserves
        //    observed partial tx & Edit 0 propagation in per_edit diagnostics.
        let mixed_unconverged = [
            make_edit(
                0,
                true,
                true,
                Some(cid_r1.clone()),
                Some(cid_r2.clone()),
                3,
                150,
                3000,
                Some(1_500_000_000),
                2,
            ),
            make_edit(
                1,
                true,
                false,
                Some(cid_r2.clone()),
                Some(cid_r3.clone()),
                5,
                80,
                400,
                None,
                2,
            ),
        ];
        let scored_mixed =
            SeedEditCost::from_edits(&mixed_unconverged).expect("mixed unconverged seed");
        assert!(!scored_mixed.edit_converged);
        assert_eq!(scored_mixed.scheduled_edit_count, 2);
        assert_eq!(scored_mixed.committed_edit_count, 2);
        assert_eq!(scored_mixed.converged_edit_count, 1);
        assert_eq!(scored_mixed.shards_changed_per_edit_p50, Some(3));
        assert_eq!(scored_mixed.shards_changed_per_edit_p95, Some(5));
        assert_eq!(scored_mixed.bytes_sent_per_edit_p50, None);
        assert_eq!(scored_mixed.bytes_sent_per_edit_p95, None);
        assert_eq!(scored_mixed.edit_propagation_time_p50_ns, None);
        assert_eq!(scored_mixed.edit_propagation_time_p95_ns, None);
        assert_eq!(scored_mixed.per_edit[0].bytes_sent_per_edit, Some(3150));
        assert_eq!(
            scored_mixed.per_edit[0].propagation_duration_ns,
            Some(1_500_000_000)
        );
        assert_eq!(scored_mixed.per_edit[1].objects_changed, Some(5));
        assert_eq!(scored_mixed.per_edit[1].observed_tx_bytes, 480);
        assert_eq!(scored_mixed.per_edit[1].bytes_sent_per_edit, None);
        assert_eq!(scored_mixed.per_edit[1].propagation_duration_ns, None);

        // 3. Uncommitted edit (both mixed and single): preserved as failure,
        //    NOT rejected as a no-op; never drops failed edits or invents zeros.
        let mixed_uncommitted = [
            make_edit(
                0,
                true,
                true,
                Some(cid_r1.clone()),
                Some(cid_r2.clone()),
                3,
                100,
                2500,
                Some(NANOS_PER_SEC),
                2,
            ),
            make_edit(1, false, false, None, None, 0, 0, 0, None, 2),
        ];
        let scored_uncomm =
            SeedEditCost::from_edits(&mixed_uncommitted).expect("uncommitted is failure not no-op");
        assert!(!scored_uncomm.edit_converged);
        assert_eq!(scored_uncomm.committed_edit_count, 1);
        assert_eq!(scored_uncomm.shards_changed_per_edit_p50, None);
        assert_eq!(scored_uncomm.shards_changed_per_edit_p95, None);
        assert_eq!(scored_uncomm.bytes_sent_per_edit_p50, None);
        assert_eq!(scored_uncomm.bytes_sent_per_edit_p95, None);
        assert_eq!(scored_uncomm.edit_propagation_time_p50_ns, None);
        assert_eq!(scored_uncomm.edit_propagation_time_p95_ns, None);
        assert_eq!(scored_uncomm.per_edit[0].objects_changed, Some(3));
        assert!(!scored_uncomm.per_edit[1].committed);
        assert_eq!(scored_uncomm.per_edit[1].objects_changed, None);

        let single_uncomm =
            SeedEditCost::from_edits(&mixed_uncommitted[1..]).expect("single uncommitted valid");
        assert!(!single_uncomm.edit_converged);
        assert_eq!(single_uncomm.shards_changed_per_edit_p50, None);

        // 4. Defensive no-op & precondition rejections.
        assert!(SeedEditCost::from_edits(&[]).is_err());
        let noop_same_root = make_edit(
            0,
            true,
            true,
            Some(cid_r1.clone()),
            Some(cid_r1.clone()),
            1,
            10,
            100,
            Some(1000),
            2,
        );
        let err_same = SeedEditCost::from_edits(&[noop_same_root])
            .expect_err("R2 == R1 committed no-op must fail");
        assert!(err_same.to_string().contains("no-op"));

        let noop_zero_objs = make_edit(
            0,
            true,
            true,
            Some(cid_r1.clone()),
            Some(cid_r2.clone()),
            0,
            10,
            100,
            Some(1000),
            2,
        );
        let err_zero = SeedEditCost::from_edits(&[noop_zero_objs])
            .expect_err("objects_changed == 0 committed no-op must fail");
        assert!(err_zero.to_string().contains("no-op"));

        let bad_k1 = make_edit(
            0,
            true,
            true,
            Some(cid_r1.clone()),
            Some(cid_r2.clone()),
            3,
            10,
            100,
            Some(1000),
            1,
        );
        assert!(SeedEditCost::from_edits(&[bad_k1]).is_err());

        // 5. Across-seed aggregation and canonical JSON round-trip through
        //    ParsedScorecardReport (including mixed converged + unconverged seeds).
        let report = ScorecardReport::from_seed_results(
            ScorecardProvenance {
                simulator_version: "0.1.0".to_owned(),
                suite: "pr_smoke".to_owned(),
                scenario_name: "edit-cost-check".to_owned(),
                profile_name: "direct".to_owned(),
                scenario_manifest_sha256: "a".repeat(64),
                link_profile_sha256: "b".repeat(64),
                seed_set_id: "test-v1".to_owned(),
                seeds: vec![1000, 1001],
            },
            vec![
                SeedRunResult {
                    seed: 1000,
                    trace_fingerprint: "c".repeat(64),
                    trace_events: 10,
                    opening_speed_scheduled: false,
                    opening_speed: SeedOpeningSpeed::from_raw(
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        Vec::new(),
                        0,
                        0,
                        0,
                    ),
                    durability: None,
                    hosting_cost: None,
                    edit_cost: Some(scored_ok),
                    safety: SeedSafetyInvariants {
                        corrupt_accepted_count: 0,
                        storage_budget_violations: 0,
                        pinned_eviction_count: 0,
                        max_honest_durable_bytes: 0,
                        honest_host_checks: Vec::new(),
                    },
                    total_honest_tx_bytes: 0,
                    total_honest_rx_bytes: 0,
                    total_honest_requests_sent: 0,
                    stage2: SeedStage2Telemetry::default(),
                },
                SeedRunResult {
                    seed: 1001,
                    trace_fingerprint: "d".repeat(64),
                    trace_events: 10,
                    opening_speed_scheduled: false,
                    opening_speed: SeedOpeningSpeed::from_raw(
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        Vec::new(),
                        0,
                        0,
                        0,
                    ),
                    durability: None,
                    hosting_cost: None,
                    edit_cost: Some(scored_mixed),
                    safety: SeedSafetyInvariants {
                        corrupt_accepted_count: 0,
                        storage_budget_violations: 0,
                        pinned_eviction_count: 0,
                        max_honest_durable_bytes: 0,
                        honest_host_checks: Vec::new(),
                    },
                    total_honest_tx_bytes: 0,
                    total_honest_rx_bytes: 0,
                    total_honest_requests_sent: 0,
                    stage2: SeedStage2Telemetry::default(),
                },
            ],
        );

        let canonical = report.to_canonical_json().expect("canonical json");
        let parsed = ParsedScorecardReport::parse_str(&canonical)
            .expect("ParsedScorecardReport must parse active Dimension 4 edit_cost");
        let entry = &parsed.scenarios["edit-cost-check"]["direct"];
        assert_eq!(
            entry.dimensions["opening_speed"].status,
            crate::compare::DimensionStatus::NotYetActive
        );
        let ec_dim = &entry.dimensions["edit_cost"];
        assert_eq!(ec_dim.edit_converged, Some(false));
        assert_eq!(ec_dim.per_seed_edit_converged, Some(vec![true, false]));
        assert_eq!(
            ec_dim.metrics["shards_changed_per_edit_p50"].unit,
            Some(MetricUnit::ObjectsPreSharding)
        );
        assert_eq!(
            ec_dim.metrics["shards_changed_per_edit_p50"].median,
            Some(3.0)
        );
        assert_eq!(
            ec_dim.metrics["shards_changed_per_edit_p95"].worst,
            Some(7.0)
        );
        assert_eq!(ec_dim.metrics["bytes_sent_per_edit_p50"].worst, None);
        assert_eq!(ec_dim.metrics["edit_propagation_time_p50_s"].worst, None);
        assert!(report.render_summary().contains("Dimension 4 (Edit Cost"));
    }

    #[test]
    fn hosting_cost_surfaces_edition_retirement_diagnostics_and_omits_when_absent() {
        use crate::compare::ParsedScorecardReport;
        use crate::stage2::{DurableStorageSample, DurableStorageTimeline};
        use collective_host::RetireMode;
        use std::collections::BTreeSet;

        let make_stage2 = |retirements: Vec<EditionRetirementTelemetry>, post_durable: u64| {
            let samples = vec![
                DurableStorageSample {
                    at_ns: 0,
                    total_honest_durable_bytes: 120_000,
                    total_honest_durable_object_bytes: 120_000,
                    total_honest_durable_metadata_bytes: 0,
                    surviving_honest_hosts: 3,
                    u_corpus_bytes: 40_000,
                },
                DurableStorageSample {
                    at_ns: 4_000_000_000,
                    total_honest_durable_bytes: 150_000,
                    total_honest_durable_object_bytes: 150_000,
                    total_honest_durable_metadata_bytes: 0,
                    surviving_honest_hosts: 3,
                    u_corpus_bytes: 50_000,
                },
                DurableStorageSample {
                    at_ns: 8_000_000_000,
                    total_honest_durable_bytes: post_durable,
                    total_honest_durable_object_bytes: post_durable,
                    total_honest_durable_metadata_bytes: 0,
                    surviving_honest_hosts: 3,
                    u_corpus_bytes: 50_000,
                },
                DurableStorageSample {
                    at_ns: 12_000_000_000,
                    total_honest_durable_bytes: post_durable,
                    total_honest_durable_object_bytes: post_durable,
                    total_honest_durable_metadata_bytes: 0,
                    surviving_honest_hosts: 3,
                    u_corpus_bytes: 40_000,
                },
            ];
            SeedStage2Telemetry {
                storage_timeline: DurableStorageTimeline::from_samples(
                    2_000_000_000,
                    22_000_000_000,
                    samples,
                ),
                edition_retirements: retirements,
                ..SeedStage2Telemetry::default()
            }
        };

        // 1. Without retirements, diagnostics.edition_retirements is omitted.
        let s2_none = make_stage2(Vec::new(), 150_000);
        let hc_none = SeedHostingCost::from_stage2(&s2_none).expect("hosting cost");
        assert!(hc_none.edition_retirements.is_none());
        let rep_none = HostingCostReport::from_per_seed(&[&hc_none]);
        assert!(rep_none.edition_retirements.is_none());
        let json_none = rep_none.to_json();
        assert!(
            !json_none.as_object().unwrap()["diagnostics"]
                .as_object()
                .unwrap()
                .contains_key("edition_retirements")
        );

        // 2. Matched collect_unreferenced vs unpin_only expose reclaimed bytes,
        //    remaining orphan bytes, and post-grace storage ratio after 12s grace boundary.
        let cid_a = collective_object::Cid::from_draft_sha256(b"retired-orphan-a");
        let mut unpin_orphans = BTreeMap::new();
        let mut collect_deleted = BTreeSet::new();
        for host_id in 0u64..3 {
            unpin_orphans.insert((host_id, cid_a.clone()), 10_000);
            collect_deleted.insert((host_id, cid_a.clone()));
        }

        let s2_collect = make_stage2(
            vec![EditionRetirementTelemetry {
                retirement_index: 0,
                edition_index: 0,
                t_retire_ns: 8_000_000_000,
                grace_period_ns: 4_000_000_000,
                u_corpus_drop_at_ns: Some(12_000_000_000),
                mode: RetireMode::CollectUnreferenced,
                retired_roots: Vec::new(),
                hosts_retired: 3,
                hosts_skipped_offline: 0,
                hosts_deferred_incomplete: 0,
                total_objects_deleted: 9,
                total_bytes_reclaimed: 30_000,
                total_remaining_orphaned_bytes: 0,
                remaining_orphaned_objects: BTreeMap::new(),
                deleted_objects: collect_deleted.clone(),
                shared_retained_objects: BTreeSet::new(),
            }],
            120_000,
        );
        let s2_unpin = make_stage2(
            vec![EditionRetirementTelemetry {
                retirement_index: 0,
                edition_index: 0,
                t_retire_ns: 8_000_000_000,
                grace_period_ns: 4_000_000_000,
                u_corpus_drop_at_ns: Some(12_000_000_000),
                mode: RetireMode::UnpinOnly,
                retired_roots: Vec::new(),
                hosts_retired: 3,
                hosts_skipped_offline: 0,
                hosts_deferred_incomplete: 0,
                total_objects_deleted: 0,
                total_bytes_reclaimed: 0,
                total_remaining_orphaned_bytes: 30_000,
                remaining_orphaned_objects: unpin_orphans.clone(),
                deleted_objects: BTreeSet::new(),
                shared_retained_objects: BTreeSet::new(),
            }],
            150_000,
        );

        let hc_collect = SeedHostingCost::from_stage2(&s2_collect).expect("collect hc");
        let hc_unpin = SeedHostingCost::from_stage2(&s2_unpin).expect("unpin hc");

        let ret_collect = hc_collect.edition_retirements.as_ref().expect("ret diags");
        let ret_unpin = hc_unpin.edition_retirements.as_ref().expect("ret diags");
        assert_eq!(ret_collect.total_bytes_reclaimed, 30_000);
        assert_eq!(ret_collect.total_remaining_orphaned_bytes, 0);
        assert_eq!(ret_collect.post_grace_start_ns, 12_000_000_000);
        assert_eq!(ret_collect.post_grace_duration_ns, 10_000_000_000);
        assert_eq!(
            ret_collect.post_grace_storage_ratio_pair(),
            RatioPairU128::new(120_000u128 * 10_000_000_000, 40_000u128 * 10_000_000_000)
        );
        assert_eq!(ret_unpin.total_bytes_reclaimed, 0);
        assert_eq!(ret_unpin.total_remaining_orphaned_bytes, 30_000);
        assert_eq!(
            ret_unpin.post_grace_storage_ratio_pair(),
            RatioPairU128::new(150_000u128 * 10_000_000_000, 40_000u128 * 10_000_000_000)
        );

        let make_report = |hc: SeedHostingCost, s2: SeedStage2Telemetry| {
            ScorecardReport::from_seed_results(
                ScorecardProvenance {
                    simulator_version: SIMULATOR_VERSION.to_owned(),
                    suite: "test".to_owned(),
                    scenario_name: "retire-diags".to_owned(),
                    profile_name: "direct".to_owned(),
                    scenario_manifest_sha256: "a".repeat(64),
                    link_profile_sha256: "b".repeat(64),
                    seed_set_id: "ret-test".to_owned(),
                    seeds: vec![1],
                },
                vec![SeedRunResult {
                    seed: 1,
                    trace_fingerprint: "c".repeat(64),
                    trace_events: 10,
                    opening_speed_scheduled: false,
                    opening_speed: SeedOpeningSpeed::from_raw(0, 0, 0, 0, 0, 0, 0, vec![], 0, 0, 0),
                    durability: None,
                    hosting_cost: Some(hc),
                    edit_cost: None,
                    safety: SeedSafetyInvariants {
                        corrupt_accepted_count: 0,
                        storage_budget_violations: 0,
                        pinned_eviction_count: 0,
                        max_honest_durable_bytes: 0,
                        honest_host_checks: Vec::new(),
                    },
                    total_honest_tx_bytes: 0,
                    total_honest_rx_bytes: 0,
                    total_honest_requests_sent: 0,
                    stage2: s2,
                }],
            )
        };

        let r_collect = make_report(hc_collect, s2_collect);
        let r_unpin = make_report(hc_unpin, s2_unpin);
        let canonical_collect = r_collect.to_canonical_json().expect("canonical json");
        let canonical_unpin = r_unpin.to_canonical_json().expect("canonical json");

        // Compare parser stays completely compatible with retirement diagnostics.
        assert!(ParsedScorecardReport::parse_str(&canonical_collect).is_ok());
        assert!(ParsedScorecardReport::parse_str(&canonical_unpin).is_ok());

        let parsed_collect = JsonValue::parse(&canonical_collect).unwrap();
        let ret_json = parsed_collect.as_object().unwrap()["scenarios"]
            .as_object()
            .unwrap()["retire-diags"]
            .as_object()
            .unwrap()["direct"]
            .as_object()
            .unwrap()["dimensions"]
            .as_object()
            .unwrap()["hosting_cost"]
            .as_object()
            .unwrap()["diagnostics"]
            .as_object()
            .unwrap()["edition_retirements"]
            .as_object()
            .unwrap();
        assert_eq!(
            ret_json["total_bytes_reclaimed"].as_object().unwrap()["median"].as_u64(),
            Some(30_000)
        );
        assert_eq!(
            ret_json["total_remaining_orphaned_bytes"]
                .as_object()
                .unwrap()["median"]
                .as_u64(),
            Some(0)
        );
        assert_eq!(
            ret_json["post_grace_storage_gb_per_useful_gb"]
                .as_object()
                .unwrap()["median"]
                .as_f64(),
            Some(3.0)
        );
        let summary_collect = r_collect.render_summary();
        assert!(summary_collect.contains("retirement_bytes_reclaimed:"));
        assert!(summary_collect.contains("retirement_orphaned_bytes:"));
        assert!(summary_collect.contains("post_grace_storage_gb/useful:"));
        assert!(summary_collect.contains("retirement[0]:"));

        // 3. Grace boundary at or past t_end leaves post-grace ratio null/unmeasurable.
        let s2_late = make_stage2(
            vec![EditionRetirementTelemetry {
                retirement_index: 0,
                edition_index: 0,
                t_retire_ns: 20_000_000_000,
                grace_period_ns: 5_000_000_000,
                u_corpus_drop_at_ns: Some(25_000_000_000),
                mode: RetireMode::CollectUnreferenced,
                retired_roots: Vec::new(),
                hosts_retired: 3,
                hosts_skipped_offline: 0,
                hosts_deferred_incomplete: 0,
                total_objects_deleted: 1,
                total_bytes_reclaimed: 1000,
                total_remaining_orphaned_bytes: 0,
                remaining_orphaned_objects: BTreeMap::new(),
                deleted_objects: BTreeSet::new(),
                shared_retained_objects: BTreeSet::new(),
            }],
            120_000,
        );
        let hc_late = SeedHostingCost::from_stage2(&s2_late).expect("late hc");
        let rep_late = HostingCostReport::from_per_seed(&[&hc_late]);
        let late_ret = rep_late.edition_retirements.as_ref().unwrap();
        assert_eq!(late_ret.post_grace_duration_ns_per_seed, vec![0]);
        assert!(late_ret.post_grace_storage_gb_per_useful_gb.unmeasurable);
        assert_eq!(late_ret.post_grace_storage_gb_per_useful_gb.median, None);

        // 4. Multi-event orphan folding:
        //    (a) Repeated unpin_only deduplicates (host_id, cid) rather than double-counting.
        let s2_double_unpin = make_stage2(
            vec![
                EditionRetirementTelemetry {
                    retirement_index: 0,
                    edition_index: 0,
                    t_retire_ns: 8_000_000_000,
                    grace_period_ns: 2_000_000_000,
                    u_corpus_drop_at_ns: Some(10_000_000_000),
                    mode: RetireMode::UnpinOnly,
                    retired_roots: Vec::new(),
                    hosts_retired: 3,
                    hosts_skipped_offline: 0,
                    hosts_deferred_incomplete: 0,
                    total_objects_deleted: 0,
                    total_bytes_reclaimed: 0,
                    total_remaining_orphaned_bytes: 30_000,
                    remaining_orphaned_objects: unpin_orphans.clone(),
                    deleted_objects: BTreeSet::new(),
                    shared_retained_objects: BTreeSet::new(),
                },
                EditionRetirementTelemetry {
                    retirement_index: 1,
                    edition_index: 0,
                    t_retire_ns: 10_000_000_000,
                    grace_period_ns: 2_000_000_000,
                    u_corpus_drop_at_ns: Some(12_000_000_000),
                    mode: RetireMode::UnpinOnly,
                    retired_roots: Vec::new(),
                    hosts_retired: 3,
                    hosts_skipped_offline: 0,
                    hosts_deferred_incomplete: 0,
                    total_objects_deleted: 0,
                    total_bytes_reclaimed: 0,
                    total_remaining_orphaned_bytes: 30_000,
                    remaining_orphaned_objects: unpin_orphans.clone(),
                    deleted_objects: BTreeSet::new(),
                    shared_retained_objects: BTreeSet::new(),
                },
            ],
            150_000,
        );
        let hc_double = SeedHostingCost::from_stage2(&s2_double_unpin).expect("double unpin hc");
        let ret_double = hc_double.edition_retirements.as_ref().unwrap();
        assert_eq!(ret_double.total_remaining_orphaned_bytes, 30_000);
        assert_eq!(ret_double.events.len(), 2);
        assert_eq!(ret_double.events[0].total_remaining_orphaned_bytes, 30_000);
        assert_eq!(ret_double.events[1].total_remaining_orphaned_bytes, 30_000);

        //    (b) unpin_only followed by collect_unreferenced removes reclaimed orphans
        //        while preserving the raw per-event snapshots.
        let s2_unpin_then_collect = make_stage2(
            vec![
                EditionRetirementTelemetry {
                    retirement_index: 0,
                    edition_index: 0,
                    t_retire_ns: 8_000_000_000,
                    grace_period_ns: 2_000_000_000,
                    u_corpus_drop_at_ns: Some(10_000_000_000),
                    mode: RetireMode::UnpinOnly,
                    retired_roots: Vec::new(),
                    hosts_retired: 3,
                    hosts_skipped_offline: 0,
                    hosts_deferred_incomplete: 0,
                    total_objects_deleted: 0,
                    total_bytes_reclaimed: 0,
                    total_remaining_orphaned_bytes: 30_000,
                    remaining_orphaned_objects: unpin_orphans.clone(),
                    deleted_objects: BTreeSet::new(),
                    shared_retained_objects: BTreeSet::new(),
                },
                EditionRetirementTelemetry {
                    retirement_index: 1,
                    edition_index: 0,
                    t_retire_ns: 10_000_000_000,
                    grace_period_ns: 2_000_000_000,
                    u_corpus_drop_at_ns: Some(12_000_000_000),
                    mode: RetireMode::CollectUnreferenced,
                    retired_roots: Vec::new(),
                    hosts_retired: 3,
                    hosts_skipped_offline: 0,
                    hosts_deferred_incomplete: 0,
                    total_objects_deleted: 3,
                    total_bytes_reclaimed: 30_000,
                    total_remaining_orphaned_bytes: 0,
                    remaining_orphaned_objects: BTreeMap::new(),
                    deleted_objects: collect_deleted,
                    shared_retained_objects: BTreeSet::new(),
                },
            ],
            120_000,
        );
        let hc_utc = SeedHostingCost::from_stage2(&s2_unpin_then_collect).expect("utc hc");
        let ret_utc = hc_utc.edition_retirements.as_ref().unwrap();
        assert_eq!(ret_utc.total_bytes_reclaimed, 30_000);
        assert_eq!(ret_utc.total_remaining_orphaned_bytes, 0);
        assert_eq!(ret_utc.events[0].total_remaining_orphaned_bytes, 30_000);
        assert_eq!(ret_utc.events[1].total_remaining_orphaned_bytes, 0);
        assert_eq!(ret_utc.events[1].total_bytes_reclaimed, 30_000);

        //    (c) Partial collection on hosts [0, 1] leaves only host 2's orphan bytes.
        let mut partial_deleted = BTreeSet::new();
        partial_deleted.insert((0u64, cid_a.clone()));
        partial_deleted.insert((1u64, cid_a));
        let s2_partial_collect = make_stage2(
            vec![
                EditionRetirementTelemetry {
                    retirement_index: 0,
                    edition_index: 0,
                    t_retire_ns: 8_000_000_000,
                    grace_period_ns: 2_000_000_000,
                    u_corpus_drop_at_ns: Some(10_000_000_000),
                    mode: RetireMode::UnpinOnly,
                    retired_roots: Vec::new(),
                    hosts_retired: 3,
                    hosts_skipped_offline: 0,
                    hosts_deferred_incomplete: 0,
                    total_objects_deleted: 0,
                    total_bytes_reclaimed: 0,
                    total_remaining_orphaned_bytes: 30_000,
                    remaining_orphaned_objects: unpin_orphans,
                    deleted_objects: BTreeSet::new(),
                    shared_retained_objects: BTreeSet::new(),
                },
                EditionRetirementTelemetry {
                    retirement_index: 1,
                    edition_index: 0,
                    t_retire_ns: 10_000_000_000,
                    grace_period_ns: 2_000_000_000,
                    u_corpus_drop_at_ns: Some(12_000_000_000),
                    mode: RetireMode::CollectUnreferenced,
                    retired_roots: Vec::new(),
                    hosts_retired: 2,
                    hosts_skipped_offline: 0,
                    hosts_deferred_incomplete: 0,
                    total_objects_deleted: 2,
                    total_bytes_reclaimed: 20_000,
                    total_remaining_orphaned_bytes: 0,
                    remaining_orphaned_objects: BTreeMap::new(),
                    deleted_objects: partial_deleted,
                    shared_retained_objects: BTreeSet::new(),
                },
            ],
            130_000,
        );
        let hc_part = SeedHostingCost::from_stage2(&s2_partial_collect).expect("partial hc");
        let ret_part = hc_part.edition_retirements.as_ref().unwrap();
        assert_eq!(ret_part.total_bytes_reclaimed, 20_000);
        assert_eq!(ret_part.total_remaining_orphaned_bytes, 10_000);
    }
}
