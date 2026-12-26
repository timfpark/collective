//! ADR 0008 Dimension 1 (Opening Speed) per-seed scoring and canonical JSON
//! serialization.

use std::collections::BTreeMap;

use crate::json::JsonValue;

use super::ScorecardReport;
use super::summaries::{is_percentile_censored, nearest_rank_u64};

/// Exact integer Opening Speed measurements for a single seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeedOpeningSpeed {
    /// Total eligible honest read attempts initiated during `[t_warm, t_end - T_read_max]`.
    pub eligible_read_attempts: u64,
    /// Eligible attempts that decoded and CID-verified the path to a page or DAG leaf.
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
    /// Total verified plaintext page or leaf bytes delivered by completed eligible
    /// remote reads.
    pub verified_useful_read_bytes: u64,
    /// Total CID-verified remote path objects fetched across eligible reads.
    pub total_remote_fetches: u64,
}

impl SeedOpeningSpeed {
    /// Compute per-seed Opening Speed metrics from raw integer samples.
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

/// Build the canonical JSON object for an active Dimension 1 (`opening_speed`)
/// section on a [`ScorecardReport`].
///
/// `read_success_rate.per_seed_counts` pairs verified completions with eligible
/// attempts. `read_bandwidth_amplification.per_seed_bytes` pairs all eligible
/// remote wire bytes with useful bytes from successful remote reads only.
/// `ttfp_p50_ms` and `ttfp_p95_ms` use verified completions; `censored` flags
/// any seed below the corresponding success percentile. No completions means
/// null latency, not zero. The p99 and local hit rate are diagnostics.
#[must_use]
pub(super) fn opening_speed_dimension_to_json(report: &ScorecardReport) -> JsonValue {
    let mut metrics = BTreeMap::new();
    metrics.insert(
        "read_bandwidth_amplification".to_owned(),
        report
            .read_bandwidth_amplification
            .to_json("per_seed_bytes"),
    );
    metrics.insert(
        "read_success_rate".to_owned(),
        report.read_success_rate.to_json("per_seed_counts"),
    );
    metrics.insert("ttfp_p50_ms".to_owned(), report.ttfp_p50_ms.to_json());
    metrics.insert("ttfp_p95_ms".to_owned(), report.ttfp_p95_ms.to_json());

    let mut diagnostics = BTreeMap::new();
    diagnostics.insert(
        "corrupt_rejections_per_seed".to_owned(),
        JsonValue::Array(
            report
                .seed_results
                .iter()
                .map(|r| JsonValue::uint(r.opening_speed.corrupt_rejections))
                .collect(),
        ),
    );
    diagnostics.insert(
        "excluded_tail_attempts_per_seed".to_owned(),
        JsonValue::Array(
            report
                .seed_results
                .iter()
                .map(|r| JsonValue::uint(r.opening_speed.excluded_tail_attempts))
                .collect(),
        ),
    );
    diagnostics.insert(
        "excluded_warmup_attempts_per_seed".to_owned(),
        JsonValue::Array(
            report
                .seed_results
                .iter()
                .map(|r| JsonValue::uint(r.opening_speed.excluded_warmup_attempts))
                .collect(),
        ),
    );
    diagnostics.insert(
        "local_hit_rate".to_owned(),
        report.local_hit_rate.to_json("per_seed_counts"),
    );
    diagnostics.insert(
        "total_honest_rx_bytes_per_seed".to_owned(),
        JsonValue::Array(
            report
                .seed_results
                .iter()
                .map(|r| JsonValue::uint(r.total_honest_rx_bytes))
                .collect(),
        ),
    );
    diagnostics.insert(
        "total_honest_tx_bytes_per_seed".to_owned(),
        JsonValue::Array(
            report
                .seed_results
                .iter()
                .map(|r| JsonValue::uint(r.total_honest_tx_bytes))
                .collect(),
        ),
    );
    diagnostics.insert(
        "trace_events_per_seed".to_owned(),
        JsonValue::Array(
            report
                .seed_results
                .iter()
                .map(|r| JsonValue::uint(r.trace_events))
                .collect(),
        ),
    );
    diagnostics.insert("ttfp_p99_ms".to_owned(), report.ttfp_p99_ms.to_json());

    let mut opening_speed_dim = BTreeMap::new();
    opening_speed_dim.insert("diagnostics".to_owned(), JsonValue::Object(diagnostics));
    opening_speed_dim.insert("metrics".to_owned(), JsonValue::Object(metrics));
    opening_speed_dim.insert("status".to_owned(), JsonValue::string("active"));
    JsonValue::Object(opening_speed_dim)
}
