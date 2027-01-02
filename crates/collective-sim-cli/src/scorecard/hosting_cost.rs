//! ADR 0008 Dimension 3 (Hosting Cost) per-seed scoring, edition-retirement
//! diagnostics, and multi-seed report aggregation.

use std::collections::BTreeMap;

use crate::json::JsonValue;
use crate::stage2::{
    DurableStorageTimeline, EditionRetirementTelemetry, SeedStage2Telemetry, WireByteSplit,
    fold_outstanding_orphaned_objects,
};

use super::summaries::{
    RatioMetricSummary, RatioPair, RatioPairU128, ScalarU64MetricSummary, WideRatioMetricSummary,
    bytes_to_decimal_gb, nanos_to_days, nearest_rank_u64,
};
use super::{BYTES_PER_DECIMAL_GB, MIN_STEADY_STATE_WINDOW_NS, NANOS_PER_DAY, ScorecardError};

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

    /// Check both (durable, useful) byte-nanosecond integrals before reporting
    /// a storage breakdown. Equal rounded ratios could hide double counting.
    pub(crate) fn reconcile_storage_windows(
        &self,
        timeline: &DurableStorageTimeline,
        warmup: (u128, u128),
        measured: (u128, u128),
    ) -> Result<(), ScorecardError> {
        let initial = timeline.integrate_range(0, timeline.t_warm_ns);
        let window = (self.window_durable_byte_ns, self.window_u_corpus_byte_ns);
        if warmup != initial || measured != window {
            return Err(ScorecardError::new(format!(
                "storage attribution mismatch (durable, useful byte-ns): \
                 warmup {warmup:?} vs {initial:?}, measurement {measured:?} vs {window:?}"
            )));
        }
        Ok(())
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
///
/// `metrics` stores exact `u128` `[numerator, denominator]` pairs in
/// `per_seed_byte_ns`. For each seed the common denominator is the integral
/// `sum(u_corpus_bytes * dt_ns)` over `[t_warm, t_end]`. Numerators are:
///
/// - `storage_gb_per_useful_gb`: `sum(total_honest_durable_bytes * dt_ns)`.
/// - `traffic_gb_per_useful_gb`: `wire_bytes * window_duration_ns`, so the
///   ratio divides traffic by the time-weighted mean useful bytes.
/// - `traffic_gb_per_useful_gb_per_day`: `wire_bytes * NANOS_PER_DAY`.
///   Omit this metric for windows shorter than six virtual hours.
///
/// Traffic retains unscaled `per_seed_wire_bytes` and nested `egress` and
/// `ingress` ratios with `per_seed_bytes`. Under `diagnostics`, the repair
/// window union plus steady-state traffic reproduces the whole window in
/// each direction and for both control and payload. Do not sum individual
/// `per_seed_waves`: they can overlap or start before warmup ends.
///
/// `control_traffic_fraction` pairs control and total bytes. Protocol state
/// and index diagnostics pair totals with surviving honest host counts and
/// include `per_seed_p50` and `per_seed_max`. Only runs with retirements
/// include `edition_retirements`; its post-grace storage ratio integrates
/// both numerator and denominator over `[post_grace_start_ns, t_end]`.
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
