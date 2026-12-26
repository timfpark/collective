//! ADR 0008 Dimension 2 (Durability) per-seed scoring and multi-seed report
//! aggregation.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::json::JsonValue;
use crate::stage2::DepartureRepairTelemetry;

use super::ScorecardError;
#[cfg(test)]
use super::summaries::nanos_to_secs;
use super::summaries::{DurationSecondsMetricSummary, RatioMetricSummary, RatioPair};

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

/// Aggregated multi-seed ADR 0008 Dimension 2 (Durability) report.
///
/// `data_loss_fraction.per_seed_bytes` holds `[lost_bytes, pre_depart_bytes]`
/// for the worst loss fraction in each seed (last wave wins ties). Independently,
/// `diagnostics.unrestored_object_fraction.per_seed_counts` takes the worst
/// `[unrestored_objects_at_deadline, recoverable_objects]` ratio.
///
/// `recovery_time_s` and `time_below_k2_s` take each seed's longest wave
/// duration for their respective replica targets; a missing duration stays
/// null. Both carry `per_seed_recovery_scope` and aggregate `recovery_scope`
/// (`partial_after_loss` if any loss occurred). `recovery_time_s` also carries
/// `per_seed_recovery_completed`; `recovery_completed` requires every wave
/// of every seed to have restored its surviving subset.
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
