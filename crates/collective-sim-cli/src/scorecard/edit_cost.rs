//! ADR 0008 Dimension 4 (Edit Cost) per-seed scoring and multi-seed report
//! aggregation.

use std::collections::BTreeMap;

use crate::json::JsonValue;
use crate::stage2::EditWindowTelemetry;

use super::summaries::{DurationSecondsMetricSummary, ScalarU64MetricSummary, nearest_rank_u64};
use super::{PRE_SHARDING_OBJECTS_UNIT, ScorecardError};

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

/// Aggregated multi-seed ADR 0008 Dimension 4 (Edit Cost) report.
///
/// Each seed contributes p50 and p95 across scheduled edits, never sums.
/// `shards_changed_per_edit_*` stores `per_seed_counts` in `objects_pre_sharding`
/// (the exact CID set difference). `bytes_sent_per_edit_*` stores `per_seed_bytes`.
/// `edit_propagation_time_*_s` pairs raw `per_seed_ns` with summaries in seconds.
/// Transmissions include normal control traffic but exclude reader-scoped calls.
///
/// An uncommitted edit nulls all six values for that seed. A committed edit
/// that misses convergence nulls only bytes and durations. Either clears
/// `edit_converged` for the seed and dimension. `diagnostics.per_seed_edits`
/// retains observed work even when no completed transfer can be reported.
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
