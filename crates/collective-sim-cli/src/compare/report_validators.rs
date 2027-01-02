//! Per-dimension consistency validators ensuring canonical JSON scorecard
//! reports agree with their underlying raw counters and diagnostics across
//! Durability, Hosting Cost, traffic subfields, and Edit Cost.

use std::collections::BTreeMap;

use crate::json::JsonValue;
use crate::scorecard::{
    MIN_STEADY_STATE_WINDOW_NS, NANOS_PER_DAY, RatioPairU128, nearest_rank_u64,
};

use super::CompareError;
use super::json_helpers::{
    optional_bool, optional_bool_array, optional_u64, parse_u64_array, parse_u128_pairs,
    require_array, require_bool, require_field, require_object, require_u64,
};
use super::report_parser::{ParsedMetricData, ParsedTrafficRawBytes, RawPerSeedValues};

pub(super) fn validate_durability_flags(
    dobj: &BTreeMap<String, JsonValue>,
    diagnostics_obj: Option<&BTreeMap<String, JsonValue>>,
    metrics: &BTreeMap<String, ParsedMetricData>,
    seed_count: usize,
    dctx: &str,
) -> Result<(Option<bool>, Option<Vec<bool>>), CompareError> {
    let diag = diagnostics_obj.ok_or_else(|| {
        CompareError::invalid(format!(
            "{dctx}: active durability dimension requires 'diagnostics' with canonical departure byte arrays"
        ))
    })?;
    let diag_ctx = format!("{dctx}.diagnostics");
    let pre_depart_bytes = parse_u64_array(
        require_field(diag, "pre_depart_bytes_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.pre_depart_bytes_per_seed"),
    )?;
    let surviving_bytes = parse_u64_array(
        require_field(diag, "verifiable_surviving_bytes_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.verifiable_surviving_bytes_per_seed"),
    )?;
    for idx in 0..seed_count {
        if pre_depart_bytes[idx] == 0 {
            return Err(CompareError::invalid(format!(
                "{diag_ctx}.pre_depart_bytes_per_seed[{idx}]: pre_depart_bytes must be > 0 (ADR 0008)"
            )));
        }
        if surviving_bytes[idx] > pre_depart_bytes[idx] {
            return Err(CompareError::invalid(format!(
                "{diag_ctx}.verifiable_surviving_bytes_per_seed[{idx}] ({}) exceeds pre_depart_bytes_per_seed[{idx}] ({})",
                surviving_bytes[idx], pre_depart_bytes[idx]
            )));
        }
    }
    if let Some(dlf) = metrics.get("data_loss_fraction")
        && let RawPerSeedValues::RatioU64(pairs) = &dlf.raw_per_seed
    {
        for idx in 0..seed_count {
            let expected_lost = pre_depart_bytes[idx] - surviving_bytes[idx];
            if pairs[idx].denominator != pre_depart_bytes[idx]
                || pairs[idx].numerator != expected_lost
            {
                return Err(CompareError::invalid(format!(
                    "{dctx}.metrics.data_loss_fraction.per_seed_bytes[{idx}] ([{}, {}]) disagrees with canonical departure bytes (pre_depart={}, verifiable_surviving={}, expected_lost={expected_lost})",
                    pairs[idx].numerator,
                    pairs[idx].denominator,
                    pre_depart_bytes[idx],
                    surviving_bytes[idx]
                )));
            }
        }
    }

    let dim_rc = optional_bool(dobj, "recovery_completed", dctx)?;
    let dim_per_seed_rc =
        optional_bool_array(dobj, "per_seed_recovery_completed", seed_count, dctx)?;

    let Some(rec_time) = metrics.get("recovery_time_s") else {
        if let (Some(agg), Some(per)) = (dim_rc, &dim_per_seed_rc)
            && agg != per.iter().all(|&b| b)
        {
            return Err(CompareError::invalid(format!(
                "{dctx}.recovery_completed ({agg}) disagrees with per_seed_recovery_completed ({per:?})"
            )));
        }
        return Ok((dim_rc, dim_per_seed_rc));
    };

    let inferred_per_seed: Vec<bool> = rec_time.per_seed.iter().map(Option::is_some).collect();
    let inferred_agg = inferred_per_seed.iter().all(|&b| b);

    if let Some(ref per) = dim_per_seed_rc
        && per != &inferred_per_seed
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.per_seed_recovery_completed ({per:?}) disagrees with recovery_time_s.per_seed_ns nullability ({inferred_per_seed:?})"
        )));
    }
    if let Some(ref per) = rec_time.per_seed_recovery_completed
        && per != &inferred_per_seed
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.metrics.recovery_time_s.per_seed_recovery_completed ({per:?}) disagrees with recovery_time_s.per_seed_ns nullability ({inferred_per_seed:?})"
        )));
    }
    if let Some(agg) = dim_rc
        && agg != inferred_agg
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.recovery_completed ({agg}) disagrees with recovery_time_s.per_seed_ns ({inferred_agg})"
        )));
    }
    if let Some(agg) = rec_time.recovery_completed
        && agg != inferred_agg
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.metrics.recovery_time_s.recovery_completed ({agg}) disagrees with recovery_time_s.per_seed_ns ({inferred_agg})"
        )));
    }

    Ok((Some(inferred_agg), Some(inferred_per_seed)))
}

pub(super) fn validate_hosting_cost_consistency(
    diagnostics_obj: &BTreeMap<String, JsonValue>,
    metrics: &BTreeMap<String, ParsedMetricData>,
    window_duration_ns: u64,
    seed_count: usize,
    dctx: &str,
) -> Result<(), CompareError> {
    let expected_daily = window_duration_ns >= MIN_STEADY_STATE_WINDOW_NS;
    let has_daily = metrics.contains_key("traffic_gb_per_useful_gb_per_day");
    if has_daily != expected_daily {
        return Err(CompareError::invalid(format!(
            "{dctx}: traffic_gb_per_useful_gb_per_day presence ({has_daily}) disagrees with window_duration_ns ({window_duration_ns} ns; daily rate required iff >= {MIN_STEADY_STATE_WINDOW_NS} ns per ADR 0008)"
        )));
    }

    // All Hosting Cost metrics in a run must share the exact same
    // window_u_corpus_byte_ns denominators per seed.
    let mut reference: Option<(&str, &[u128])> = None;
    for name in [
        "storage_gb_per_useful_gb",
        "traffic_gb_per_useful_gb",
        "traffic_gb_per_useful_gb_per_day",
    ] {
        if let Some(m) = metrics.get(name)
            && let Some(dens) = m.byte_ns_denominators.as_deref()
        {
            if dens.len() != seed_count {
                return Err(CompareError::invalid(format!(
                    "{dctx}.metrics.{name}: denominator count {} != seed count {seed_count}",
                    dens.len()
                )));
            }
            if let Some((ref_name, ref_dens)) = reference {
                if dens != ref_dens {
                    return Err(CompareError::invalid(format!(
                        "{dctx}.metrics.{name}: per_seed_byte_ns U_corpus denominators disagree with {ref_name}"
                    )));
                }
            } else {
                reference = Some((name, dens));
            }
        }
    }

    // Cross-check ordinary and daily traffic raw wire totals and directional bytes.
    if let (Some(ord), Some(daily)) = (
        metrics.get("traffic_gb_per_useful_gb"),
        metrics.get("traffic_gb_per_useful_gb_per_day"),
    ) && let (Some(ord_raw), Some(daily_raw)) =
        (&ord.traffic_raw_bytes, &daily.traffic_raw_bytes)
    {
        if ord_raw.total != daily_raw.total {
            return Err(CompareError::invalid(format!(
                "{dctx}: traffic_gb_per_useful_gb_per_day per_seed_wire_bytes ({:?}) disagrees with traffic_gb_per_useful_gb ({:?})",
                daily_raw.total, ord_raw.total
            )));
        }
        if ord_raw.egress != daily_raw.egress {
            return Err(CompareError::invalid(format!(
                "{dctx}: traffic_gb_per_useful_gb_per_day egress bytes ({:?}) disagrees with traffic_gb_per_useful_gb ({:?})",
                daily_raw.egress, ord_raw.egress
            )));
        }
        if ord_raw.ingress != daily_raw.ingress {
            return Err(CompareError::invalid(format!(
                "{dctx}: traffic_gb_per_useful_gb_per_day ingress bytes ({:?}) disagrees with traffic_gb_per_useful_gb ({:?})",
                daily_raw.ingress, ord_raw.ingress
            )));
        }
    }

    // When diagnostic directional byte arrays are present, cross-check against traffic metrics.
    if let Some(ord) = metrics.get("traffic_gb_per_useful_gb")
        && let Some(ord_raw) = &ord.traffic_raw_bytes
    {
        let diag_ctx = format!("{dctx}.diagnostics");
        if let Some(val) = diagnostics_obj.get("window_egress_bytes_per_seed") {
            let diag_eg = parse_u64_array(
                val,
                seed_count,
                &format!("{diag_ctx}.window_egress_bytes_per_seed"),
            )?;
            if diag_eg != ord_raw.egress {
                return Err(CompareError::invalid(format!(
                    "{diag_ctx}.window_egress_bytes_per_seed ({diag_eg:?}) disagrees with traffic_gb_per_useful_gb.egress.per_seed_bytes ({:?})",
                    ord_raw.egress
                )));
            }
        }
        if let Some(val) = diagnostics_obj.get("window_ingress_bytes_per_seed") {
            let diag_in = parse_u64_array(
                val,
                seed_count,
                &format!("{diag_ctx}.window_ingress_bytes_per_seed"),
            )?;
            if diag_in != ord_raw.ingress {
                return Err(CompareError::invalid(format!(
                    "{diag_ctx}.window_ingress_bytes_per_seed ({diag_in:?}) disagrees with traffic_gb_per_useful_gb.ingress.per_seed_bytes ({:?})",
                    ord_raw.ingress
                )));
            }
        }
    }

    Ok(())
}

pub(super) fn validate_edit_cost_flags(
    dobj: &BTreeMap<String, JsonValue>,
    diagnostics_obj: Option<&BTreeMap<String, JsonValue>>,
    metrics: &BTreeMap<String, ParsedMetricData>,
    seed_count: usize,
    dctx: &str,
) -> Result<(Option<bool>, Option<Vec<bool>>), CompareError> {
    let diag = diagnostics_obj.ok_or_else(|| {
        CompareError::invalid(format!(
            "{dctx}: active edit_cost dimension requires 'diagnostics' with canonical per_seed_edits and edit counts"
        ))
    })?;
    let diag_ctx = format!("{dctx}.diagnostics");

    let scheduled_per_seed = parse_u64_array(
        require_field(diag, "scheduled_edits_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.scheduled_edits_per_seed"),
    )?;
    let committed_per_seed = parse_u64_array(
        require_field(diag, "committed_edits_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.committed_edits_per_seed"),
    )?;
    let converged_per_seed = parse_u64_array(
        require_field(diag, "converged_edits_per_seed", &diag_ctx)?,
        seed_count,
        &format!("{diag_ctx}.converged_edits_per_seed"),
    )?;
    let per_seed_edits_arr = require_array(
        require_field(diag, "per_seed_edits", &diag_ctx)?,
        &format!("{diag_ctx}.per_seed_edits"),
    )?;
    if per_seed_edits_arr.len() != seed_count {
        return Err(CompareError::invalid(format!(
            "{diag_ctx}.per_seed_edits: length {} does not match provenance seed count {seed_count}",
            per_seed_edits_arr.len()
        )));
    }

    let mut authoritative_per_seed_conv = Vec::with_capacity(seed_count);
    let mut exp_shards_p50 = Vec::with_capacity(seed_count);
    let mut exp_shards_p95 = Vec::with_capacity(seed_count);
    let mut exp_bytes_p50 = Vec::with_capacity(seed_count);
    let mut exp_bytes_p95 = Vec::with_capacity(seed_count);
    let mut exp_prop_p50_ns = Vec::with_capacity(seed_count);
    let mut exp_prop_p95_ns = Vec::with_capacity(seed_count);

    for seed_idx in 0..seed_count {
        let seed_ctx = format!("{diag_ctx}.per_seed_edits[{seed_idx}]");
        let edits_arr = require_array(&per_seed_edits_arr[seed_idx], &seed_ctx)?;
        if edits_arr.is_empty() {
            return Err(CompareError::invalid(format!(
                "{seed_ctx}: active edit_cost seed must record at least one scheduled edit"
            )));
        }
        let scheduled = scheduled_per_seed[seed_idx];
        if edits_arr.len() as u64 != scheduled {
            return Err(CompareError::invalid(format!(
                "{seed_ctx}: edit count ({}) disagrees with scheduled_edits_per_seed[{seed_idx}] ({scheduled})",
                edits_arr.len()
            )));
        }

        let mut actual_committed = 0u64;
        let mut actual_converged = 0u64;
        let mut changed_samples = Vec::with_capacity(edits_arr.len());
        let mut bytes_samples = Vec::with_capacity(edits_arr.len());
        let mut prop_ns_samples = Vec::with_capacity(edits_arr.len());

        for (edit_pos, edit_val) in edits_arr.iter().enumerate() {
            let ectx = format!("{seed_ctx}[{edit_pos}]");
            let eobj = require_object(edit_val, &ectx)?;
            let edit_index = require_u64(eobj, "edit_index", &ectx)?;
            let expected_index = edit_pos as u64;
            if edit_index != expected_index {
                return Err(CompareError::invalid(format!(
                    "{ectx}.edit_index ({edit_index}) must match canonical scheduled edit index {expected_index} (expected consecutive 0..{scheduled})"
                )));
            }
            let committed = require_bool(eobj, "committed", &ectx)?;
            let converged = require_bool(eobj, "converged", &ectx)?;
            let k_target = require_u64(eobj, "k_target", &ectx)?;
            if k_target < 2 {
                return Err(CompareError::invalid(format!(
                    "{ectx}.k_target ({k_target}) must be >= 2 (ADR 0008)"
                )));
            }
            let observed_tx = require_u64(eobj, "observed_tx_bytes", &ectx)?;
            let observed_ctrl = require_u64(eobj, "observed_control_tx_bytes", &ectx)?;
            let observed_pay = require_u64(eobj, "observed_payload_tx_bytes", &ectx)?;
            if observed_ctrl.checked_add(observed_pay) != Some(observed_tx) {
                return Err(CompareError::invalid(format!(
                    "{ectx}: observed_control_tx_bytes ({observed_ctrl}) + observed_payload_tx_bytes ({observed_pay}) != observed_tx_bytes ({observed_tx})"
                )));
            }
            let objects_changed = optional_u64(eobj, "objects_changed", &ectx)?;
            let new_object_bytes = optional_u64(eobj, "new_object_bytes", &ectx)?;
            let bytes_sent = optional_u64(eobj, "bytes_sent_per_edit", &ectx)?;
            let prop_ns = optional_u64(eobj, "propagation_duration_ns", &ectx)?;

            if committed {
                let Some(changed) = objects_changed else {
                    return Err(CompareError::invalid(format!(
                        "{ectx}: committed edit must have non-null objects_changed"
                    )));
                };
                if changed == 0 {
                    return Err(CompareError::invalid(format!(
                        "{ectx}: committed no-op edit (objects_changed == 0) is forbidden (ADR 0008)"
                    )));
                }
                if new_object_bytes.is_none() {
                    return Err(CompareError::invalid(format!(
                        "{ectx}: committed edit must have non-null new_object_bytes"
                    )));
                }
                actual_committed += 1;
                changed_samples.push(changed);

                if converged {
                    let Some(bs) = bytes_sent else {
                        return Err(CompareError::invalid(format!(
                            "{ectx}: converged edit must have non-null bytes_sent_per_edit"
                        )));
                    };
                    if bs != observed_tx {
                        return Err(CompareError::invalid(format!(
                            "{ectx}: bytes_sent_per_edit ({bs}) disagrees with observed_tx_bytes ({observed_tx})"
                        )));
                    }
                    let Some(pns) = prop_ns else {
                        return Err(CompareError::invalid(format!(
                            "{ectx}: converged edit must have non-null propagation_duration_ns"
                        )));
                    };
                    actual_converged += 1;
                    bytes_samples.push(bs);
                    prop_ns_samples.push(pns);
                } else {
                    if bytes_sent.is_some() || prop_ns.is_some() {
                        return Err(CompareError::invalid(format!(
                            "{ectx}: unconverged edit must have null bytes_sent_per_edit and propagation_duration_ns"
                        )));
                    }
                }
            } else {
                if converged
                    || objects_changed.is_some()
                    || new_object_bytes.is_some()
                    || bytes_sent.is_some()
                    || prop_ns.is_some()
                {
                    return Err(CompareError::invalid(format!(
                        "{ectx}: uncommitted edit must have converged=false and null objects_changed/new_object_bytes/bytes_sent_per_edit/propagation_duration_ns"
                    )));
                }
            }
        }

        if actual_committed != committed_per_seed[seed_idx] {
            return Err(CompareError::invalid(format!(
                "{diag_ctx}.committed_edits_per_seed[{seed_idx}] ({}) disagrees with per_seed_edits committed count ({actual_committed})",
                committed_per_seed[seed_idx]
            )));
        }
        if actual_converged != converged_per_seed[seed_idx] {
            return Err(CompareError::invalid(format!(
                "{diag_ctx}.converged_edits_per_seed[{seed_idx}] ({}) disagrees with per_seed_edits converged count ({actual_converged})",
                converged_per_seed[seed_idx]
            )));
        }

        let seed_all_committed = actual_committed == scheduled;
        let seed_converged = actual_converged == scheduled;
        authoritative_per_seed_conv.push(seed_converged);

        if seed_all_committed {
            exp_shards_p50.push(nearest_rank_u64(&changed_samples, 50));
            exp_shards_p95.push(nearest_rank_u64(&changed_samples, 95));
        } else {
            exp_shards_p50.push(None);
            exp_shards_p95.push(None);
        }

        if seed_converged {
            exp_bytes_p50.push(nearest_rank_u64(&bytes_samples, 50));
            exp_bytes_p95.push(nearest_rank_u64(&bytes_samples, 95));
            exp_prop_p50_ns.push(nearest_rank_u64(&prop_ns_samples, 50));
            exp_prop_p95_ns.push(nearest_rank_u64(&prop_ns_samples, 95));
        } else {
            exp_bytes_p50.push(None);
            exp_bytes_p95.push(None);
            exp_prop_p50_ns.push(None);
            exp_prop_p95_ns.push(None);
        }
    }

    // Recomputed per-seed nearest-rank values must match every reported metric.
    for (metric_name, expected_raw) in [
        ("shards_changed_per_edit_p50", &exp_shards_p50),
        ("shards_changed_per_edit_p95", &exp_shards_p95),
        ("bytes_sent_per_edit_p50", &exp_bytes_p50),
        ("bytes_sent_per_edit_p95", &exp_bytes_p95),
        ("edit_propagation_time_p50_s", &exp_prop_p50_ns),
        ("edit_propagation_time_p95_s", &exp_prop_p95_ns),
    ] {
        if let Some(m) = metrics.get(metric_name)
            && let RawPerSeedValues::U64(reported) = &m.raw_per_seed
            && reported != expected_raw
        {
            return Err(CompareError::invalid(format!(
                "{dctx}.metrics.{metric_name}: per-seed raw values ({reported:?}) disagree with nearest-rank recomputation from diagnostics.per_seed_edits ({expected_raw:?})"
            )));
        }
    }

    let authoritative_agg = authoritative_per_seed_conv.iter().all(|&b| b);
    let dim_conv = optional_bool(dobj, "edit_converged", dctx)?;
    let dim_per_seed = optional_bool_array(dobj, "per_seed_edit_converged", seed_count, dctx)?;

    if let Some(agg) = dim_conv
        && agg != authoritative_agg
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.edit_converged ({agg}) disagrees with diagnostics.per_seed_edits convergence ({authoritative_agg})"
        )));
    }
    if let Some(ref per) = dim_per_seed
        && per != &authoritative_per_seed_conv
    {
        return Err(CompareError::invalid(format!(
            "{dctx}.per_seed_edit_converged ({per:?}) disagrees with diagnostics.per_seed_edits convergence ({authoritative_per_seed_conv:?})"
        )));
    }

    for (metric_name, m) in metrics {
        if let Some(m_agg) = m.edit_converged
            && m_agg != authoritative_agg
        {
            return Err(CompareError::invalid(format!(
                "{dctx}.metrics.{metric_name}.edit_converged ({m_agg}) disagrees with diagnostics.per_seed_edits convergence ({authoritative_agg})"
            )));
        }
        if let Some(ref m_per) = m.per_seed_edit_converged
            && m_per != &authoritative_per_seed_conv
        {
            return Err(CompareError::invalid(format!(
                "{dctx}.metrics.{metric_name}.per_seed_edit_converged ({m_per:?}) disagrees with diagnostics.per_seed_edits convergence ({authoritative_per_seed_conv:?})"
            )));
        }
    }

    Ok((Some(authoritative_agg), Some(authoritative_per_seed_conv)))
}

pub(super) fn validate_traffic_subfields(
    metric_name: &str,
    obj: &BTreeMap<String, JsonValue>,
    total_pairs: &[RatioPairU128],
    seed_count: usize,
    window_duration_ns: Option<u64>,
    ctx: &str,
) -> Result<Option<ParsedTrafficRawBytes>, CompareError> {
    if !matches!(
        metric_name,
        "traffic_gb_per_useful_gb" | "traffic_gb_per_useful_gb_per_day"
    ) {
        return Ok(None);
    }

    let win_ns = window_duration_ns.ok_or_else(|| {
        CompareError::invalid(format!(
            "{ctx}: traffic metric requires hosting_cost diagnostics.window_duration_ns"
        ))
    })?;
    let scale_ns = if metric_name == "traffic_gb_per_useful_gb_per_day" {
        if win_ns < MIN_STEADY_STATE_WINDOW_NS {
            return Err(CompareError::invalid(format!(
                "{ctx}: traffic_gb_per_useful_gb_per_day emitted for short window {win_ns} ns (< {MIN_STEADY_STATE_WINDOW_NS} ns)"
            )));
        }
        NANOS_PER_DAY
    } else {
        win_ns
    };

    let raw_wire = parse_u64_array(
        require_field(obj, "per_seed_wire_bytes", ctx)?,
        seed_count,
        &format!("{ctx}.per_seed_wire_bytes"),
    )?;

    for (idx, (&bytes, pair)) in raw_wire.iter().zip(total_pairs.iter()).enumerate() {
        let expected_num = u128::from(bytes) * u128::from(scale_ns);
        if pair.numerator != expected_num {
            return Err(CompareError::invalid(format!(
                "{ctx}.per_seed_byte_ns[{idx}][0] ({}) disagrees with per_seed_wire_bytes[{idx}] ({bytes}) * {scale_ns} ({expected_num})",
                pair.numerator
            )));
        }
    }

    // Require and validate egress + ingress == total conservation and exact scaling.
    let eg_obj = require_object(require_field(obj, "egress", ctx)?, &format!("{ctx}.egress"))?;
    let in_obj = require_object(
        require_field(obj, "ingress", ctx)?,
        &format!("{ctx}.ingress"),
    )?;
    let eg_pairs = parse_u128_pairs(
        require_field(eg_obj, "per_seed_byte_ns", &format!("{ctx}.egress"))?,
        seed_count,
        &format!("{ctx}.egress.per_seed_byte_ns"),
    )?;
    let in_pairs = parse_u128_pairs(
        require_field(in_obj, "per_seed_byte_ns", &format!("{ctx}.ingress"))?,
        seed_count,
        &format!("{ctx}.ingress.per_seed_byte_ns"),
    )?;
    let eg_b = parse_u64_array(
        require_field(eg_obj, "per_seed_bytes", &format!("{ctx}.egress"))?,
        seed_count,
        &format!("{ctx}.egress.per_seed_bytes"),
    )?;
    let in_b = parse_u64_array(
        require_field(in_obj, "per_seed_bytes", &format!("{ctx}.ingress"))?,
        seed_count,
        &format!("{ctx}.ingress.per_seed_bytes"),
    )?;

    for idx in 0..seed_count {
        if eg_pairs[idx].denominator != total_pairs[idx].denominator
            || in_pairs[idx].denominator != total_pairs[idx].denominator
        {
            return Err(CompareError::invalid(format!(
                "{ctx}: egress/ingress per_seed_byte_ns[{idx}] denominator disagrees with total"
            )));
        }
        let exp_eg_num = u128::from(eg_b[idx]) * u128::from(scale_ns);
        if eg_pairs[idx].numerator != exp_eg_num {
            return Err(CompareError::invalid(format!(
                "{ctx}.egress.per_seed_byte_ns[{idx}][0] ({}) disagrees with egress.per_seed_bytes[{idx}] ({}) * {scale_ns} ({exp_eg_num})",
                eg_pairs[idx].numerator, eg_b[idx]
            )));
        }
        let exp_in_num = u128::from(in_b[idx]) * u128::from(scale_ns);
        if in_pairs[idx].numerator != exp_in_num {
            return Err(CompareError::invalid(format!(
                "{ctx}.ingress.per_seed_byte_ns[{idx}][0] ({}) disagrees with ingress.per_seed_bytes[{idx}] ({}) * {scale_ns} ({exp_in_num})",
                in_pairs[idx].numerator, in_b[idx]
            )));
        }
        if eg_b[idx].checked_add(in_b[idx]) != Some(raw_wire[idx]) {
            return Err(CompareError::invalid(format!(
                "{ctx}: egress ({}) + ingress ({}) != per_seed_wire_bytes ({}) at seed index {idx}",
                eg_b[idx], in_b[idx], raw_wire[idx]
            )));
        }
        if eg_pairs[idx].numerator.checked_add(in_pairs[idx].numerator)
            != Some(total_pairs[idx].numerator)
        {
            return Err(CompareError::invalid(format!(
                "{ctx}: egress + ingress per_seed_byte_ns[{idx}] numerator disagrees with total"
            )));
        }
    }

    Ok(Some(ParsedTrafficRawBytes {
        total: raw_wire,
        egress: eg_b,
        ingress: in_b,
    }))
}
