//! Human-readable terminal summary rendering and formatting helpers for
//! [`ScorecardReport`] and [`SuiteScorecardReport`].

use std::fmt::Write as _;

use super::summaries::{nanos_to_ms, nanos_to_secs};
use super::{PRE_SHARDING_OBJECTS_UNIT, ScorecardReport, SuiteScorecardReport};

impl SuiteScorecardReport {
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

impl ScorecardReport {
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
