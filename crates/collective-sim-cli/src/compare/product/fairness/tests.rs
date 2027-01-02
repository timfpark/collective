use collective_runtime::InstantNs;
use collective_sim::{HostActivity, HostState, UploadSpan};

use super::rolling::{Peak, peak};
use super::score::Scores;
use super::*;
use crate::stage2::fairness::{Load, Slot, Window};

fn at(seconds: u64) -> InstantNs {
    InstantNs::from_nanos(seconds * NANOS_PER_SEC)
}

fn load(cohort: &str, bps: u64, seconds: u64, bytes: u64) -> Load {
    let activity = HostActivity {
        start: at(0),
        end: at(120),
        online: (seconds > 0)
            .then(|| at(0)..at(seconds))
            .into_iter()
            .collect(),
        uploads: (bytes > 0)
            .then(|| UploadSpan {
                start: at(0),
                bytes,
            })
            .into_iter()
            .collect(),
        peak_live_bytes: 0,
        peak_durable_bytes: 0,
        truncated: false,
    };
    Load {
        slot: Slot {
            cohort: cohort.into(),
            honest: true,
            participating: true,
            inbound: true,
            uplink_bps: bps,
            budget_bytes: 100,
        },
        measured: Window::measure(&activity, bps, at(0), at(120)).unwrap(),
        activity,
        end_state: HostState::Running,
        ingress_bytes: 0,
        pinned_count: 0,
        pinned_evictions: 0,
    }
}

fn metric<'a>(plan: &'a Plan, name: &str, cohort: Option<&str>) -> &'a Metric {
    plan.metrics
        .iter()
        .find(|m| m.name == name && m.cohort == cohort)
        .unwrap()
}

fn ratio(n: u64, d: u64) -> Json {
    Json::Array(vec![Json::uint(n), Json::uint(d)])
}

#[test]
fn same_bill_proportional_on_unequal_lines_or_one_home_hotspot() {
    let plan = plan(Suite::PrSmoke).unwrap();
    // With different uptimes the two capacities are exactly 1:160.
    let allocation = |home| {
        Scores::compute(&[
            load("broadband", 15_000_000, 50, home),
            load("fiber", 1_000_000_000, 120, 80_500_000 - home),
        ])
        .unwrap()
        .0
    };
    let fair = allocation(500_000);
    let hot = allocation(80_500_000);
    let raw = |scores: &Scores, name, cohort| scores.read(metric(&plan, name, cohort)).unwrap().raw;
    for scores in [&fair, &hot] {
        assert_eq!(
            raw(scores, "honest_egress_bytes", None),
            Json::uint(80_500_000)
        );
    }
    for name in [
        "capacity_share_p10",
        "capacity_share_p50",
        "capacity_share_p90",
        "busiest_capacity_adjusted_share",
    ] {
        assert_eq!(raw(&fair, name, None), ratio(1, 1));
    }
    assert_eq!(raw(&hot, "capacity_share_p10", None), ratio(0, 1));
    assert_eq!(
        raw(&hot, "busiest_capacity_adjusted_share", None),
        ratio(161, 1)
    );
    assert_eq!(
        raw(&hot, "capacity_share_p90", Some("broadband")),
        ratio(161, 1)
    );
    assert_eq!(raw(&hot, "capacity_share_p50", Some("fiber")), ratio(0, 1));
    assert_eq!(
        raw(&fair, "busiest_uplink_utilization", None),
        ratio(2, 375)
    );
    assert_eq!(
        raw(&hot, "busiest_uplink_utilization", None),
        ratio(322, 375)
    );
}

#[test]
fn serving_exclusions_do_not_hide_busy_readers_or_cancel_idle_capacity() {
    let plan = plan(Suite::PrSmoke).unwrap();
    let mut reader = load("broadband", 80, 120, 1_200);
    reader.slot.budget_bytes = 0;
    let mut patron = load("broadband", 80, 120, 180);
    patron.slot.participating = false;
    let mut nat = load("nat_broadband", 80, 120, 900);
    nat.slot.inbound = false;
    let mut hostile = load("fiber", 800, 120, 12_000);
    hostile.slot.honest = false;
    let (scores, details) = Scores::compute(&[
        load("broadband", 80, 120, 100),
        load("broadband", 80, 120, 0),
        load("broadband", 80, 0, 0),
        load("fiber", 0, 120, 40_000),
        nat,
        reader,
        patron,
        hostile,
    ])
    .unwrap();
    let read = |name, cohort| scores.read(metric(&plan, name, cohort)).unwrap();
    let high = read("capacity_share_p90", None);
    assert_eq!((high.checked, high.eligible, high.raw), (7, 2, ratio(2, 1)));
    assert_eq!(read("busiest_uplink_utilization", None).raw, ratio(1, 1));
    assert_eq!(
        read("peak_window_uplink_utilization", None).raw,
        ratio(1, 1)
    );
    assert_eq!(
        read("busiest_uplink_utilization", Some("nat_broadband")).raw,
        ratio(3, 4)
    );
    assert_eq!(
        read("capacity_share_p10", Some("nat_broadband")).reason,
        Some("no_eligible_contributors")
    );
    assert_eq!(
        read("busiest_uplink_utilization", Some("fiber")).reason,
        Some("no_online_capacity")
    );
    let all = details.as_object().unwrap()["community"]
        .as_object()
        .unwrap();
    assert_eq!(all["eligible_idle"], Json::uint(1));
    assert_eq!(
        all["excluded"],
        object([
            ("offline", Json::uint(1)),
            ("read_only", Json::uint(2)),
            ("unreachable", Json::uint(1)),
            ("zero_capacity", Json::uint(1)),
        ])
    );
}

#[test]
fn class_diagnostics_exclude_no_consumption_and_use_peak_durable_headroom() {
    let plan = plan(Suite::PrSmoke).unwrap();
    let mut hosts = (1..=10)
        .map(|i| {
            let mut h = load("broadband", 80, 120, 10 * i);
            h.ingress_bytes = if i == 10 { 0 } else { 5 };
            h.activity.peak_durable_bytes = i * 10;
            h.activity.peak_live_bytes = 100;
            h
        })
        .collect::<Vec<_>>();
    hosts.push(load("fiber", 800, 120, 0));
    let (scores, diagnostics) = Scores::compute(&hosts).unwrap();
    let read = |name| scores.read(metric(&plan, name, Some("broadband"))).unwrap();
    assert_eq!(read("capacity_share_p10").raw, ratio(4, 11));
    assert_eq!(read("capacity_share_p50").raw, ratio(20, 11));
    assert_eq!(read("capacity_share_p90").raw, ratio(36, 11));
    assert_eq!(read("busiest_capacity_adjusted_share").raw, ratio(40, 11));
    assert_eq!(read("serve_consume_p10").eligible, 9);
    assert_eq!(read("serve_consume_p10").raw, ratio(10, 5));
    assert_eq!(read("serve_consume_p90").raw, ratio(90, 5));
    assert_eq!(read("storage_utilization_p10").raw, ratio(10, 100));
    assert_eq!(read("storage_utilization_p90").raw, ratio(90, 100));
    let first = diagnostics.as_object().unwrap()["per_host"]
        .as_array()
        .unwrap()[0]
        .as_object()
        .unwrap();
    assert_eq!(first["durable_headroom_bytes"], Json::uint(90));
    assert_eq!(first["live_headroom_bytes"], Json::uint(0));
}

#[test]
fn idle_minute_and_no_qualifying_minute_have_distinct_reasons() {
    let plan = plan(Suite::PrSmoke).unwrap();
    let scores = Scores::compute(&[load("mobile", 80, 29, 0), load("fiber", 80, 120, 0)])
        .unwrap()
        .0;
    let read = |name, cohort| scores.read(metric(&plan, name, cohort)).unwrap();
    assert_eq!(read("capacity_share_p10", None).reason, Some("no_egress"));
    assert_eq!(
        read("busiest_uplink_utilization", None).reason,
        Some("no_egress")
    );
    assert_eq!(
        read("peak_window_uplink_utilization", Some("mobile")).reason,
        Some("no_qualifying_minute")
    );
    assert_eq!(
        read("peak_window_uplink_utilization", Some("fiber")).reason,
        Some("no_egress")
    );
    assert_eq!(
        read("serve_consume_p90", Some("mobile")).reason,
        Some("no_consumers")
    );
}

#[test]
fn rolling_minute_spans_a_bucket_edge_and_clips_at_exactly_thirty_online_seconds() {
    let mut activity = load("broadband", 80, 120, 80).activity;
    activity.uploads[0].start = at(56);
    activity.online = vec![at(0)..at(20), at(50)..at(70), at(80)..at(90)];
    for start in [0, 60] {
        let fixed = Window::measure(&activity, 80, at(start), at(start + 60)).unwrap();
        assert_eq!(fixed.egress_bytes, 40);
    }
    assert_eq!(
        peak(&activity, 80).unwrap(),
        Some(Peak {
            start_ns: 4 * NANOS_PER_SEC,
            online_ns: 30 * NANOS_PER_SEC,
            egress_bytes: 80,
        })
    );
    activity.online = vec![at(20)..at(65)];
    assert_eq!(
        peak(&activity, 80).unwrap().unwrap().start_ns,
        35 * NANOS_PER_SEC
    );
    activity.online = vec![at(35)..InstantNs::from_nanos(65 * NANOS_PER_SEC - 1)];
    assert!(peak(&activity, 80).unwrap().is_none());
}

#[test]
fn rolling_search_finds_fractional_byte_ticks_between_span_edges() {
    let mut activity = load("broadband", 15_000_000, 120, 100).activity;
    let minute = 60 * NANOS_PER_SEC;
    activity.end = InstantNs::from_nanos(minute + 16_000);
    activity.online = vec![activity.start..activity.end];
    activity.uploads.push(UploadSpan {
        start: InstantNs::from_nanos(minute - 120),
        bytes: 30,
    });
    // Both edges are moving at 3 B / 1600 ns. The right edge earns its
    // first byte before the left loses one, with no span boundary nearby.
    let best = peak(&activity, 15_000_000).unwrap().unwrap();
    assert_eq!((best.start_ns, best.egress_bytes), (414, 101));
    for ns in 0..=16_000 {
        let actual = Window::measure(
            &activity,
            15_000_000,
            InstantNs::from_nanos(ns),
            InstantNs::from_nanos(ns + minute),
        )
        .unwrap();
        assert!(actual.egress_bytes <= best.egress_bytes);
    }
}

#[test]
fn matching_trace_alone_cannot_clear_a_changed_fairness_replay() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::compare::product::report::{Build, Report};

    let mut plan = plan(Suite::PrSmoke).unwrap();
    plan.seeds = &[1000];
    plan.observe = |metric, seed, control| {
        static REPLAY: AtomicBool = AtomicBool::new(false);
        let mut input = audit::observe(metric, seed, control)?;
        if REPLAY.swap(true, Ordering::Relaxed) {
            let Json::Object(fields) = &mut input else {
                panic!()
            };
            fields.insert("trace_events".into(), Json::uint(1));
        }
        Ok(input)
    };
    let build = Build {
        revision: "a".repeat(40),
        sha256: "b".repeat(64),
        control: false,
    };
    let err = Report::collect(&plan, build).err().unwrap();
    assert!(err.to_string().contains("replay mismatch"));
}
