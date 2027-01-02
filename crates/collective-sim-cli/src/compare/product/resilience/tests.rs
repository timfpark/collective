use super::score::{Group, Host, ratio};
use super::*;
use crate::compare::json_helpers::parse_u64_pairs;

fn arm(wire: u128) -> Arm {
    Arm {
        trace: "a".repeat(64),
        safety: Json::Null,
        all: Group::default(),
        cohorts: COHORTS.map(|name| (name, Group::default())).into(),
        recovered: true,
        corpus: 1,
        wire,
        values: BTreeMap::new(),
    }
}

fn reader(attempts: u64, verified: u64) -> Host {
    Host {
        honest: true,
        attempts,
        verified,
        online_ns: 2 * fixture::ISOLATION_WINDOW,
        ..Host::default()
    }
}

fn sample(plan: &Plan, name: &str, clean: &Arm, degraded: &Arm) -> (Json, BTreeMap<String, Json>) {
    let metric = plan
        .metrics
        .iter()
        .find(|m| m.name == name && m.arm == Some("interruption"))
        .unwrap();
    let mut detail = BTreeMap::new();
    let sample = degraded.sample(clean, metric, &mut detail).unwrap();
    (sample, detail)
}

fn delta(raw: &Json) -> f64 {
    let pair = parse_u64_pairs(raw, 2, "rates").unwrap();
    points(shift(pair[0], pair[1]).unwrap())
}

#[test]
fn lower_traffic_loses_two_pages_and_does_not_complete_recovery() {
    let plan = plan(Suite::PrSmoke).unwrap();
    let (mut clean, mut bad) = (arm(1000), arm(750));
    clean.add("mobile", &reader(5, 5)).unwrap();
    bad.add("mobile", &reader(5, 3)).unwrap();
    bad.recovered = false;
    let (reads, detail) = sample(&plan, SUCCESS, &clean, &bad);
    assert_eq!(reads.as_object().unwrap()["raw"], ratio(3, 5));
    assert_eq!(detail["lower_traffic_with_fewer_reads"], Json::Bool(true));
    assert_eq!(
        sample(&plan, RECOVERY, &clean, &bad).0.as_object().unwrap()["raw"],
        ratio(0, 1)
    );
    for (name, before, after, expected) in [
        ("wire_bytes", Json::uint(500), Json::uint(375), ratio(3, 4)),
        ("ttfp_p50", Json::uint(40), Json::uint(60), ratio(3, 2)),
        (
            "read_bandwidth_amplification",
            ratio(500, 400),
            ratio(375, 240),
            ratio(5, 4),
        ),
        (
            "storage_gb_per_useful_gb",
            ratio(6, 4),
            ratio(9, 3),
            ratio(2, 1),
        ),
        (
            "traffic_gb_per_useful_gb",
            ratio(1000, 200),
            ratio(750, 200),
            ratio(3, 4),
        ),
        (
            "bytes_sent_per_edit",
            Json::uint(30),
            Json::uint(60),
            ratio(2, 1),
        ),
        ("capacity_share_p90", ratio(3, 2), ratio(9, 4), ratio(3, 2)),
    ] {
        clean.values.insert(name, before.clone());
        bad.values.insert(name, after.clone());
        let (result, detail) = sample(&plan, name, &clean, &bad);
        assert_eq!(detail["clean"], before);
        assert_eq!(detail["degraded"], after);
        assert_eq!(result.as_object().unwrap()["raw"], expected, "{name}");
    }
    for (name, a, b, expected) in [
        ("read_success_delta", ratio(5, 5), ratio(3, 5), -40.0),
        ("data_loss_fraction", ratio(0, 10), ratio(2, 10), 20.0),
        ("busiest_uplink_utilization", ratio(1, 2), ratio(3, 4), 25.0),
        (
            "peak_window_uplink_utilization",
            ratio(4, 5),
            ratio(2, 5),
            -40.0,
        ),
        (
            "busiest_storage_utilization",
            ratio(7, 10),
            ratio(7, 10),
            0.0,
        ),
    ] {
        clean.values.insert(name, a);
        bad.values.insert(name, b);
        let (result, _) = sample(&plan, name, &clean, &bad);
        assert_eq!(
            delta(&result.as_object().unwrap()["raw"]),
            expected,
            "{name}"
        );
    }
    for name in [
        "ttfp_p95",
        "recovery_time_ns",
        "time_below_k2_ns",
        "propagation_duration_ns",
    ] {
        clean.values.insert(name, Json::uint(12));
        bad.values.insert(name, Json::Null);
        let (result, detail) = sample(&plan, name, &clean, &bad);
        assert!(result.as_object().unwrap()["raw"].is_null());
        assert_eq!(detail["degradation"].as_str(), Some("FAILED"));
    }
    clean.values.insert("time_below_k2_ns", Json::uint(0));
    bad.values.insert("time_below_k2_ns", Json::uint(17));
    let (result, detail) = sample(&plan, "time_below_k2_ns", &clean, &bad);
    assert!(result.as_object().unwrap()["raw"].is_null());
    assert_eq!(detail["difference"], Json::uint(17));
    assert_eq!(detail["absolute_unit"].as_str(), Some("ns"));
    let (result, detail) = sample(&plan, "recovery_time_ns", &bad, &clean);
    assert!(result.as_object().unwrap()["raw"].is_null());
    assert_eq!(detail["reason"].as_str(), Some("control_unavailable"));
}

#[test]
fn eight_of_ten_in_both_arms_hides_the_only_mobile_reader() {
    let plan = plan(Suite::PrSmoke).unwrap();
    let (mut clean, mut bad) = (arm(100), arm(100));
    clean.add("fiber", &reader(9, 7)).unwrap();
    clean.add("mobile", &reader(1, 1)).unwrap();
    bad.add(
        "fiber",
        &Host {
            longest_isolation_ns: fixture::ISOLATION_WINDOW,
            longest_hold_ns: Some(10),
            peak: 2,
            ..reader(9, 8)
        },
    )
    .unwrap();
    bad.add(
        "mobile",
        &Host {
            longest_isolation_ns: fixture::ISOLATION_WINDOW + 1,
            longest_hold_ns: Some(17),
            peak: 1,
            pending: 1,
            ..reader(1, 0)
        },
    )
    .unwrap();
    bad.add(
        "mobile",
        &Host {
            honest: true,
            ..Host::default()
        },
    )
    .unwrap();
    bad.add(
        "mobile",
        &Host {
            honest: false,
            longest_hold_ns: Some(100),
            peak: 20,
            ..reader(100, 100)
        },
    )
    .unwrap();
    let (reads, detail) = sample(&plan, SUCCESS, &clean, &bad);
    assert_eq!(reads.as_object().unwrap()["raw"], ratio(8, 10));
    let all = detail["community"].as_object().unwrap();
    assert_eq!(all["read_success_delta_pp"].as_f64(), Some(0.0));
    assert_eq!(all["honest_hosts"], Json::uint(3));
    assert_eq!(all["sleeping_throughout"], Json::uint(1));
    assert_eq!(all[ISOLATION], ratio(1, 2));
    let groups = detail["cohorts"].as_object().unwrap();
    let mobile = groups["mobile"].as_object().unwrap();
    assert_eq!(mobile[SUCCESS], ratio(0, 1));
    assert_eq!(mobile[ISOLATION], ratio(1, 1));
    assert_eq!(groups["fiber"].as_object().unwrap()[ISOLATION], ratio(0, 1));
    let empty = groups["tor_only"].as_object().unwrap();
    assert!(empty[SUCCESS].is_null() && empty[ISOLATION].is_null());
    let (worst, detail) = sample(&plan, WORST, &clean, &bad);
    assert_eq!(worst.as_object().unwrap()["eligible"], Json::uint(2));
    assert_eq!(detail["cohort"].as_str(), Some("mobile"));
    assert_eq!(delta(&worst.as_object().unwrap()["raw"]), -100.0);
    let (hold, detail) = sample(&plan, LONGEST, &clean, &bad);
    assert_eq!(hold.as_object().unwrap()["raw"], Json::uint(17));
    assert_eq!(detail["censored_at_end"], Json::uint(1));
    assert_eq!(
        sample(&plan, PEAK, &clean, &bad).0.as_object().unwrap()["raw"],
        Json::uint(2)
    );
}

#[test]
fn no_eligible_control_has_no_delta_and_no_observed_hold_is_not_zero() {
    let plan = plan(Suite::PrSmoke).unwrap();
    let (mut clean, mut degraded) = (arm(0), arm(0));
    clean
        .add(
            "mobile",
            &Host {
                honest: true,
                ..Host::default()
            },
        )
        .unwrap();
    degraded.add("mobile", &reader(1, 0)).unwrap();
    let (worst, detail) = sample(&plan, WORST, &clean, &degraded);
    assert_eq!(worst.as_object().unwrap()["eligible"], Json::uint(0));
    assert!(worst.as_object().unwrap()["raw"].is_null() && detail["cohort"].is_null());
    let (_, detail) = sample(&plan, SUCCESS, &clean, &degraded);
    let mobile = detail["cohorts"].as_object().unwrap()["mobile"]
        .as_object()
        .unwrap();
    assert!(mobile["read_success_delta_pp"].is_null());
    assert_eq!(
        mobile["delta_unavailable"].as_str(),
        Some("no_eligible_control_reads")
    );
    for name in [ISOLATION, LONGEST, PEAK] {
        assert!(sample(&plan, name, &clean, &clean).0.as_object().unwrap()["raw"].is_null());
    }
    clean
        .values
        .insert("read_bandwidth_amplification", ratio(100, 50));
    degraded
        .values
        .insert("read_bandwidth_amplification", Json::Null);
    let (bytes, detail) = sample(&plan, "read_bandwidth_amplification", &clean, &degraded);
    assert!(bytes.as_object().unwrap()["raw"].is_null());
    assert_eq!(detail["degradation"].as_str(), Some("unavailable"));
}
