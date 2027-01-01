use super::*;
use driver::navigation::logarithmic;
use resources::{Growth, RSS_LIMIT, TIME_LIMIT, field};

#[test]
fn pairs_alternate_and_unsupported_operations_never_get_zero_timings() {
    let a: Vec<_> = order(8, 0).collect();
    let b: Vec<_> = order(8, 1).collect();
    assert_eq!(a, [Arm::Eight, Arm::Catalog]);
    assert_eq!(b, [Arm::Catalog, Arm::Eight]);
    assert_eq!(order(9, 0).collect::<Vec<_>>(), [Arm::Catalog]);
    assert!(report::supported(Arm::Eight, 9, "open_warm").is_some());
    for key in ["detail_stalled", "first_128", "root_miss_cold"] {
        assert!(report::supported(Arm::Eight, 8, key).is_some());
        assert!(report::supported(Arm::Catalog, 8, key).is_none());
    }
    let censored = report::spread(&[1; 18], 20);
    assert_eq!(field(&censored, "p95").unwrap(), &Json::Null);
    let exact = report::spread(&(1..=19).collect::<Vec<_>>(), 20);
    assert_eq!(field(&exact, "p95").unwrap(), &Json::uint(19));
    let mut s = run::Sample::new(Arm::Catalog, 1000, Limits::default());
    s.time("open_cold", 9).unwrap();
    assert!(s.time("open_cold", 1).is_err());
}

#[test]
fn wrong_root_partial_delivery_and_linear_scans_fail_the_oracle() {
    let pop = Population::new(2, Draw::default()).unwrap();
    let town = pop.member(0).unwrap();
    let step = operations::page(&town, &[]);
    let receipt = format!("verified {} 5", town.root);
    driver::check_output(&step, &receipt, b"1890\n").unwrap();
    assert!(driver::check_output(&step, &receipt, b"1890").is_err());
    let wrong = format!("verified {} 5", pop.member(1).unwrap().root);
    assert!(driver::check_output(&step, &wrong, b"1890\n").is_err());
    let absent = operations::step("open", "town/no", "absent");
    assert!(driver::check_output(&absent, "absent", b"prefix").is_err());
    assert!(logarithmic(10_000, 15));
    assert!(!logarithmic(10_000, 0));
    assert!(!logarithmic(10_000, 10_000));
}

#[test]
fn missing_live_heap_cannot_be_replaced_by_resident_or_catalog_charges() {
    let mut growth = Growth {
        live: None,
        resident: Some(40_960_000),
        startup: 4096,
        count: 10_000,
    };
    let verdict = |g: &Growth, metric| {
        field(field(&g.json(), metric).unwrap(), "within_limit")
            .unwrap()
            .clone()
    };
    assert_eq!(verdict(&growth, "live_excluding_raw"), Json::Null);
    assert_eq!(verdict(&growth, "resident_including_raw"), Json::Bool(true));
    growth.live = Some(20_480_001);
    assert_eq!(verdict(&growth, "live_excluding_raw"), Json::Bool(false));
    growth.count = 9_999;
    assert_eq!(verdict(&growth, "resident_including_raw"), Json::Null);
    assert_eq!(run::bound(TIME_LIMIT, 0), Some("time_limit"));
    assert_eq!(run::bound(Duration::ZERO, RSS_LIMIT), Some("rss_limit"));
}

#[test]
fn incomplete_or_mixed_control_frames_never_deliver_a_result() {
    use std::io::Write;
    use std::os::unix::net::UnixStream;

    for bytes in [
        &b"\x00\x05open"[..],
        b"\x00\x02okextra",
        b"\x40\x01",
        b"\x00\x01\xff",
    ] {
        let (mut owner, stream) = UnixStream::pair().unwrap();
        owner.write_all(bytes).unwrap();
        drop(owner);
        assert!(
            process::Exchange {
                stream,
                start: Instant::now()
            }
            .finish()
            .is_err()
        );
    }
}

#[test]
#[ignore = "set SCM_TRIAL_OWNER to the release membership-trial binary; no timing assertion"]
fn ten_thousand_real_joins_and_drains() {
    let owner = PathBuf::from(std::env::var_os("SCM_TRIAL_OWNER").expect("set SCM_TRIAL_OWNER"))
        .canonicalize()
        .unwrap();
    let args = Args {
        mode: "smoke".into(),
        owner,
        probe: None,
        hardware: "test".into(),
        rustc: "test".into(),
        output: PathBuf::new(),
    };
    let work = Fixture::new(10_000, &[1000]).unwrap();
    let case = Case {
        args: &args,
        work: &work,
        mode: Mode::Host,
        arm: Arm::Catalog,
        seed: 1000,
    };
    let trial = run::trial(case, Limits::default()).unwrap();
    assert_eq!(trial.failure, None);
    assert_eq!(trial.verified, 10_000);
    assert_eq!(trial.traffic["population"].requests, 10_000);
    assert_eq!(trial.traffic["idle"].requests, 0);
    assert!(trial.times.contains_key("shutdown_active"));
    assert!(trial.snapshots.contains_key("after_leave"));
}
