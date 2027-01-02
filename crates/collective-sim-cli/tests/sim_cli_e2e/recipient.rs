use crate::harness::run_cli;

#[cfg(not(feature = "recipient-trial"))]
#[test]
fn recipient_experiment_is_opt_in() {
    let result = run_cli(&["recipient-experiment"]);
    assert_eq!(result.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&result.stderr).contains("--features recipient-trial"));
}

#[cfg(feature = "recipient-trial")]
#[test]
fn recipient_experiment_keeps_local_timing_and_protected_seeds_out_of_replay() {
    for args in [
        &["--benchmark", "xwing", "--seeds", "1000"][..],
        &["--benchmark=unknown"],
        &["--seeds=90000"],
    ] {
        let result = run_cli(&[&["recipient-experiment"][..], args].concat());
        assert_eq!(result.status.code(), Some(2));
    }
}

#[cfg(feature = "recipient-trial")]
#[test]
fn recipient_experiment_replays_complete_grants_and_charges_only_missing_objects() {
    use crate::harness::{BIN_PATH, TestJson, assert_compare_succeeded, repo_root};
    use std::process::Command;

    let run = || {
        let result = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["recipient-experiment", "--seeds=1000"])
            .output()
            .unwrap();
        assert_compare_succeeded("recipient experiment", &result);
        String::from_utf8(result.stdout).unwrap()
    };
    let text = run();
    assert!(text == run());
    assert!(!text.contains("wall_ns") && !text.contains("cpu_us"));
    let report = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = report.obj();
    assert_eq!(report["decision"].as_str(), "no_go");
    assert!(!report["blockers"].arr().is_empty());
    let profiles = report["candidates"].arr();
    assert_eq!(profiles.len(), 2);
    for profile in profiles.iter().map(TestJson::obj) {
        assert_eq!(profile["eligibility"].as_str(), "blocked");
        let cases = profile["cases"].arr();
        assert_eq!(cases.len(), 3);
        for (case, n) in cases.iter().map(TestJson::obj).zip([1, 5, 1000]) {
            let grants = case["grants"].obj();
            let observations = case["observations"].obj();
            let offline = observations["offline"].obj();
            assert_eq!(offline["round_trips"].as_u64(), 0);
            assert_eq!(offline["revoked_attempts"].as_u64(), n);
            assert_eq!(offline["recovery_attempts"].as_u64(), n);
            for net in ["direct", "tor"] {
                let sample = observations["profiles"].obj()[net].arr()[0].obj();
                let backup = sample["backup"].obj();
                for (op, readers, trips) in [
                    ("initial", n, 6),
                    ("add", n + 1, 1),
                    ("album", 1, 1),
                    ("revoke", n, 4),
                ] {
                    let grant = grants[op].obj();
                    let row = backup[op].obj();
                    assert_eq!(row["round_trips"].as_u64(), trips);
                    assert_eq!(grant["recipients"].as_u64(), readers);
                    assert_eq!(
                        grant["envelope_and_keys_bytes"].as_u64(),
                        grant["envelope_bytes"].as_u64()
                            + readers
                                * (profile["public_key_bytes_each"].as_u64()
                                    + profile["private_key_bytes_each"].as_u64())
                    );
                    assert_eq!(row["new_object_bytes"], row["response_bytes"]);
                }
                assert_eq!(
                    backup["add"].obj()["response_bytes"],
                    grants["add"].obj()["envelope_bytes"]
                );
                assert_eq!(
                    backup["album"].obj()["response_bytes"],
                    grants["album"].obj()["envelope_bytes"]
                );
                let restored = sample["recovery"].obj()["latest"].obj();
                assert_eq!(restored["round_trips"].as_u64(), 6);
                assert_eq!(
                    restored["new_object_bytes"],
                    backup["revoke"].obj()["closure_bytes"]
                );
            }
        }
    }
}
