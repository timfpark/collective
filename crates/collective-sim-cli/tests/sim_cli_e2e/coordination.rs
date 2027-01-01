use std::collections::BTreeMap;
use std::fs;
use std::process::Command;

use crate::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, run_cli,
};

#[test]
fn coordination_rejects_unbounded_or_protected_inputs() {
    for seeds in ["90000", "10000", "1000,1000", "1000..=1005"] {
        let output = run_cli(&["coordination-experiment", "--seeds", seeds]);
        assert_eq!(output.status.code(), Some(2));
    }
}

fn audit_charges(arm: &TestJson) {
    let costs = arm.obj()["costs"].obj();
    let calls = costs["all_calls"].arr();
    let attempts = &arm.obj()["measurements"].obj()["traffic"].obj()["all_attempts"];
    assert_eq!(
        calls
            .iter()
            .map(|c| c.obj()["requests"].as_u64())
            .sum::<u64>(),
        attempts.obj()["total"].as_u64()
    );
    for field in ["payload_bytes", "control_bytes"] {
        let sum = |rows: &[TestJson]| {
            rows.iter()
                .map(|r| r.obj()["wire"].obj()[field].as_u64())
                .sum::<u64>()
        };
        assert_eq!(sum(calls), costs["all_wire"].obj()[field].as_u64());
        assert_eq!(
            sum(costs["hosts"].arr()),
            costs["measured"].obj()[field].as_u64()
        );
    }
}

#[test]
fn coordination_replays_the_same_races_and_only_credits_the_replacement_flush() {
    let dir = TempTestDir::new("coordination");
    let run = |name| {
        let path = dir.path(name);
        let result = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["coordination-experiment", "--seeds=1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("coordination", &result);
        fs::read_to_string(path).unwrap()
    };
    let raw = run("first.json");
    assert!(raw == run("replay.json"));
    let report = TestJson::parse_and_assert_canonical_key_order(&raw);
    assert!(!report.obj()["complete"].as_bool());
    assert_eq!(report.obj()["keep"].as_str(), "a");
    let mut cases = BTreeMap::new();
    for row in report.obj()["runs"].arr() {
        let fixed = row.obj()["fixed"].obj();
        let profile = fixed["profile"].as_str();
        let case = fixed["fixture"].obj()["case"].as_str();
        let result = row.obj()["result"].obj();
        assert!(cases.insert((profile, case), result).is_none());
        let a = &result["a"];
        audit_charges(a);
        for name in ["jitter", "rendezvous", "intent"] {
            let b = &result["pairs"].obj()[name].obj()["candidate"];
            audit_charges(b);
            if case == "last-source" {
                assert!(a == b);
                assert!(b.obj()["risk"].obj()["below_two_ns"].as_u64() > 0);
            }
        }
    }
    for profile in ["direct", "tor", "dual"] {
        let joint = cases[&(profile, "simultaneous")];
        assert!(joint["overlapping_loss"].as_bool());
        let intent = &joint["pairs"].obj()["intent"].obj()["candidate"];
        assert!(intent.obj()["costs"].obj()["challenge_payload_bytes"].as_u64() > 0);
        assert!(
            intent.obj()["excess_byte_ns"].as_u128() < joint["a"].obj()["excess_byte_ns"].as_u128()
        );
        assert!(!cases[&(profile, "shifted")]["overlapping_loss"].as_bool());
    }

    let intent = |case| cases[&("direct", case)]["pairs"].obj()["intent"].obj()["candidate"].obj();
    let left = intent("abandoned");
    let decisions = left["decisions"].obj();
    assert_eq!(decisions["abandoned_reservations"].as_u64(), 1);
    assert_eq!(decisions["fallbacks"].as_u64(), 1);
    assert!(left["repairs"].obj()["verified_unflushed_bytes"].as_u64() > 0);
    for case in ["abandoned", "no-room", "misleading"] {
        let repair = intent(case)["repairs"].obj();
        assert!(!repair["gaps"].arr().is_empty());
        for gap in repair["gaps"].arr() {
            let winner = gap.obj()["restored_by"].obj();
            let opportunity = gap.obj()["opportunity"].obj();
            let pull = repair["pulls"].arr()[winner["pull"].as_u64() as usize].obj();
            assert_eq!(pull["host"].as_u64(), 2);
            assert_eq!(pull["object"], opportunity["object"]);
            assert_eq!(pull["flushed_ns"], opportunity["restored_ns"]);
            assert!(pull["verified_ns"].as_u64() <= pull["flushed_ns"].as_u64());
            assert!(pull["flushed_ns"].as_u64() <= opportunity["deadline_ns"].as_u64());
        }
    }
    let misleading = intent("misleading");
    assert!(misleading["decisions"].obj()["counts"].obj()["failed_challenge"].as_u64() > 0);
    assert!(
        misleading["costs"].obj()["all_calls"]
            .arr()
            .iter()
            .any(|c| c.obj()["outcome"].as_str() == "integrity_mismatch")
    );
    let returned = intent("return")["repairs"].obj();
    assert!(returned["gaps"].arr().is_empty());
    assert!(returned["cancelled_pulls"].as_u64() > 0);
    assert!(
        returned["pulls"]
            .arr()
            .iter()
            .all(|p| p.obj()["staged_ns"].is_null())
    );
}
