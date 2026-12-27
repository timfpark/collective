use std::collections::BTreeMap;
use std::fs;
use std::process::Command;

use super::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, sha256_hex_file,
};

type Row = BTreeMap<String, TestJson>;

fn decisions(row: &Row) -> Vec<&str> {
    row["update_attempts"]
        .arr()
        .iter()
        .map(|p| p.obj()["result"].as_str())
        .collect()
}

fn check_return(case: &str, inputs: &Row, pair: &Row, deadline: u64) {
    let fixed = pair["fixed_contacts"].obj();
    let scoped = pair["scoped_updates"].obj();
    assert_eq!(fixed["original_service_ns"], scoped["original_service_ns"]);
    assert_eq!(fixed["remembered_route"], scoped["remembered_route"]);
    assert!(decisions(fixed).is_empty());
    let refusal = matches!(case, "conflict" | "withdrawal" | "key_loss");
    assert_eq!(inputs["eligible"].as_bool(), !refusal);
    for (row, should_verify) in [
        (fixed, matches!(case, "unchanged" | "key_loss_reintroduced")),
        (scoped, !refusal && case != "delayed_past_deadline"),
    ] {
        assert!(row["elapsed_ns"].as_u64() <= deadline);
        if !should_verify {
            assert!(
                row["verified"].is_null() && row["verified_ns"].is_null(),
                "{case}"
            );
            continue;
        }
        let verified = row["verified"].obj();
        assert_eq!(verified["peer"], inputs["expected_peer"]);
        assert_eq!(verified["revision"], inputs["expected_revision"]);
        assert_eq!(row["elapsed_ns"], row["verified_ns"]);
        assert!((1..deadline).contains(&row["verified_ns"].as_u64()));
        if case == "key_loss_reintroduced" {
            assert_ne!(verified["peer"], inputs["initial_peer"]);
            assert_eq!(verified["lineage"], verified["peer"]);
            assert!(verified["previous_service_ns"].is_null());
        } else {
            assert_eq!(verified["lineage"], inputs["initial_peer"]);
            assert_eq!(verified["previous_service_ns"], row["original_service_ns"]);
        }
    }
    match case {
        "unchanged" | "key_loss_reintroduced" => assert_eq!(fixed, scoped),
        "old_address_reassigned" => {
            assert_eq!(fixed["outcome"].as_str(), "proof_rejected");
            assert!(fixed["wire_bytes"].as_u64() > 0);
            assert_eq!(scoped["dials"].as_u64(), 3);
        }
        "move" => {
            assert_eq!(decisions(scoped), ["timeout", "installed"]);
            assert_eq!(scoped["update_messages"].as_u64(), 3);
            assert_eq!(scoped["update_retries"].as_u64(), 1);
            let pulls = scoped["update_attempts"].arr();
            assert_eq!(pulls[0].obj()["cursor"], pulls[1].obj()["cursor"]);
            assert_eq!(pulls[0].obj()["reply_bytes"].as_u64(), 0);
        }
        "sleep_through_expiry" => {
            assert_eq!(fixed["outcome"].as_str(), "expired");
            assert_eq!(fixed["dials"].as_u64(), 0);
        }
        "reordered" => {
            assert_eq!(
                decisions(scoped),
                ["installed", "older_revision", "duplicate"]
            );
            assert_eq!(scoped["verified"].obj()["revision"].as_u64(), 3);
        }
        "delayed_past_deadline" => {
            assert_eq!(scoped["elapsed_ns"].as_u64(), deadline);
            assert_eq!(scoped["outcome"].as_str(), "deadline");
            let summary = inputs["summary"].obj()["scoped_updates"].obj();
            assert_eq!(summary["verified_reconnect_rate"].as_f64(), 0.0);
            assert!(summary["p50_ns"].is_null() && summary["p95_ns"].is_null());
            assert!(summary["latency_unmeasurable"].as_bool());
            assert!(summary["p50_censored"].as_bool() && summary["p95_censored"].as_bool());
        }
        "conflict" => {
            assert_eq!(decisions(scoped), ["installed", "conflict", "frozen"]);
            assert_eq!(scoped["outcome"].as_str(), "conflict");
        }
        "planned_rotation" => {
            assert_eq!(decisions(scoped), ["rotated", "installed"]);
            assert_ne!(scoped["verified"].obj()["peer"], inputs["initial_peer"]);
        }
        "withdrawal" => {
            assert_eq!(decisions(scoped), ["withdrawn", "retired_key"]);
            assert_eq!(scoped["outcome"].as_str(), "withdrawn");
        }
        "key_loss" => {
            assert_eq!(decisions(scoped), ["retired_key", "wrong_subject"]);
            assert_eq!(scoped["outcome"].as_str(), "key_loss");
            assert_eq!(fixed["dials"].as_u64(), 0);
        }
        _ => panic!("unexpected return case {case}"),
    }
}

fn check_scores(profile: &Row, arm: &str, mixed: bool, conditions: &Row) {
    let scores = profile["summary"].obj()[arm].obj();
    let mut times = Vec::new();
    let (mut bytes, mut messages, mut retries) = (0, 0, 0);
    for case in profile["cases"].obj().values() {
        for pair in case.obj()["pairs"].arr() {
            let row = pair.obj()[arm].obj();
            assert_eq!(
                row["other_live_sessions"].as_u64(),
                if mixed { 2 } else { 0 }
            );
            if !row["verified_ns"].is_null() {
                times.push(row["verified_ns"].as_u64());
            }
            let mut wire = 0;
            let mut frames = 0;
            for attempt in row["update_attempts"].arr() {
                let attempt = attempt.obj();
                for field in ["request_bytes", "reply_bytes"] {
                    wire += attempt[field].as_u64();
                    frames += u64::from(attempt[field].as_u64() > 0);
                }
            }
            assert!(wire <= conditions["max_update_bytes"].as_u64());
            assert!(wire <= row["wire_bytes"].as_u64());
            assert_eq!(wire, row["update_bytes"].as_u64());
            assert_eq!(frames, row["update_messages"].as_u64());
            bytes += wire;
            messages += frames;
            retries += row["update_retries"].as_u64();
        }
    }
    assert_eq!(scores["update_bytes"].as_u64(), bytes);
    assert_eq!(scores["update_messages"].as_u64(), messages);
    assert_eq!(scores["update_retries"].as_u64(), retries);
    assert_eq!(scores["expected_refusals"].as_u64(), 6);
    assert_eq!(scores["eligible_returns"].as_u64(), 16);
    assert_eq!(scores["new_identity_returns"].as_u64(), 2);
    let verified = times.len() as u64;
    assert_eq!(scores["verified_reconnects"].as_u64(), verified);
    assert_eq!(
        scores["verified_reconnect_rate"].as_f64(),
        verified as f64 / 16.0
    );
    assert_eq!(
        scores["failures"]
            .obj()
            .values()
            .map(TestJson::as_u64)
            .sum::<u64>(),
        16 - verified
    );
    times.sort_unstable();
    assert_eq!(
        scores["p50_ns"].as_u64(),
        times[times.len().div_ceil(2) - 1]
    );
    assert_eq!(scores["p95_ns"].as_u64(), *times.last().unwrap());
    assert_eq!(scores["p50_censored"].as_bool(), verified < 8);
    assert!(scores["p95_censored"].as_bool());
}

#[test]
fn reconnect_pairs_replay_and_count_only_verified_returns() {
    let temp = TempTestDir::new("reconnect");
    let run = |name| {
        let path = temp.path(name);
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["reconnect-experiment", "--seeds", "1004,1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("reconnect-experiment", &output);
        fs::read_to_string(path).unwrap()
    };
    let first = run("first.json");
    assert_eq!(first, run("second.json"));
    let json = TestJson::parse_and_assert_canonical_key_order(&first);
    let report = json.obj();
    let conditions = report["conditions"].obj();
    for name in ["direct", "tor", "dual"] {
        let profile = report["profiles"].obj()[name].obj();
        assert_eq!(
            profile["link_profile_sha256"].as_str(),
            sha256_hex_file(&repo_root().join(format!("scenarios/profiles/{name}.json")))
        );
        assert_eq!(
            profile["transport"].as_str(),
            if name == "direct" {
                "direct-tcp"
            } else {
                "tor"
            }
        );
        for (case, inputs) in profile["cases"].obj() {
            let pairs = inputs.obj()["pairs"].arr();
            assert_eq!(pairs.len(), 2);
            for (pair, seed) in pairs.iter().zip([1004, 1000]) {
                assert_eq!(pair.obj()["seed"].as_u64(), seed);
                check_return(
                    case,
                    inputs.obj(),
                    pair.obj(),
                    conditions["deadline_from_return_ns"].as_u64(),
                );
            }
        }
        for arm in ["fixed_contacts", "scoped_updates"] {
            check_scores(profile, arm, name == "dual", conditions);
        }
    }
}
