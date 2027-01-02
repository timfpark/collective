use std::collections::BTreeMap;
use std::fs;
use std::process::Command;

use super::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, sha256_hex_file,
};

type Row = BTreeMap<String, TestJson>;

const HYGIENE: [(&str, &str); 5] = [
    ("identity_or_endpoint_overlap_count", "dial_windows"),
    ("outsider_private_leak_count", "private_membership_checks"),
    ("wire_key_or_pin_leak_count", "key_or_pin_frames"),
    ("circuit_isolation_violation_count", "transfers"),
    ("forbidden_direct_dials", "tor_only_dials"),
];

fn decisions(row: &Row) -> Vec<&str> {
    row["update_attempts"]
        .arr()
        .iter()
        .map(|p| p.obj()["result"].as_str())
        .collect()
}

#[test]
fn scoped_audit_covers_both_arms_and_shared_roles_without_changing_the_trial() {
    let temp = TempTestDir::new("reconnect-audit");
    let run = |audit| {
        let path = temp.path("report.json");
        let mut command = Command::new(BIN_PATH);
        command
            .current_dir(repo_root())
            .args(["reconnect-experiment", "--seeds=1000"]);
        if audit {
            command.arg("--audit");
        }
        let output = command.arg("--output").arg(&path).output().unwrap();
        assert_compare_succeeded("reconnect audit", &output);
        fs::read_to_string(path).unwrap()
    };
    let plain = TestJson::parse_and_assert_canonical_key_order(&run(false));
    let first = run(true);
    assert!(first == run(true), "audit replay changed");
    let report = TestJson::parse_and_assert_canonical_key_order(&first);
    let check = |audit: &Row, profile: &str| {
        assert_eq!(audit["emitted_events"], audit["inspected_events"]);
        assert!(audit["emitted_events"].as_u64() > 0);
        assert_eq!(audit["closed_sessions"], audit["dials"]);
        let coverage = audit["coverage"].obj();
        assert_eq!(coverage["dial_windows"], audit["dials"]);
        assert_eq!(
            coverage["transfers"].as_u64(),
            audit["handshakes"].as_u64() + audit["requests"].as_u64()
        );
        for (field, unit) in HYGIENE {
            let exercised = match unit {
                "private_membership_checks" => profile == "dual",
                "tor_only_dials" => profile != "direct",
                "key_or_pin_frames" => audit["requests"].as_u64() > 0,
                _ => true,
            };
            if exercised {
                assert!(coverage[unit].as_u64() > 0);
                assert_eq!(audit[field].as_u64(), 0);
            } else {
                assert!(coverage[unit].is_null() && audit[field].is_null());
            }
        }
    };
    let profiles = report.obj()["profiles"].obj();
    assert!(
        profiles
            .keys()
            .map(String::as_str)
            .eq(["direct", "dual", "tor"])
    );
    for (name, profile) in profiles {
        let original = plain.obj()["profiles"].obj()[name].obj();
        assert_eq!(profile.obj()["summary"], original["summary"]);
        assert!(
            profile.obj()["cases"]
                .obj()
                .keys()
                .eq(original["cases"].obj().keys())
        );
        for (case, trials) in profile.obj()["cases"].obj() {
            let baseline = original["cases"].obj()[case].obj()["pairs"].arr()[0].obj();
            let pair = trials.obj()["pairs"].arr()[0].obj();
            assert_eq!(pair["seed"].as_u64(), 1000);
            for arm in ["fixed_contacts", "scoped_updates"] {
                let row = pair[arm].obj();
                for (field, value) in baseline[arm].obj() {
                    assert!(
                        row[field] == *value,
                        "audit changed {name}/{case}/{arm}/{field}"
                    );
                }
                let audit = row["audit"].obj();
                check(audit, name);
                assert_eq!(audit["retries"], row["update_retries"]);
                assert_eq!(
                    audit["requests"].as_u64(),
                    row["update_attempts"].arr().len() as u64
                );
                assert_eq!(audit["advertisements"], audit["replies"]);
                assert!(audit["dials"].as_u64() > row["dials"].as_u64());
                if case == "old_address_reassigned" {
                    assert!(audit["failed_dials"].as_u64() > 0);
                    assert_eq!(audit["hosts"].as_u64(), 4);
                }
                if case == "sleep_through_expiry" {
                    assert!(audit["rejected_lookups"].as_u64() > 0);
                }
                if case == "move" && arm == "scoped_updates" {
                    assert!(audit["tx_bytes"].as_u64() > audit["rx_bytes"].as_u64());
                    assert_eq!(audit["dropped_requests"].as_u64(), 1);
                } else {
                    assert_eq!(audit["dropped_requests"].as_u64(), 0);
                }
            }
        }
    }
    let dual = profiles["dual"].obj();
    let roles = dual["shared_roles"].arr()[0].obj();
    assert_eq!(roles["seed"].as_u64(), 1000);
    let audit = roles["audit"].obj();
    check(audit, "dual");
    assert!(audit["chunks"].as_u64() > 0 && audit["circuit_reuses"].as_u64() > 0);
    assert!(audit["connection_reuses"].as_u64() > 0);
    assert!(audit["publication_windows"].as_u64() > 1);
    assert_eq!(audit["advertisements"], audit["publication_windows"]);
    assert_eq!(audit["tx_bytes"], audit["rx_bytes"]);

    let moved =
        dual["cases"].obj()["move"].obj()["pairs"].arr()[0].obj()["scoped_updates"].obj()["audit"]
            .obj();
    check_hygiene(roles["privacy_hygiene"].obj(), audit, moved);
    // A successful cargo test alone cannot distinguish an ignored audit.
    if let Some(dir) = std::env::var_os("COLLECTIVE_PR_CAPTURE_DIR") {
        fs::File::create_new(std::path::Path::new(&dir).join("scoped_sessions.checked"))
            .expect("record scoped audit coverage for the PR check");
    }
}

fn check_hygiene(fixture: &Row, audit: &Row, moved: &Row) {
    assert_eq!(fixture["fixture_id"].as_str(), "scoped_sessions");
    assert_eq!(fixture["version"].as_u64(), 1);
    assert_eq!(
        fixture["case_ids"]
            .arr()
            .iter()
            .map(TestJson::as_str)
            .collect::<Vec<_>>(),
        ["shared_roles", "move/scoped_updates"]
    );
    let invariants = fixture["invariants"].obj();
    assert_eq!(invariants.len(), HYGIENE.len());
    for (field, unit) in HYGIENE {
        let row = invariants[field].obj();
        assert_eq!(row.len(), 2);
        assert_eq!(row["violations"].as_u64(), 0);
        assert_eq!(
            row[unit].as_u64(),
            audit["coverage"].obj()[unit].as_u64() + moved["coverage"].obj()[unit].as_u64()
        );
    }
    let totals = [
        "emitted_events",
        "inspected_events",
        "closed_sessions",
        "connections",
        "connection_reuses",
        "dropped_requests",
        "failed_dials",
        "retries",
        "publication_windows",
        "circuits",
        "circuit_reuses",
        "reused_streams",
        "chunks",
        "visible_links",
    ];
    for field in totals {
        assert!(fixture[field].as_u64() > 0, "{field}");
        assert_eq!(
            fixture[field].as_u64(),
            audit[field].as_u64() + moved[field].as_u64()
        );
    }
    assert_eq!(fixture["key_markers"].as_u64(), 10);
    assert_eq!(fixture["private_pools"].as_u64(), 2);
    assert!(fixture["scope_switches"].as_u64() > 0);
    assert_eq!(fixture.len(), totals.len() + 7, "unexpected fixture fields");
}

fn check_return(case: &str, inputs: &Row, pair: &Row, deadline: u64) {
    let fixed = pair["fixed_contacts"].obj();
    let scoped = pair["scoped_updates"].obj();
    assert!(!fixed.contains_key("audit") && !scoped.contains_key("audit"));
    assert_eq!(fixed["original_service_ns"], scoped["original_service_ns"]);
    assert_eq!(fixed["remembered_route"], scoped["remembered_route"]);
    assert_eq!(inputs["initial_peer"].as_str(), "original");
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
        assert!(matches!(
            verified["peer"].as_str(),
            "original" | "replacement"
        ));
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
