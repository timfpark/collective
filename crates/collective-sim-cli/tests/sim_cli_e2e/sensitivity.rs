use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use crate::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, sha256_hex_file,
};

fn run(dir: &Path, args: &[&str]) -> Output {
    Command::new(BIN_PATH)
        .current_dir(repo_root())
        .args(["sensitivity-experiment", "--run-dir"])
        .arg(dir)
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn sensitivity_rejects_unbounded_or_protected_trials_before_writing() {
    let temp = TempTestDir::new("sensitivity-args");
    let dir = temp.path("unused");
    for args in [
        &["--case", "holdout"][..],
        &["--vary", "tor"],
        &["--seeds=1000,1000"],
        &["--seeds=1000,10000"],
        &["--seeds=90000"],
        &["--seeds=10000..=10020"],
        &["--output", "--seeds=1000"],
    ] {
        assert_eq!(run(&dir, args).status.code(), Some(2));
    }
    assert!(!dir.exists());
}

#[test]
fn sensitivity_cases_keep_demand_and_objects_fixed_through_joint_repair_and_failure() {
    let temp = TempTestDir::new("sensitivity-cases");
    let output = temp.path("all.json");
    let args = [
        "--vary=request-timeout",
        "--seeds=1000",
        "--output",
        output.to_str().unwrap(),
    ];
    assert_compare_succeeded("matched cases", &run(&temp.path("cases"), &args));
    let doc = TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(output).unwrap());
    let rows = doc.obj()["runs"].arr();
    assert_eq!(rows.len(), 4);
    let mut cases = std::collections::BTreeMap::new();
    for row in rows.iter().map(TestJson::obj) {
        let fixed = row["key"].obj()["fixed"].obj();
        let result = row["result"].obj();
        assert_eq!(
            fixed["demand_sha256"],
            rows[0].obj()["key"].obj()["fixed"].obj()["demand_sha256"]
        );
        assert_eq!(
            result["objects_sha256"],
            rows[0].obj()["result"].obj()["objects_sha256"]
        );
        assert_eq!(result["pairs"].obj().len(), 1);
        cases.insert(fixed["case"].as_str(), result);
    }
    let direct = |case| cases[case]["controls"].obj()["direct"].obj()["repairs"].obj();
    assert!(direct("no-churn")["recovery"].arr().is_empty());
    assert!(direct("sleep")["apparent_deficits"].as_u64() > 0);
    assert!(direct("simultaneous-repair")["overlapping"].as_u64() > 0);
    let loss = cases["permanent-loss"]["pairs"].obj()["request-timeout"].obj();
    let recovery = &loss["candidate"].obj()["repairs"].obj()["recovery"].arr()[0];
    assert!(!recovery.obj()["completed"].as_bool());
    assert!(recovery.obj()["recovery_time_ns"].is_null());
    assert!(recovery.obj()["unrestored_objects"].as_u64() > 0);
    assert!(loss["delta"].obj()["persistent_shortfall_byte_ns"].as_f64() < 0.0);
}

#[test]
fn sensitivity_replays_one_pair_per_factor_and_resumes_only_intact_matched_cases() {
    let temp = TempTestDir::new("sensitivity");
    let dir = temp.path("resumed");
    let args = ["--case=no-churn", "--seeds=1000"];
    assert_compare_succeeded("sensitivity", &run(&dir, &args));
    let file = dir.join("no-churn-1000.json");
    let raw = fs::read_to_string(&file).unwrap();
    let doc = TestJson::parse_and_assert_canonical_key_order(&raw);
    let rows = doc.obj()["runs"].arr();
    assert_eq!(rows.len(), 1);
    let key = rows[0].obj()["key"].obj();
    let build = key["build_sha256"].as_str();
    assert_eq!(build, sha256_hex_file(Path::new(BIN_PATH)));
    let result = rows[0].obj()["result"].obj();
    let controls = result["controls"].obj();
    let pairs = result["pairs"].obj();
    assert_eq!((controls.len(), pairs.len()), (2, 6));
    let direct = controls["direct"].obj();
    let tor = controls["tor"].obj();
    assert_eq!(direct["storage"], tor["storage"]);
    assert_ne!(
        direct["reads"].obj()["p50_ns"],
        tor["reads"].obj()["p50_ns"]
    );
    for pair in pairs.values().map(TestJson::obj) {
        assert_eq!(pair["control"].as_str(), "direct");
        let trial = pair["candidate"].obj();
        assert_eq!(
            trial["reads"].obj()["attempts"],
            direct["reads"].obj()["attempts"]
        );
        assert_eq!(trial["u_corpus_byte_ns"], direct["u_corpus_byte_ns"]);
        assert_eq!(
            trial["replicas"].obj()["required_byte_ns"],
            direct["replicas"].obj()["required_byte_ns"]
        );
    }
    let loss = pairs["loss"].obj();
    let delta = loss["delta"].obj();
    assert!(delta["metadata_byte_ns"].as_u64() > 0);
    assert_eq!(
        loss["candidate"].obj()["storage"].obj()["durable_byte_ns"].as_u128()
            - direct["storage"].obj()["durable_byte_ns"].as_u128(),
        delta["persistent_surplus_byte_ns"].as_u128() + delta["metadata_byte_ns"].as_u128()
    );
    let timeout = pairs["request-timeout"].obj()["candidate"].obj();
    assert!(timeout["reads"].obj()["failed"].as_u64() > 0);
    assert!(timeout["reads"].obj()["p95_censored"].as_bool());
    assert!(timeout["traffic"].obj()["all_attempts"].obj()["zero_bytes"].as_u64() > 0);

    let resumed = run(&dir, &args);
    assert_compare_succeeded("resume", &resumed);
    assert!(
        String::from_utf8(resumed.stdout)
            .unwrap()
            .contains("Reused")
    );
    let fresh = temp.path("fresh");
    assert_compare_succeeded("independent replay", &run(&fresh, &args));
    assert_eq!(
        fs::read_to_string(fresh.join("no-churn-1000.json")).unwrap(),
        raw
    );
    for bad in [
        build,
        key["input_sha256"].as_str(),
        result["objects_sha256"].as_str(),
    ] {
        fs::write(&file, raw.replace(bad, &"0".repeat(64))).unwrap();
        assert_eq!(run(&dir, &args).status.code(), Some(1));
    }
}
