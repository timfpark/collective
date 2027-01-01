use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;

use crate::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, run_cli,
};

#[test]
fn absence_rejects_protected_or_duplicate_seeds_before_creating_checkpoints() {
    let temp = TempTestDir::new("absence-inputs");
    let dir = temp.path("pairs");
    for invalid in ["90000", "1000,1000", "1000..=1005", "1000,10000"] {
        let output = run_cli(&[
            "absence-experiment",
            "--run-dir",
            dir.to_str().unwrap(),
            "--seeds",
            invalid,
        ]);
        assert_eq!(output.status.code(), Some(2));
    }
    assert!(!dir.exists());
}

#[test]
fn absence_pairs_keep_real_failures_and_resume_only_complete_evidence() {
    let temp = TempTestDir::new("absence-pairs");
    let dir = temp.path("pairs");
    let run = |name: &str| {
        Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["absence-experiment", "--seeds=1000", "--run-dir"])
            .arg(&dir)
            .arg("--output")
            .arg(temp.path(name))
            .output()
            .unwrap()
    };
    assert_compare_succeeded("absence", &run("first.json"));
    let raw = fs::read_to_string(temp.path("first.json")).unwrap();
    let doc = TestJson::parse_and_assert_canonical_key_order(&raw);
    assert_eq!(doc.obj()["timing_opportunity"].as_str(), "inconclusive");
    let mut rows = BTreeMap::new();
    let mut demand = BTreeSet::new();
    let mut objects = BTreeSet::new();
    for row in doc.obj()["runs"].arr() {
        let fixed = row.obj()["key"].obj()["fixed"].obj();
        let profile = fixed["profile"].as_str();
        let fixture = fixed["fixture"].obj();
        let result = row.obj()["result"].obj();
        demand.insert(fixture["demand_sha256"].as_str());
        objects.insert(result["objects_sha256"].as_str());
        assert!(
            rows.insert((profile, fixture["case"].as_str()), result)
                .is_none()
        );
        for arm in ["a", "diagnostic_only"] {
            let r = result[arm].obj();
            let bills = r["households"].obj()["bills"].arr();
            let charges = |key: &str| bills.iter().map(|h| h.obj()[key].as_u128()).sum::<u128>();
            assert_eq!(
                charges("maintenance_bytes"),
                r["maintenance_bytes"].as_u128()
            );
            assert_eq!(
                charges("durable_byte_ns"),
                r["measurements"].obj()["storage"].obj()["durable_byte_ns"].as_u128()
            );
        }
    }
    assert_eq!((rows.len(), demand.len(), objects.len()), (24, 1, 1));
    for profile in ["direct", "tor", "dual"] {
        let loss = rows[&(profile, "permanent-loss")];
        let sleep = rows[&(profile, "ordinary-sleep")];
        assert_eq!(loss["a"], loss["diagnostic_only"]);
        assert_eq!(
            sleep["a"].obj()["local_prefix_sha256"],
            loss["a"].obj()["local_prefix_sha256"]
        );
        assert!(
            sleep["diagnostic_decisions"]
                .arr()
                .iter()
                .any(|d| d.obj()["deferred"].as_bool())
        );
        let none = rows[&(profile, "no-source")];
        for arm in ["a", "diagnostic_only"] {
            let r = none[arm].obj();
            let clocks = r["protection"].obj();
            assert_eq!(clocks["lost_ns"].as_u64(), 420_000_000_000);
            assert_eq!(r["flushed_replacement_bytes"].as_u64(), 0);
            assert!(r["measurements"].obj()["reads"].obj()["failed"].as_u64() > 0);
            let gap = clocks["losses"].arr()[0].obj();
            assert!(gap["restoration_elapsed_ns"].is_null());
            assert_eq!(gap["no_source"], gap["object_deficits"]);
        }
    }
    let interrupted = rows[&("tor", "interrupted")]["a"].obj();
    assert!(interrupted["verified_unflushed_bytes"].as_u64() > 0);
    assert!(interrupted["interrupted_interface_bytes"].as_u64() > 0);
    let second = rows[&("direct", "second-loss")];
    assert!(second["avoidable_replacement_bytes"].is_null());
    assert!(!second["protection_regressions"].arr().is_empty());

    let file = dir.join("ordinary-sleep-direct-1000.json");
    fs::remove_file(&file).unwrap();
    let resumed = run("resumed.json");
    assert_compare_succeeded("resumed absence", &resumed);
    assert!(
        String::from_utf8(resumed.stdout)
            .unwrap()
            .contains("Reused")
    );
    assert!(raw == fs::read_to_string(temp.path("resumed.json")).unwrap());
    let original = fs::read_to_string(&file).unwrap();
    fs::write(&file, original.replace("fresh_sleep", "tampered")).unwrap();
    assert_eq!(run("bad.json").status.code(), Some(1));
    assert!(!temp.path("bad.json").exists());
}
