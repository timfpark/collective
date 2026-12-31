use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use crate::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, sha256_hex_file,
};

fn calendar(dir: &Path, args: &[&str]) -> Output {
    Command::new(BIN_PATH)
        .current_dir(repo_root())
        .args(["calendar-experiment", "--run-dir"])
        .arg(dir)
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn calendar_rejects_empty_partitions_duplicate_and_protected_seeds_before_writing() {
    let temp = TempTestDir::new("calendar-args");
    let dir = temp.path("unused");
    for args in [
        &["--partition", "0/2"][..],
        &["--partition", "1/3"],
        &["--partition", "1/2", "--check"],
        &["--seeds", "10000,10000"],
        &["--seeds", "90000"],
    ] {
        assert_eq!(calendar(&dir, args).status.code(), Some(2));
    }
    assert!(!dir.exists());
}

#[test]
#[ignore = "explicit 90-day calendar trial outside PR Smoke"]
fn calendar_partitions_resume_only_replayed_pairs_and_match_an_independent_run() {
    let temp = TempTestDir::new("calendar");
    let dir = temp.path("resumed");
    let manifest = dir.join("manifest.json");
    let direct = dir.join("synthetic-calendar-90d-v1-direct-10000.json");
    let tor = dir.join("synthetic-calendar-90d-v1-tor-10000.json");
    let run = |args: &[&str]| {
        let output = calendar(&dir, args);
        assert_compare_succeeded("calendar experiment", &output);
        String::from_utf8(output.stdout).unwrap()
    };
    let reject = |args: &[&str], detail: &str| {
        let output = calendar(&dir, args);
        assert_eq!(output.status.code(), Some(1));
        let message = String::from_utf8(output.stderr).unwrap();
        assert!(message.contains(detail), "{message}");
    };
    run(&["--partition", "1/2"]);
    assert!(direct.exists() && !tor.exists() && !manifest.exists());
    reject(&["--check"], "incomplete");
    reject(&["--seeds", "10000,10001"], "stale");

    let saved = fs::read_to_string(&direct).unwrap();
    fs::write(&direct, "{}").unwrap();
    reject(&[], "missing calendar field");
    assert!(!tor.exists());
    fs::write(&direct, &saved).unwrap();
    fs::write(dir.join(".calendar-pending-interrupted.partial"), "{").unwrap();
    let resumed = run(&[]);
    assert!(resumed.contains("tor seed 10000") && !resumed.contains("direct seed 10000"));
    assert_eq!(fs::read_to_string(&direct).unwrap(), saved);
    run(&["--check"]);

    let fresh = temp.path("fresh");
    assert_compare_succeeded("independent calendar", &calendar(&fresh, &[]));
    let bytes = fs::read_to_string(&manifest).unwrap();
    assert_eq!(
        bytes,
        fs::read_to_string(fresh.join("manifest.json")).unwrap()
    );
    let json = TestJson::parse_and_assert_canonical_key_order(&bytes);
    let report = json.obj();
    let build = report["build_sha256"].as_str();
    assert_eq!(build, sha256_hex_file(Path::new(BIN_PATH)));
    let pairs = report["pairs"].arr();
    assert_eq!(pairs.len(), 2);
    let direct_result = pairs[0].obj()["result"].obj();
    let tor_result = pairs[1].obj()["result"].obj();
    assert_eq!(
        direct_result["schedule_sha256"],
        tor_result["schedule_sha256"]
    );
    assert_ne!(direct_result["trace_sha256"], tor_result["trace_sha256"]);
    for (pair, profile) in pairs.iter().zip(["direct", "tor"]) {
        let key = pair.obj()["key"].obj();
        assert_eq!(key["profile"].as_str(), profile);
        assert_eq!(key["config_sha256"], report["config_sha256"]);
        let result = pair.obj()["result"].obj();
        let periods = result["periods"].obj();
        assert_eq!(result["trace_sha256"].as_str().len(), 64);
        assert!(result["steps"].as_u64() < 90 * 86400);
        for (name, days) in [("warmup", 1), ("training", 27), ("scoring", 62)] {
            let phase = periods[name].obj();
            assert_eq!(
                phase["verified"].as_u64()
                    + phase["unreachable"].as_u64()
                    + phase["timed_out"].as_u64(),
                days * 4 * 4
            );
        }
        for direction in ["tx_bytes", "rx_bytes"] {
            assert!(periods["warmup"].obj()[direction].as_u64() > 0);
            assert_eq!(
                result[&format!("total_{direction}")].as_u64(),
                periods
                    .values()
                    .map(|p| p.obj()[direction].as_u64())
                    .sum::<u64>()
            );
        }
    }

    let duplicate = dir.join("duplicate.json");
    fs::copy(&direct, &duplicate).unwrap();
    reject(&["--check"], "duplicate");
    fs::remove_file(duplicate).unwrap();
    fs::write(&direct, saved.replace(build, &"0".repeat(64))).unwrap();
    reject(&["--check"], "mixed-build");
    let trace = direct_result["trace_sha256"].as_str();
    fs::write(&direct, saved.replace(trace, &"0".repeat(64))).unwrap();
    reject(&["--check"], "damaged");
    fs::write(&direct, saved).unwrap();
    fs::remove_file(tor).unwrap();
    reject(&[], "incomplete");
}
