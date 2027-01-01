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

#[test]
#[ignore = "explicit paired population trial outside PR Smoke"]
fn population_replays_matched_cases_with_frozen_learning_and_physical_capacity() {
    let temp = TempTestDir::new("population");
    let run = |file| {
        let path = temp.path(file);
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["population-experiment", "--seeds=1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("population experiment", &output);
        fs::read_to_string(path).unwrap()
    };
    let bytes = run("first.json");
    assert_eq!(bytes, run("replay.json"));
    let json = TestJson::parse_and_assert_canonical_key_order(&bytes);
    let runs = json.obj()["runs"].arr();
    assert_eq!(runs.len(), 20);
    let periods = |case: &str, profile: &str| {
        let row = runs
            .iter()
            .map(TestJson::obj)
            .find(|row| row["case"].as_str() == case && row["profile"].as_str() == profile)
            .unwrap();
        row["result"].obj()["periods"].obj()
    };
    for [direct, tor] in runs.as_chunks::<2>().0 {
        let (direct, tor) = (direct.obj(), tor.obj());
        assert_eq!(direct["case"], tor["case"]);
        assert_eq!(direct["schedule_sha256"], tor["schedule_sha256"]);
        assert_ne!(
            direct["result"].obj()["trace_sha256"],
            tor["result"].obj()["trace_sha256"]
        );
        for row in [direct, tor] {
            assert_eq!(row["demand_sha256"], runs[0].obj()["demand_sha256"]);
            let result = row["result"].obj();
            let windows = result["periods"].obj();
            let learning = windows["learning"].obj();
            let scoring = windows["scoring"].obj();
            assert_eq!(learning["days"].as_u64(), 28);
            assert_eq!(scoring["start_day"].as_u64(), 28);
            assert_eq!(scoring["days"].as_u64(), 62);
            if row["case"].as_str() != "no_outage" {
                let reference = periods("normal", row["profile"].as_str());
                assert_eq!(windows["learning"], reference["learning"]);
            }
            for key in ["tx_bytes", "rx_bytes"] {
                let cold = windows["cold_start"].obj()["observations"].obj()[key].as_u64();
                let learn = learning["observations"].obj()[key].as_u64();
                assert!(cold > 0 && learn > cold);
                assert_eq!(
                    learn + scoring["observations"].obj()[key].as_u64(),
                    result[&format!("total_{key}")].as_u64()
                );
            }

            let c = scoring["cohorts"].obj();
            let home = c["home_server"].obj();
            let office = c["weekday_desktop"].obj();
            let disks = scoring["reachable_disk_minutes"].as_u64();
            assert_eq!(
                scoring["reachable_contact_minutes"].as_u64(),
                disks + home["reachable_minutes"].as_u64()
            );
            assert_eq!(
                disks,
                scoring["reachable_domain_minutes"].as_u64()
                    + home["reachable_overlap_minutes"].obj()["laptop"].as_u64()
                    + office["reachable_overlap_minutes"].obj()["matched_desktop"].as_u64()
            );
            let rural = c["rural_host"].obj();
            assert_eq!(
                rural["available_upload_bytes"].as_u64(),
                rural["reachable_minutes"].as_u64() * 60 * 512_000 / 8
            );
            let late = c["irregular_volunteer"].obj();
            assert_eq!(late["unlisted"].as_u64(), 7 * 4);
            assert_eq!(late["no_history"], late["observed"]);
            let phone = c["phone"].obj();
            assert!(phone["unsampled"].as_u64() > phone["observed"].as_u64());
            let observed: u64 = c.values().map(|s| s.obj()["observed"].as_u64()).sum();
            let totals = scoring["observations"].obj();
            assert_eq!(
                observed,
                totals["verified"].as_u64()
                    + totals["unreachable"].as_u64()
                    + totals["timed_out"].as_u64()
            );
        }
    }

    let score = |case: &str| periods(case, "tor")["scoring"].obj()["cohorts"].obj();
    let normal = score("normal");
    let rural = normal["rural_host"].obj();
    let no_outage = score("no_outage")["rural_host"].obj();
    assert_eq!(rural["awake_minutes"], no_outage["awake_minutes"]);
    assert!(rural["route_transitions"].as_u64() > no_outage["route_transitions"].as_u64());
    assert!(rural["spare_byte_minutes"].as_u64() < no_outage["spare_byte_minutes"].as_u64());
    let twin = normal["matched_desktop"].obj();
    let holiday = score("holiday")["matched_desktop"].obj();
    assert_eq!(
        twin["awake_minutes"].as_u64() - holiday["awake_minutes"].as_u64(),
        5 * 9 * 60
    );
    let changed = score("changed_routine")["matched_desktop"].obj();
    assert_eq!(twin["awake_minutes"], changed["awake_minutes"]);
    assert_eq!(
        twin["awake_overlap_minutes"].obj()["weekday_desktop"],
        twin["awake_minutes"]
    );
    assert_eq!(
        changed["awake_overlap_minutes"].obj()["weekday_desktop"].as_u64(),
        0
    );
    assert!(changed["correct_predictions"].as_u64() < twin["correct_predictions"].as_u64());
    let home = normal["home_server"].obj();
    let power = score("household_outage")["home_server"].obj();
    let isp = score("isp_outage")["home_server"].obj();
    assert_eq!(home["awake_minutes"], isp["awake_minutes"]);
    assert_eq!(
        home["awake_minutes"].as_u64() - power["awake_minutes"].as_u64(),
        48 * 60
    );
    assert_eq!(power["reachable_minutes"], isp["reachable_minutes"]);
    let lost = score("silent_loss")["institutional_server"].obj();
    let withdrawn = score("explicit_withdrawal")["institutional_server"].obj();
    assert_eq!(lost["verified"], withdrawn["verified"]);
    assert!(lost["observed"].as_u64() > withdrawn["observed"].as_u64());
    assert!(lost["held_minutes"].as_u64() < withdrawn["held_minutes"].as_u64());
}
