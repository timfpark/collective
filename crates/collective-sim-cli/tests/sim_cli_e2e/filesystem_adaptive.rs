//! No protected draws or scorecard changes. The renderer must not repair a
//! missing slot or rerun a simulation to make a verdict look complete.

use std::fs;
use std::path::Path;
use std::process::Command;

use super::harness::{BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root};

#[test]
fn adaptive_verdict_rejects_partial_evidence_without_creating_a_run() {
    let temp = TempTestDir::new("adaptive-partial");
    let run = temp.path("run");
    fs::create_dir_all(run.join("smoke")).unwrap();
    fs::write(run.join("plan.json"), "{}").unwrap();
    let output = temp.path("verdict.json");
    let result = Command::new(BIN_PATH)
        .current_dir(repo_root())
        .args(["filesystem-experiment", "adaptive", "verdict", "--run-dir"])
        .arg(&run)
        .arg("--output")
        .arg(&output)
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&result.stderr).contains("mixed-build"));
    assert!(!output.exists());
    assert_eq!(fs::read_dir(run.join("smoke")).unwrap().count(), 0);
}

fn check_primary_sources(verdict: &TestJson, dir: &Path) {
    let raw = |case: &str| {
        let bytes = fs::read_to_string(dir.join(format!("{case}-direct-1000.json"))).unwrap();
        TestJson::parse_and_assert_canonical_key_order(&bytes)
    };
    let first = |primary: &str, arm: &str| {
        verdict.obj()["primaries"].obj()[primary].obj()["batches"].obj()["smoke"].obj()["direct"]
            .obj()[arm]
            .arr()[0]
            .as_u64()
    };
    let sizes = raw("sizes");
    let layouts = sizes.obj()["payload"].obj()["report"].obj()["layouts"].arr();
    let cold = |target, version, operation: &str| {
        let layout = layouts
            .iter()
            .map(TestJson::obj)
            .find(|layout| {
                let control = layout["control"].obj();
                control["algorithm"].as_str() == "fixed"
                    && control["target_bytes"].as_u64() == target
                    && control["file_schema_version"].as_u64() == version
            })
            .unwrap();
        let summary =
            layout["profiles"].obj()["direct"].obj()["runs"].arr()[0].obj()["summary"].arr();
        summary
            .iter()
            .map(TestJson::obj)
            .find(|g| g["phase"].as_str() == "one_shot" && g["operation"].as_str() == operation)
            .unwrap()["p95_ns"]
            .as_u64()
    };
    assert_eq!(
        first("chunk-target", "control_raw"),
        cold(1 << 20, 1, "first_64_kib")
    );
    assert_eq!(
        first("chunk-target", "candidate_raw"),
        cold(1 << 18, 1, "first_64_kib")
    );
    assert_eq!(
        first("inline-cutoff", "candidate_raw"),
        cold(1 << 20, 3, "page_4097")
    );

    let shards = raw("shards-chunker");
    let edits = shards.obj()["payload"].obj()["report"].obj()["pairs"].arr()[0].obj()["candidate"]
        .obj()["edits"]
        .arr();
    let tx = |i: usize| edits[i].obj()["window"].obj()["observed"].obj()["tx_bytes"].as_u64();
    assert_ne!(tx(1), tx(2));
    assert_eq!(first("chunker", "candidate_raw"), tx(2));

    let fault = raw("batch");
    let report = fault.obj()["payload"].obj()["report"].obj();
    let adaptive = report["layouts"].arr()[1].obj();
    let file = adaptive["control"].obj()["checkpoints"].arr()[1].obj()["files"].arr()[0].obj();
    assert_eq!(file["representation"].as_str(), "file-index");
    assert_eq!(file["part_count"].as_u64(), 257);
    let faults = report["workload"].obj()["failure_schedule"].arr();
    assert_eq!(
        faults
            .iter()
            .filter(|f| f.obj()["object"].as_str() == "last_intersecting_index_page")
            .count(),
        2
    );
    let listing = |arm: &str| {
        let run = adaptive[arm].obj()["direct"].obj()["runs"].arr()[0].obj();
        run["operations"]
            .arr()
            .iter()
            .map(TestJson::obj)
            .find(|row| {
                row["phase"].as_str() == "one_shot" && row["operation"].as_str() == "listing_257"
            })
            .unwrap()["observation"]
            .obj()
    };
    assert_eq!(
        first("parallel", "candidate_raw"),
        listing("parallel")["latency_ns"].as_u64()
    );
    assert_eq!(
        first("batch", "control_raw"),
        listing("parallel")["costs"].obj()["network_calls"].as_u64()
    );
    assert_eq!(
        first("batch", "candidate_raw"),
        listing("batch")["costs"].obj()["network_calls"].as_u64()
    );
}

#[test]
#[ignore = "opt-in five-seed FSX-18 Smoke, including the large transitions and five shard factors"]
fn filesystem_adaptive_smoke_resumes_and_renders_only_intact_evidence() {
    let temp = TempTestDir::new("adaptive-smoke");
    let run = temp.path("run");
    let execute = |tier: &str, target: Option<&str>| {
        let mut cmd = Command::new(BIN_PATH);
        cmd.current_dir(repo_root())
            .args(["filesystem-experiment", "adaptive", tier, "--run-dir"])
            .arg(&run);
        if let Some(output) = target {
            cmd.arg("--output").arg(temp.path(output));
        }
        cmd.output().unwrap()
    };
    assert_compare_succeeded("FSX-18 Smoke", &execute("smoke", None));
    let verdict = |filename| {
        assert_compare_succeeded("FSX-18 verdict", &execute("verdict", Some(filename)));
        fs::read_to_string(temp.path(filename)).unwrap()
    };
    let first = verdict("one.json");
    let parsed = TestJson::parse_and_assert_canonical_key_order(&first);
    let root = parsed.obj();
    assert_eq!(root["integration"].obj()["status"].as_str(), "inconclusive");
    for name in ["ordered-indexed", "ordered-adaptive", "adaptive-indexed"] {
        assert_eq!(
            root["layouts"].obj()[name].obj()["status"].as_str(),
            "rejected"
        );
    }
    let profiles = root["batches"].obj()["smoke"].obj()["profiles"].obj();
    for network in ["direct", "tor"] {
        let controls = profiles[network].obj();
        let limits = controls["serial_limits"].obj();
        assert_eq!(
            limits["adaptive-adaptive"].obj()["capacity_seeds"].as_u64(),
            5
        );
        assert_eq!(
            limits["ordered-indexed"].obj()["max_extra_directory_calls"].as_u64(),
            8
        );
        let costs = controls["cold_costs"].obj();
        let seek = costs["batch/adaptive-adaptive/batch/sibling_seek"].obj();
        assert!(seek["peaks"].obj()["peak_objects_in_flight"].as_u64() >= 2);
        let calls = |arm| {
            costs[&format!("batch/adaptive-adaptive/{arm}/listing_257")].obj()["totals"].obj()["network_calls"].as_u64()
        };
        assert!(calls("batch") < calls("parallel"));
        let outcomes = controls["one_shot_outcomes"].obj();
        assert_eq!(
            outcomes["batch/adaptive-adaptive/batch"].obj()["cancelled"].as_u64(),
            5
        );
        assert!(outcomes["personal-web/flat/serial"].obj()["unsupported"].as_u64() > 0);
        if network == "tor" {
            let repair = controls["shards"].obj()["directory/control"].obj();
            assert_eq!(repair["misses"].arr().len(), 5);
            assert_eq!(repair["verified_reads_after_drain"].as_u64(), 30);
        }
    }
    for name in [
        "chunk-target",
        "inline-cutoff",
        "chunker",
        "parallel",
        "batch",
    ] {
        let primary = root["primaries"].obj()[name].obj();
        assert_eq!(primary["status"].as_str(), "inconclusive");
        assert_eq!(
            primary["batches"].obj()["smoke"].obj()["tor"].obj()["control_raw"]
                .arr()
                .len(),
            5
        );
    }
    let dir = run.join("smoke");
    check_primary_sources(&parsed, &dir);
    let path = dir.join("batch-tor-1002.json");
    let slot = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    assert!(!execute("verdict", Some("absent.json")).status.success());
    assert!(!execute("smoke", None).status.success());
    fs::remove_file(dir.join("manifest.json")).unwrap();
    let resumed = execute("smoke", None);
    assert_compare_succeeded("FSX-18 resume", &resumed);
    assert_eq!(
        String::from_utf8_lossy(&resumed.stdout)
            .matches("Collected ")
            .count(),
        1
    );
    assert_eq!(fs::read(&path).unwrap(), slot);
    assert_eq!(first, verdict("two.json"));
    fs::copy(dir.join("batch-direct-1002.json"), &path).unwrap();
    assert!(!execute("verdict", Some("mixed.json")).status.success());
    assert!(!temp.path("mixed.json").exists());
}
