use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;

use collective_fs::draft::directory::Directory;
use collective_fs::draft::file::File;
use collective_fs::draft::snapshot::{Snapshot, SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_host::GetObjectRequest;
use collective_object::{Cid, FormatPolicy};

use super::config::sha256_hex;
use super::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, run_cli, sha256_hex_file,
};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;

// A standalone consumer needs only the report, not the simulator's fixture code.
fn rebuild(fixture: &BTreeMap<String, TestJson>) -> Snapshot {
    let files: Vec<_> = fixture["inputs"]
        .arr()
        .iter()
        .map(|input| {
            let input = input.obj();
            let bytes = input["text"]
                .as_str()
                .as_bytes()
                .repeat(input["copies"].as_u64() as usize);
            (input["path"].as_str(), bytes)
        })
        .collect();
    let entries: Vec<_> = files
        .iter()
        .map(|(path, bytes)| SnapshotEntry::File { path, bytes })
        .collect();
    let limits = SnapshotLimits {
        max_entries: 5,
        max_content_bytes: 8192,
    };
    let snapshot = build_snapshot(&entries, limits, DRAFT).unwrap();
    assert_eq!(
        snapshot.root().cid().to_text(),
        fixture["root_cid"].as_str()
    );
    snapshot
}

fn run_report(command: &str, args: &[&str]) -> String {
    let temp = TempTestDir::new("filesystem-read");
    let output = temp.path("reads.json");
    let result = Command::new(BIN_PATH)
        .current_dir(repo_root())
        .arg(command)
        .args(args)
        .arg("--output")
        .arg(&output)
        .output()
        .unwrap();
    assert_compare_succeeded(command, &result);
    fs::read_to_string(&output).unwrap()
}

#[test]
fn share_experiment_replays_without_pooling_profiles_or_scoring_unsupported_sizes() {
    let run = || run_report("share-experiment", &["smoke"]);
    let text = run();
    assert_eq!(text, run());
    let doc = TestJson::parse_and_assert_canonical_key_order(&text);
    assert_eq!(doc.obj()["outcome"].as_str(), "inconclusive");
    let cases = doc.obj()["cases"].arr();
    let mut primary = 0;
    for case in cases.iter().map(TestJson::obj) {
        let n = case["count"].as_u64();
        assert!(n <= 4);
        assert_eq!(case["pairs"].as_u64(), 1);
        let trial = case["runs"].arr()[0].obj();
        let work = trial["workload"].obj();
        let unique = work["unique_object_bytes"].as_u64();
        let authorized = work["authorized_set_bytes"].as_u64();
        match case["layout"].as_str() {
            "disjoint" => assert_eq!(unique, authorized),
            "identical" => assert_eq!(unique * n, authorized),
            "overlapping" if n > 1 => assert!(unique < authorized && unique * n > authorized),
            "overlapping" => assert_eq!(unique, authorized),
            _ => panic!("unknown share workload"),
        }
        let owner = trial["arms"].obj()["one_owner"].obj();
        assert!(owner["loopback"].is_null());
        if n > 1 {
            assert_eq!(case["one_share_control"].as_str(), "unsupported");
            assert_eq!(
                trial["arms"].obj()["isolated_owners"].obj()["owners"].as_u64(),
                n
            );
        }
        if !case["primary"].as_bool() {
            continue;
        }
        primary += 1;
        assert_eq!(n, 4);
        let models = owner["model"].obj();
        assert_eq!(models["direct"].obj()["tor_calls"].as_u64(), 0);
        assert_eq!(models["tor"].obj()["direct_calls"].as_u64(), 0);
        for route in ["direct_calls", "tor_calls"] {
            assert!(models["dual"].obj()[route].as_u64() > 0);
        }
    }
    assert_eq!(primary, 1);
    for flag in [
        "holdout",
        "smoke --seeds=90001",
        "full --loopback=collective",
    ] {
        let mut args = vec!["share-experiment"];
        args.extend(flag.split_whitespace());
        assert_eq!(run_cli(&args).status.code(), Some(2));
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn share_experiment_vetoes_an_uninstrumented_owner_and_preserves_the_record() {
    let temp = TempTestDir::new("share-veto");
    let path = temp.path("veto.json");
    // The simulation runner is inert when given the private owner prefix.
    let run = || {
        Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args([
                "share-experiment",
                "smoke",
                "--loopback",
                BIN_PATH,
                "--hardware",
                "test",
                "--rustc",
                "test",
                "--output",
            ])
            .arg(&path)
            .output()
            .unwrap()
    };
    assert_eq!(run().status.code(), Some(1));
    let text = fs::read_to_string(&path).unwrap();
    let doc = TestJson::parse_and_assert_canonical_key_order(&text);
    assert_eq!(doc.obj()["outcome"].as_str(), "vetoed");
    assert!(!doc.obj()["failure"].is_null());
    assert!(doc.obj()["cases"].arr().is_empty());
    assert_eq!(run().status.code(), Some(1));
    assert_eq!(text, fs::read_to_string(path).unwrap());
}

#[test]
fn membership_replays_both_owners_and_charges_faults_without_crediting_failed_reads() {
    let run = || run_report("membership-experiment", &["smoke"]);
    let text = run();
    assert_eq!(text, run());
    let doc = TestJson::parse_and_assert_canonical_key_order(&text);
    let populations = doc.obj()["populations"].arr();
    let by_count = |n| {
        populations
            .iter()
            .map(TestJson::obj)
            .find(|p| p["requested"].as_u64() == n)
            .unwrap()
    };
    let corpus = run_report("filesystem-corpus", &["--memberships", "8"]);
    let inputs = TestJson::parse_and_assert_canonical_key_order(&corpus);
    assert_eq!(
        by_count(8)["workload"].obj()["fixture_sha256"],
        inputs.obj()["fixture_sha256"]
    );
    let mut cold = Vec::new();
    for (i, profile) in ["direct", "tor"].into_iter().enumerate() {
        let at = |count| by_count(count)["profiles"].arr()[i].obj();
        let first = |count| at(count)["runs"].arr()[0].obj();
        let pair = first(2);
        assert_eq!(at(2)["profile"].as_str(), profile);
        for arm in ["control", "catalog"] {
            let phases = pair[arm].obj();
            let switch = phases["switch"].obj();
            assert_eq!(switch["idle_ns"].as_u64(), 86_400_000_000_000);
            assert_eq!(switch["idle"].obj()["wire_bytes"].as_u64(), 0);
            assert_eq!(switch["reads"].obj()["requests"].as_u64(), 4);
            assert_eq!(switch["completed"].as_u64(), 16);
            assert_eq!(switch["hits"].as_u64(), 28);
            let burst = phases["burst"].obj();
            assert_eq!(burst["peak_reads"].as_u64(), 2);
            assert_eq!(burst["peak_waiting"].as_u64(), 2);
            assert_eq!(burst["outcomes"].obj()["open:busy"].as_u64(), 1);
            assert!(burst["p95_ns"].is_null());
            let progress = burst["reader_progress"].arr();
            assert!(progress[0].obj()["verified_ns"].is_null());
            assert_eq!(progress[1].obj()["alias"].as_str(), "music");
            assert!(progress[2].obj()["held_reply_ns"].as_u64() >= 100_000_000);
            let churn = phases["churn"].obj();
            assert_eq!(
                churn["outcomes"].obj()["release_late_reply:discarded"].as_u64(),
                1
            );
            assert_eq!(churn["local_control"].obj()["requests"].as_u64(), 0);
            let generations: BTreeSet<_> = churn["reader_progress"]
                .arr()
                .iter()
                .map(TestJson::obj)
                .filter(|r| r["alias"].as_str() == "town")
                .map(|r| r["generation"].as_u64())
                .collect();
            assert_eq!(generations.len(), 3);
            let walk = phases["walkthrough"].obj();
            assert_eq!(
                walk["outcomes"].obj()["corrupt_last_reply:integrity_failure"].as_u64(),
                1
            );
            assert_eq!(walk["reads"].obj()["transport_failures"].as_u64(), 2);
            assert!(walk["reads"].obj()["reply_bytes"].as_u64() > 1 << 20);
            assert_eq!(walk["independent_share"].obj()["requests"].as_u64(), 2);
            let shared = phases["shared"].obj();
            assert_eq!(
                shared["independent_share"].obj()["transport_failures"].as_u64(),
                1
            );
            assert_eq!(shared["refetches"].as_u64(), 1);
            assert_eq!(shared["evictions"].as_u64(), 1);
            let pressure = phases["pressure"].obj();
            assert_eq!(pressure["finally_joined"].as_u64(), 2);
            assert!(pressure["evictions"].as_u64() > 0 && pressure["bypasses"].as_u64() > 0);
        }
        let ninth = first(8);
        assert_eq!(
            ninth["control"].obj()["control"].obj()["finally_joined"].as_u64(),
            8
        );
        assert_eq!(
            ninth["catalog"].obj()["catalog_with_space"].obj()["finally_joined"].as_u64(),
            9
        );
        let metric = at(8)["analysis"].obj()["switch"].obj()["cold_page_p95_ns"].obj();
        cold.push(metric["catalog"].obj()["median"].as_u64());
        let paired = metric["paired_delta"].obj();
        assert_eq!(paired["n"].as_u64(), 5);
        assert_eq!(paired["ci95_low"].as_f64(), 0.);
        assert_eq!(paired["ci95_high"].as_f64(), 0.);
        assert!(first(9)["control"].is_null());
        assert!(
            at(9)["analysis"].obj()["switch"].obj()["requests"].obj()["paired_delta"].is_null()
        );
        assert_eq!(
            first(9)["catalog"].obj()["catalog"].obj()["verified_joins"].as_u64(),
            9
        );
    }
    assert!(cold[1] > cold[0]);
    for args in [
        &["membership-experiment", "holdout"][..],
        &[
            "membership-experiment",
            "full",
            "--output=x",
            "--seeds=1000",
        ],
    ] {
        assert_eq!(run_cli(args).status.code(), Some(2));
    }
}

#[test]
fn membership_companion_recounts_switches_and_rejects_traffic_during_idle() {
    let report = run_report(
        "product-evidence",
        &["collect", "--suite=pr_smoke", "--case=membership-v1"],
    );
    let dir = TempTestDir::new("membership-evidence");
    let validate = |name, text: &str| {
        Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args([
                "product-evidence",
                "validate",
                "--suite=pr_smoke",
                "--case=membership-v1",
                "--candidate",
            ])
            .arg(dir.write_file(name, text))
            .output()
            .unwrap()
    };
    let valid = validate("original.json", &report);
    assert_compare_succeeded("membership-v1", &valid);
    let output = String::from_utf8(valid.stdout).unwrap();
    assert!(output.contains("eight_slot_limit") && output.contains("nightly_scale_only"));
    let tampered = report.replacen("\"idle_requests\": 0", "\"idle_requests\": 1", 1);
    let invalid = validate("extra-call.json", &tampered);
    assert_eq!(invalid.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("membership audit: idle_requests"));
}

fn benchmark(case: &str, layout: &str) -> TestJson {
    let report = run_report(
        "filesystem-benchmark",
        &[
            "--case",
            case,
            "--layout",
            layout,
            "--hardware=test host",
            "--rustc=test",
            "--repeats=3",
        ],
    );
    TestJson::parse_and_assert_canonical_key_order(&report)
}

#[test]
#[ignore = "opt-in FSX-18 local benchmark, no hardware thresholds"]
fn filesystem_benchmark_adaptive_measures_real_edits_and_unsupported_controls() {
    let directory = benchmark("quick", "adaptive");
    let catalogs = directory.obj()["results"].obj()["catalogs"].arr();
    assert!(
        catalogs
            .iter()
            .any(|c| c.obj()["id"].as_str() == "names-257"
                && c.obj()["history_independent"].as_bool())
    );
    let mut fixture = None;
    let mut policies = BTreeSet::new();
    for layout in ["flat", "ordered", "adaptive"] {
        let report = benchmark("combined", layout);
        let root = report.obj();
        assert!(policies.insert(root["policy"].as_str().to_owned()));
        let hash = root["fixture_sha256"].as_str();
        assert_eq!(fixture.get_or_insert_with(|| hash.to_owned()), hash);
        let results = root["results"].obj();
        assert!(results["history_independent"].as_bool());
        let rows: BTreeMap<_, _> = results["checkpoints"]
            .arr()
            .iter()
            .map(TestJson::obj)
            .map(|row| (row["id"].as_str(), row))
            .collect();
        for name in ["names-257", "parts-257"] {
            assert_eq!(
                rows[name]["status"].as_str() == "unsupported",
                layout == "flat"
            );
        }
        for key in ["root_cid", "reachable_sha256"] {
            assert_eq!(rows["original"][key], rows["undo-name"][key]);
            assert_eq!(rows["parts-256"][key], rows["undo-part"][key]);
        }
        let edit = rows["insert"]["incremental_edit"].obj();
        assert_eq!(edit["measurement"].obj()["samples"].arr().len(), 3);
        let proxy = edit["new_objects_proxy"].as_u64() as usize;
        assert_eq!(
            root["disk_proxies"].arr()[proxy].obj()["bytes"],
            edit["measurement"].obj()["units_per_operation"]
        );
    }
}

#[test]
#[ignore = "opt-in FSX-12 real CPU and temporary I/O; no timing thresholds"]
fn filesystem_benchmark_replays_the_file_controls_and_verified_access_sizes() {
    for (case, layout) in [("sizes", "fixed-64"), ("trees", "anchored")] {
        let local = benchmark(case, layout);
        let run = local.obj();
        let reference = run_report("filesystem-experiment", &["--case", case, "--seeds=1000"]);
        let simulation = TestJson::parse_and_assert_canonical_key_order(&reference);
        assert_eq!(run["fixture_sha256"], simulation.obj()["fixture_sha256"]);
        let arm = simulation.obj()["layouts"]
            .arr()
            .iter()
            .map(TestJson::obj)
            .find(|arm| {
                let control = arm["control"].obj();
                control[if case == "sizes" { "profile" } else { "policy" }] == run["policy"]
            })
            .unwrap();
        let results = run["results"].obj();
        let checkpoints = results["checkpoints"].arr();
        let control = arm["control"].obj()["checkpoints"].arr();
        assert_eq!(checkpoints.len(), control.len());
        for (row, original) in checkpoints.iter().zip(control) {
            let row = row.obj();
            assert_eq!(row["status"], original.obj()["status"]);
            if row["status"].as_str() == "unsupported" {
                assert!(!row.contains_key("fresh_build"));
                continue;
            }
            for key in ["root_cid", "reachable_sha256"] {
                assert_eq!(row[key], original.obj()[key]);
            }
            if row["id"].as_str() == "insert" {
                let edit = row["incremental_edit"].obj();
                assert_eq!(edit["measurement"].obj()["samples"].arr().len(), 3);
            }
        }
        let direct = arm["profiles"].obj()["direct"].obj();
        let simulated = direct["runs"].arr()[0].obj()["operations"].arr();
        let proxies = run["disk_proxies"].arr();
        let requests = results["requests"].arr();
        assert_eq!(requests.len() * 4, simulated.len());
        for (i, request) in requests.iter().map(TestJson::obj).enumerate() {
            let cold = simulated[i * 4].obj();
            assert_eq!(request["verified"], cold["verified"]);
            if request["verified"].as_bool() {
                let index = request["costs"].obj()["lookup_proxy"].as_u64();
                let costs = cold["observation"].obj()["costs"].obj();
                assert_eq!(proxies[index as usize].obj()["bytes"], costs["reply_bytes"]);
            } else {
                assert!(request["costs"].is_null());
            }
        }
    }
}

#[test]
#[ignore = "opt-in FSX-12 real CPU and temporary I/O; no timing thresholds"]
fn filesystem_benchmark_matches_directory_probes_and_leaves_no_scratch_files() {
    let temp = TempTestDir::new("local-benchmark");
    let path = temp.path("report.json");
    let run = || {
        Command::new(BIN_PATH)
            .current_dir(repo_root())
            .env("TMPDIR", temp.path(""))
            .args([
                "filesystem-benchmark",
                "--case=quick",
                "--layout=prefix",
                "--repeats=3",
                "--hardware=test host",
                "--rustc=test",
                "--output",
            ])
            .arg(&path)
            .output()
            .unwrap()
    };
    assert_compare_succeeded("filesystem-benchmark", &run());
    let text = fs::read_to_string(&path).unwrap();
    let local = TestJson::parse_and_assert_canonical_key_order(&text);
    let reference = run_report("directory-experiment", &["--layout=prefix", "--seeds=1000"]);
    let simulation = TestJson::parse_and_assert_canonical_key_order(&reference);
    let report = local.obj();
    assert_eq!(report["fixture_sha256"], simulation.obj()["fixture_sha256"]);
    let rows = report["results"].obj()["catalogs"].arr();
    assert_eq!(rows.len(), simulation.obj()["catalogs"].arr().len());
    for (local, catalog) in rows.iter().zip(simulation.obj()["catalogs"].arr()) {
        let local = local.obj();
        let layout = catalog.obj()["layouts"].obj()["prefix"].obj();
        assert_eq!(
            local["reachable_sha256"],
            layout["history"].obj()["reachable_sha256"]
        );
        for network in ["direct", "tor"] {
            let profile = layout["profiles"].obj()[network].obj();
            assert_eq!(
                profile["link_profile_sha256"],
                report["simulation_profiles"].obj()[network].obj()["link_profile_sha256"]
            );
            let simulated = profile["runs"].arr()[0].obj()["operations"].arr();
            assert_eq!(local["operations"].arr().len() * 2, simulated.len());
            for (i, op) in local["operations"]
                .arr()
                .iter()
                .map(TestJson::obj)
                .enumerate()
            {
                assert_eq!(
                    op["lookup_cids_sha256"],
                    simulated[i * 2].obj()["lookup_cids_sha256"]
                );
            }
        }
    }
    for proxy in report["disk_proxies"].arr().iter().map(TestJson::obj) {
        for operation in ["read", "write", "sync_all"] {
            assert_eq!(proxy[operation].obj()["samples"].arr().len(), 3);
        }
    }
    assert_eq!(
        run().status.code(),
        Some(1),
        "must not overwrite an existing file"
    );
    assert_eq!(fs::read_to_string(path).unwrap(), text);
    assert_eq!(fs::read_dir(temp.path("")).unwrap().count(), 1);
}

#[test]
fn filesystem_read_replays_and_reports_only_the_verified_path() {
    let text = run_report("filesystem-read", &[]);
    assert_eq!(
        text,
        run_report("filesystem-read", &["--seeds", "1000..=1004"])
    );
    let json = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = json.obj();
    assert!(report["duplicate_seed_trace_check"].as_bool());
    let fixture = report["fixture"].obj();
    let snapshot = rebuild(fixture);
    let objects: BTreeMap<_, _> = snapshot
        .objects()
        .iter()
        .map(|o| (o.cid(), o.raw_bytes()))
        .collect();
    let root = snapshot.root();
    let archive = Directory::decode(root, objects[root.cid()], DRAFT).unwrap();
    let (directory, name) = fixture["file_path"].as_str().rsplit_once('/').unwrap();
    assert_eq!(directory, fixture["directory_path"].as_str());
    let town = &archive.lookup(directory).unwrap().unwrap().child;
    let listing = Directory::decode(town, objects[town.cid()], DRAFT).unwrap();
    for entry in listing.entries() {
        assert_eq!(
            entry.child.cid().to_text(),
            fixture["listed_files"].obj()[&entry.name].as_str()
        );
    }
    let page = &listing.lookup(name).unwrap().unwrap().child;
    let file = File::decode(page, objects[page.cid()], DRAFT).unwrap();
    assert_eq!(file.byte_len(), fixture["file_bytes"].as_u64());
    let [part] = file.parts() else {
        panic!("expected one data object")
    };
    let data = part.decode_data(objects[part.child.cid()], DRAFT).unwrap();
    assert_eq!(data.as_bytes(), b"1890\n".repeat(1024));
    assert_eq!(sha256_hex(data.as_bytes()), fixture["file_sha256"].as_str());
    let path = [root.cid(), town.cid(), page.cid(), part.child.cid()];
    let ids = path.map(|cid| TestJson::Str(cid.to_text()));
    let mut fingerprints = BTreeSet::new();
    for name in ["direct", "tor"] {
        let profile = report["profiles"].obj()[name].obj();
        let source = repo_root().join(format!("scenarios/profiles/{name}.json"));
        assert_eq!(
            profile["link_profile_sha256"].as_str(),
            sha256_hex_file(&source)
        );
        let runs = profile["runs"].arr();
        assert_eq!(runs.len(), 5);
        for (run, seed) in runs.iter().zip(1000..=1004) {
            let run = run.obj();
            assert_eq!(run["seed"].as_u64(), seed);
            assert!(fingerprints.insert(run["trace_fingerprint"].as_str()));
            for (phase, checked, cached) in [
                ("cold_list", 2, 0),
                ("first_open", 4, 2),
                ("repeat_read", 4, 4),
            ] {
                let sample = run["phases"].obj()[phase].obj();
                assert!(sample["verified"].as_bool());
                assert_eq!(sample["lookup_cids"].arr(), &ids[..checked]);
                assert_eq!(sample["requested_cids"].arr(), &ids[cached..checked]);
                assert_eq!(sample["verified_objects"].as_u64(), checked as u64);
                assert_eq!(sample["local_hits"].as_u64(), cached as u64);
                let remote = &path[cached..checked];
                assert_eq!(sample["remote_fetches"].as_u64(), remote.len() as u64);
                assert_eq!(sample["latency_ns"].as_u64() == 0, remote.is_empty());
                let tx = remote
                    .iter()
                    .map(|&cid| GetObjectRequest::new(cid.clone()).encode().len() as u64)
                    .sum::<u64>();
                let rx = remote
                    .iter()
                    .map(|&cid| objects[cid].len() as u64)
                    .sum::<u64>();
                assert_eq!(sample["tx_bytes"].as_u64(), tx);
                assert_eq!(sample["rx_bytes"].as_u64(), rx);
                assert_eq!(sample["wire_bytes"].as_u64(), tx + rx);
            }
        }
    }
}

#[test]
fn filesystem_read_does_not_accept_other_suites_or_seeds() {
    for command in [
        "filesystem-read",
        "filesystem-experiment",
        "compression-experiment",
        "filesystem-shard-experiment",
        "directory-experiment",
    ] {
        for flag in ["holdout", "--seeds=42", "--scenario=stage1-opening-speed"] {
            let output = run_cli(&[command, flag]);
            assert_eq!(output.status.code(), Some(2), "{flag}");
        }
    }
    for flag in [
        "--case=history",
        "--case=fill",
        "--case=chunks",
        "--case=hybrid",
    ] {
        assert_eq!(
            run_cli(&["filesystem-experiment", flag]).status.code(),
            Some(2),
            "{flag}"
        );
    }
    for flag in [
        "--case=parts",
        "--case=personal-web",
        "--case=sizes",
        "--case=catalogs",
        "--layout=unknown",
    ] {
        assert_eq!(
            run_cli(&["directory-experiment", flag]).status.code(),
            Some(2)
        );
    }
    for flag in ["--vary=chunker", "--target-bytes=1024", "--layout=prefix"] {
        assert_eq!(
            run_cli(&["filesystem-shard-experiment", "--vary=directory", flag])
                .status
                .code(),
            Some(2)
        );
    }
}

#[test]
fn filesystem_shard_edits_charge_all_senders_and_preserve_both_citations() {
    let run = || {
        run_report(
            "filesystem-shard-experiment",
            &["--vary=inline-cutoff", "--seeds=1000"],
        )
    };
    let text = run();
    assert_eq!(run(), text);
    assert!(!text.contains("objects_pre_sharding"));
    let json = TestJson::parse_and_assert_canonical_key_order(&text);
    let r = json.obj();
    let parsed = super::json::JsonValue::parse(&text).unwrap();
    let inputs = parsed.as_object().unwrap()["workload"]
        .to_canonical_compact()
        .unwrap();
    assert_eq!(sha256_hex(inputs.as_bytes()), r["fixture_sha256"].as_str());
    let network = r["workload"].obj()["network"].obj();
    let k = network["k_target"].as_u64();
    assert_eq!(r["pairs"].arr().len(), 2);
    for (pair, profile) in r["pairs"].arr().iter().zip(["direct", "tor"]) {
        let pair = pair.obj();
        assert_eq!(pair["profile"].as_str(), profile);
        assert_eq!(
            r["link_profiles_sha256"].obj()[profile].as_str(),
            sha256_hex_file(&repo_root().join(format!("scenarios/profiles/{profile}.json")))
        );
        for label in ["control", "candidate"] {
            let layout = r[label].obj();
            let run = pair[label].obj();
            assert!(run["completed"].as_bool());
            let snapshots = layout["editions"].arr();
            let inserted = snapshots[2].obj();
            assert_eq!(
                inserted["new_inline_bytes"].as_u64() == 4160,
                label == "candidate"
            );
            assert_eq!(
                inserted["new_unique_data_objects"].as_u64() == 1,
                label == "control"
            );
            let initial = run["warmup"].obj();
            let mut prior = initial["storage"].obj()["object_bytes"].as_u64();
            let mut sent = initial["observed"].obj()["tx_bytes"].as_u64();
            assert!(sent > 0);
            for (i, edit) in run["edits"].arr().iter().enumerate() {
                let edit = edit.obj();
                let snapshot = snapshots[i + 1].obj();
                let covering = edit["covering"].obj();
                assert_eq!(covering["advertised_root"], snapshot["root_cid"]);
                assert_eq!(covering["fresh_covering_root"], snapshot["root_cid"]);
                assert_eq!(covering["shard_count"].as_u64(), 1);
                assert_eq!(edit["shards_changed_per_edit"], covering["new_shards"]);
                assert_eq!(
                    covering["new_manifest_pages"],
                    covering["manifest_page_count"]
                );
                let window = edit["window"].obj();
                assert_eq!(window["min_index_copies"].as_u64(), k);
                assert_eq!(window["min_shard_copies"].as_u64(), k);
                let stored = window["storage"].obj();
                assert_eq!(stored["pins"].as_u64(), i as u64 + 2);
                let metadata: u64 = [
                    "descriptor_bytes",
                    "manifest_bytes",
                    "index_bytes",
                    "retention_bytes",
                    "pin_bytes",
                ]
                .iter()
                .map(|key| stored[*key].as_u64())
                .sum();
                assert_eq!(stored["metadata_bytes"].as_u64(), metadata);
                let wire = window["observed"].obj();
                let root = Cid::from_text(snapshot["root_cid"].as_str()).unwrap();
                let index_request = root.as_canonical_bytes().len() as u64;
                assert_eq!(
                    wire["index_tx_bytes"].as_u64(),
                    (k - 1) * (index_request + covering["index_bytes"].as_u64())
                );
                // Each remote needs an index, descriptor and manifest. All other
                // requests, including the deliberately dropped one, are GetObject.
                let gets = wire["requests"].as_u64() - 3 * (k - 1);
                let request = GetObjectRequest::new(root).encode().len() as u64;
                let current = stored["object_bytes"].as_u64();
                let replies = current - prior - snapshot["new_object_bytes"].as_u64();
                assert_eq!(wire["payload_tx_bytes"].as_u64(), gets * request + replies);
                assert_eq!(wire["failed_requests"].as_u64(), u64::from(i == 2));
                assert_eq!(edit["bytes_sent_per_edit"], wire["tx_bytes"]);
                assert!(edit["edit_propagation_time_ns"].as_u64() > 0);
                prior = current;
                sent += wire["tx_bytes"].as_u64();
            }
            let after = run["after_edits"].obj();
            let repair = after["repair"].obj();
            assert!(repair["observed"].obj()["tx_bytes"].as_u64() > 0);
            sent += repair["observed"].obj()["tx_bytes"].as_u64();
            sent += after["late_repair"].obj()["tx_bytes"].as_u64();
            for phase in ["publisher_offline", "reader", "reader_offline"] {
                let visit = after[phase].obj();
                let tx = visit["wire"].obj()["tx_bytes"].as_u64();
                assert_eq!(tx == 0, phase != "reader");
                sent += tx;
                assert_eq!(visit["verified"].as_u64(), snapshots.len() as u64);
                for (read, snapshot) in visit["reads"].arr().iter().zip(snapshots) {
                    assert_eq!(
                        read.obj()["lookup_cids"].arr()[0],
                        snapshot.obj()["root_cid"]
                    );
                }
            }
            assert_eq!(run["run"].obj()["total_tx_bytes"].as_u64(), sent);
        }
    }
}

#[test]
#[ignore = "opt-in FSX-11 multi-MiB file and 1,024-name directory trials"]
fn filesystem_shard_pairs_keep_real_interiors_and_failed_repairs() {
    let trial = |factor: &str| {
        TestJson::parse_and_assert_canonical_key_order(&run_report(
            "filesystem-shard-experiment",
            &["--seeds=1000", "--vary", factor],
        ))
    };
    let target = trial("chunk-target");
    let cuts = trial("chunker");
    assert_eq!(target.obj()["fixture_sha256"], cuts.obj()["fixture_sha256"]);
    for (a, b) in target.obj()["pairs"]
        .arr()
        .iter()
        .zip(cuts.obj()["pairs"].arr())
    {
        assert_eq!(a.obj()["candidate"], b.obj()["control"]);
        let reuse = |arm: &str| {
            b.obj()[arm].obj()["edits"].arr()[1].obj()["covering"].obj()["reused_shards"].as_u64()
        };
        assert!(reuse("candidate") > reuse("control"));
    }
    let trees = trial("file-index");
    for arm in ["control", "candidate"] {
        let change = trees.obj()[arm].obj()["editions"].arr()[2].obj();
        assert_eq!(change["new_unique_data_bytes"].as_u64(), 0);
        assert!(change["new_file_interior_bytes"].as_u64() > 0);
    }
    let directories = trial("directory");
    let added = directories.obj()["pairs"].arr()[0].obj()["control"].obj()["edits"].arr()[0].obj()
        ["covering"]
        .obj();
    assert_ne!(added["shard_count"], added["fresh_shard_count"]);
    assert_eq!(added["advertised_root"], added["fresh_covering_root"]);
    for arm in ["control", "candidate"] {
        let rename = directories.obj()[arm].obj()["editions"].arr()[2].obj();
        assert_eq!(
            rename["new_object_bytes"],
            rename["new_directory_metadata_bytes"]
        );
        let tor = directories.obj()["pairs"].arr()[1].obj()[arm].obj();
        assert_eq!(tor["failed_at"].as_str(), "repair");
        let repair = tor["after_edits"].obj()["repair"].obj();
        assert!(!repair["converged"].as_bool());
        assert!(repair["time_to_target_ns"].is_null() && repair["bytes_to_target"].is_null());
        assert!(repair["observed"].obj()["tx_bytes"].as_u64() > 0);
        assert!(repair["shards_below_target"].as_u64() > 0);
        assert!(tor["after_edits"].obj()["late_repair"].obj()["tx_bytes"].as_u64() > 0);
    }
}

#[test]
fn filesystem_directories_pair_proofs_and_replay_edits_against_the_fresh_root() {
    let run = |flags: &[&str]| {
        TestJson::parse_and_assert_canonical_key_order(&run_report("directory-experiment", flags))
    };
    let controls = run(&["--seeds=1000"]);
    let full = run(&["--seeds=1000", "--layout=all"]);
    let isolated = [
        (
            "ordered",
            run(&["--seeds=1000", "--layout=ordered", "--case=quick"]),
        ),
        ("prefix", run(&["--seeds=1000", "--layout=prefix"])),
    ];
    let report = full.obj();
    assert_eq!(report["workload"], controls.obj()["workload"]);
    assert_eq!(
        report["fixture_sha256"].as_str(),
        "870cfc274b5eec470757409ddf9aa73c225da802551208629ab8c0d6497f075a"
    );
    let catalogs = report["catalogs"].arr();
    let mut checked = BTreeSet::new();
    for (i, catalog) in catalogs.iter().enumerate() {
        let row = catalog.obj();
        let id = row["id"].as_str();
        checked.insert(id);
        let layouts = row["layouts"].obj();
        let baseline = controls.obj()["catalogs"].arr()[i].obj();
        assert_eq!(row["probes"], baseline["probes"]);
        assert_eq!(row["logical_sha256"], baseline["logical_sha256"]);
        assert_eq!(baseline["layouts"].obj().len(), 2);
        for arm in ["flat", "ordered"] {
            assert_eq!(layouts[arm], baseline["layouts"].obj()[arm]);
        }
        for (arm, alone) in &isolated {
            let individual = alone.obj()["catalogs"].arr()[i].obj()["layouts"].obj();
            assert_eq!(individual.len(), 1);
            assert_eq!(layouts[*arm], individual[*arm]);
        }
        let probes = row["probes"].arr();
        if id.starts_with("names-") {
            let sources: Vec<_> = report["workload"].obj()["requests"]
                .arr()
                .iter()
                .map(TestJson::obj)
                .filter(|r| r["checkpoint"].as_str() == id)
                .collect();
            assert_eq!(probes[0].obj()["path"], sources[0]["path"]);
            for i in 1..4 {
                assert_eq!(probes[i].obj()["expected"], sources[i]["expected"]);
            }
        }
        for arm in ["flat", "ordered", "prefix"] {
            let layout = layouts[arm].obj();
            if arm == "flat" && id == "names-257" {
                assert_eq!(layout["status"].as_str(), "unsupported");
                assert!(!layout.contains_key("profiles"));
                continue;
            }
            let history = layout["history"].obj();
            assert!(history["eligible"].as_bool() && history["history_independent"].as_bool());
            let edits = history["edits"].arr();
            for edit in edits.iter().map(TestJson::obj) {
                assert_eq!(edit["root_cid"], edit["fresh_root_cid"]);
                assert!(edit["reachable_bytes_equal"].as_bool());
            }
            assert_eq!(edits.last().unwrap().obj()["root_cid"], history["root_cid"]);
            if id == "names-257" {
                assert_eq!(edits[3].obj()["root_cid"], history["root_cid"]);
                assert_eq!(edits[5].obj()["root_cid"], history["root_cid"]);
                if arm == "ordered" {
                    // Both insert orders cross the ordered height change at 257.
                    assert!(
                        edits[3].obj()["rewritten_bytes"].as_u64()
                            < edits[5].obj()["rewritten_bytes"].as_u64()
                    );
                } else {
                    // The cross-slot rename replaces both buckets and the index.
                    let rename = edits[6].obj();
                    assert_eq!(rename["new_directory_pages"].as_u64(), 3);
                    assert_eq!(rename["directory_encodes"], history["directory_pages"]);
                }
            }
            for name in ["direct", "tor"] {
                let profile = layout["profiles"].obj()[name].obj();
                assert_eq!(
                    profile["link_profile_sha256"].as_str(),
                    sha256_hex_file(&repo_root().join(format!("scenarios/profiles/{name}.json")))
                );
                let operations = profile["runs"].arr()[0].obj()["operations"].arr();
                assert_eq!(operations.len(), (probes.len() + edits.len()) * 2);
                for (i, pair) in operations.as_chunks::<2>().0.iter().enumerate() {
                    let cold = pair[0].obj();
                    let warm = pair[1].obj();
                    assert!(cold["verified"].as_bool() && warm["verified"].as_bool());
                    assert_eq!(cold["phase"].as_str(), "cold");
                    assert_eq!(warm["phase"].as_str(), "warm");
                    assert_eq!(cold["lookup_cids_sha256"], warm["lookup_cids_sha256"]);
                    assert_eq!(cold["work"], warm["work"]);
                    assert_eq!(cold["round_trips"], cold["work"].obj()["metadata_objects"]);
                    assert_eq!(cold["reply_bytes"], cold["work"].obj()["metadata_bytes"]);
                    assert_eq!(warm["wire_bytes"].as_u64(), 0);
                    assert_eq!(warm["local_hits"], cold["round_trips"]);
                    if i < probes.len() {
                        assert_eq!(cold["operation"], probes[i].obj()["operation"]);
                        assert_eq!(cold["rewritten_bytes"].as_u64(), 0);
                    } else {
                        let edit = edits[i - probes.len()].obj();
                        assert_eq!(cold["work"], edit["work"]);
                        assert_eq!(cold["rewritten_objects"], edit["rewritten_objects"]);
                        assert_eq!(warm["rewritten_bytes"], edit["rewritten_bytes"]);
                    }
                }
                if arm == "prefix" && id.starts_with("names-") {
                    let count = &probes[3].obj()["expected"].obj()["names"];
                    for i in [0, 2] {
                        let point = operations[i].obj();
                        assert_eq!(point["round_trips"].as_u64(), 2);
                        assert_eq!(point["work"].obj()["sort_entries"].as_u64(), 0);
                    }
                    let first = operations[4].obj();
                    assert_eq!(first["work"], operations[6].obj()["work"]);
                    assert_eq!(first["round_trips"], history["directory_pages"]);
                    assert_eq!(first["reply_bytes"], history["directory_bytes"]);
                    let work = first["work"].obj();
                    for key in ["entries_checked", "sort_entries", "peak_sort_entries"] {
                        assert_eq!(&work[key], count);
                    }
                    assert!(work["sort_comparisons"].as_u64() > 0);
                } else if id == "names-256" {
                    let complete = operations[6].obj()["round_trips"].as_u64();
                    for i in [0, 2, 4] {
                        let calls = operations[i].obj()["round_trips"].as_u64();
                        assert_eq!(
                            (calls, complete),
                            if arm == "flat" { (1, 1) } else { (2, 9) }
                        );
                    }
                }
            }
        }
    }
    assert_eq!(
        checked,
        BTreeSet::from([
            "deep",
            "empty",
            "names-255",
            "names-256",
            "names-257",
            "skewed"
        ])
    );
}

#[test]
#[ignore = "opt-in million-name cursor and edit replays"]
fn filesystem_directories_report_partial_cache_residency_without_truncation() {
    let text = run_report(
        "directory-experiment",
        &["--case=million", "--seeds=1000", "--layout=all"],
    );
    let report = TestJson::parse_and_assert_canonical_key_order(&text);
    let catalog = report.obj()["catalogs"].arr()[0].obj();
    let layouts = catalog["layouts"].obj();
    assert_eq!(layouts["flat"].obj()["status"].as_str(), "unsupported");
    assert_eq!(
        catalog["probes"].arr()[3].obj()["expected"].obj()["names"].as_u64(),
        1_000_000
    );
    for arm in ["ordered", "prefix"] {
        let layout = layouts[arm].obj();
        for name in ["direct", "tor"] {
            let rows =
                layout["profiles"].obj()[name].obj()["runs"].arr()[0].obj()["operations"].arr();
            let cold = rows[6].obj();
            let warm = rows[7].obj();
            assert_eq!(
                cold["round_trips"],
                layout["history"].obj()["directory_pages"]
            );
            assert!(warm["verified"].as_bool() && warm["wire_bytes"].as_u64() > 0);
            assert_eq!(
                warm["local_hits"].as_u64() + warm["round_trips"].as_u64(),
                cold["round_trips"].as_u64()
            );
            assert_eq!(rows[1].obj()["wire_bytes"].as_u64(), 0);
            if arm == "prefix" {
                assert_eq!(rows[0].obj()["round_trips"].as_u64(), 4);
                assert_eq!(rows[4].obj()["work"], cold["work"]);
                assert_eq!(rows[5].obj()["wire_bytes"], warm["wire_bytes"]);
                assert_eq!(cold["work"].obj()["sort_entries"].as_u64(), 1_000_000);
            }
        }
    }
}

#[test]
fn filesystem_experiment_pairs_every_request_and_preserves_the_town_browse() {
    let text = run_report("filesystem-experiment", &["--seeds=1000"]);
    assert_eq!(
        text,
        run_report("filesystem-experiment", &["--case=quick", "--seeds=1000"])
    );
    let archive = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = archive.obj();
    let small = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-read",
        &["--seeds=1000"],
    ));
    let fixture = small.obj()["fixture"].obj();
    assert_eq!(
        report["fixture_sha256"].as_str(),
        "870cfc274b5eec470757409ddf9aa73c225da802551208629ab8c0d6497f075a"
    );
    let checkpoints = report["control"].obj()["checkpoints"].arr();
    assert_eq!(checkpoints[0].obj()["root_cid"], fixture["root_cid"]);
    let requests = report["workload"].obj()["requests"].arr();
    let page = requests
        .iter()
        .position(|r| r.obj()["path"] == fixture["file_path"])
        .unwrap();
    assert_eq!(
        requests[page].obj()["expected"].obj()["sha256"],
        fixture["file_sha256"]
    );
    let mut traces = BTreeSet::new();
    for name in ["direct", "tor"] {
        let profile = report["profiles"].obj()[name].obj();
        let legacy = small.obj()["profiles"].obj()[name].obj();
        assert_eq!(
            profile["link_profile_sha256"],
            legacy["link_profile_sha256"]
        );
        let old = legacy["runs"].arr()[0].obj()["phases"].obj();
        let run = profile["runs"].arr()[0].obj();
        assert_eq!(run["seed"].as_u64(), 1000);
        assert!(traces.insert(run["trace_fingerprint"].as_str()));
        let operations = run["operations"].arr();
        assert_eq!(operations.len(), 4 * requests.len());
        for (i, visit) in operations.as_chunks::<4>().0.iter().enumerate() {
            let unsupported = requests[i].obj()["checkpoint"].as_str() == "names-257";
            for (row, (phase, cache)) in visit.iter().zip([
                ("one_shot", "empty"),
                ("cold_list", "empty"),
                ("after_listing", "metadata_warm"),
                ("repeat", "retained"),
            ]) {
                let row = row.obj();
                assert_eq!(row["target_index"].as_u64(), i as u64);
                assert_eq!(row["phase"].as_str(), phase);
                assert_eq!(row["cache_state"].as_str(), cache);
                assert_eq!(row["eligible"].as_bool(), !unsupported);
                assert_eq!(row["verified"].as_bool(), !unsupported);
                if unsupported {
                    assert_eq!(row["outcome"].as_str(), "unsupported");
                    assert!(row["observation"].is_null());
                    continue;
                }
                if row["operation"].as_str() == "lookup_miss" {
                    assert_eq!(row["outcome"].as_str(), "proven_miss");
                }
                if phase == "repeat" {
                    let sample = row["observation"].obj();
                    assert!(sample["requested_cids"].arr().is_empty());
                    assert_eq!(sample["costs"].obj()["wire_bytes"].as_u64(), 0);
                    assert!(sample["costs"].obj()["useful_bytes_per_second"].is_null());
                }
            }
        }
        let visit = &operations[4 * page..4 * page + 4];
        let cold = visit[0].obj()["observation"].obj();
        assert_eq!(
            cold["requested_cids"],
            old["first_open"].obj()["lookup_cids"]
        );
        assert_eq!(cold["costs"].obj()["useful_bytes"], fixture["file_bytes"]);
        assert_eq!(cold["costs"].obj()["round_trips"].as_u64(), 4);
        assert!(
            cold["latency_ns"].as_u64()
                > visit[2].obj()["observation"].obj()["latency_ns"].as_u64()
        );
        for (row, phase) in visit[1..]
            .iter()
            .zip(["cold_list", "first_open", "repeat_read"])
        {
            let sample = row.obj()["observation"].obj();
            let prior = old[phase].obj();
            for field in ["lookup_cids", "requested_cids"] {
                assert_eq!(sample[field], prior[field]);
            }
            assert_eq!(sample["costs"].obj()["request_bytes"], prior["tx_bytes"]);
            assert_eq!(sample["costs"].obj()["reply_bytes"], prior["rx_bytes"]);
        }
    }
}

#[test]
fn personal_web_charges_partial_reads_and_retries_but_not_retained_traffic() {
    let text = run_report(
        "filesystem-experiment",
        &["--case=personal-web-tiny", "--seeds=1000"],
    );
    let report = TestJson::parse_and_assert_canonical_key_order(&text);
    let inputs = report.obj()["workload"].obj();
    let schedule = inputs["access_schedule"].obj()["phases"].arr();
    for name in ["direct", "tor"] {
        let run = report.obj()["profiles"].obj()[name].obj()["runs"].arr()[0].obj();
        let visits = run["operations"].arr().as_chunks::<4>().0;
        assert_eq!(visits.len(), inputs["requests"].arr().len());
        let mut failures = Vec::new();
        let mut boundary_wire = 0;
        let mut scattered = BTreeSet::new();
        for (request, visit) in inputs["requests"].arr().iter().zip(visits) {
            for (phase, row) in schedule.iter().zip(visit) {
                assert_eq!(phase.obj()["phase"], row.obj()["phase"]);
                assert_eq!(phase.obj()["cache_state"], row.obj()["cache_state"]);
            }
            assert!(visit[1..].iter().all(|r| r.obj()["verified"].as_bool()));
            let repeat = visit[3].obj()["observation"].obj();
            assert!(repeat["requested_cids"].arr().is_empty());
            assert!(repeat["latency_ns"].is_null());
            assert_eq!(repeat["costs"].obj()["wire_bytes"].as_u64(), 0);
            assert!(repeat["costs"].obj()["useful_bytes_per_second"].is_null());

            let cold = visit[0].obj();
            let sample = cold["observation"].obj();
            let costs = sample["costs"].obj();
            let outcome = cold["outcome"].as_str();
            assert_eq!(cold["operation"], request.obj()["operation"]);
            if !cold["verified"].as_bool() {
                failures.push(outcome);
                assert!(sample["latency_ns"].is_null());
                assert_eq!(costs["useful_bytes"].as_u64(), 0);
                assert_eq!(costs["incomplete_verifications"].as_u64(), 1);
                assert_eq!(costs["failed_object_requests"].as_u64(), 1);
                assert!(costs["wire_bytes"].as_u64() > 0 && costs["elapsed_ns"].as_u64() > 0);
            }
            match cold["operation"].as_str() {
                "lookup_miss" => assert_eq!(outcome, "proven_miss"),
                "music_playback" => {
                    assert!(sample["first_window_ns"].as_u64() < sample["latency_ns"].as_u64());
                    assert_eq!(costs["useful_bytes"].as_u64(), (1 << 20) + 17);
                    assert_eq!(costs["data_requests"].as_u64(), 2);
                    assert!(costs["useful_bytes_per_second"].as_f64() > 0.0);
                }
                "video_scattered" => {
                    let op = request.obj()["op"].obj();
                    let start = op["start"].as_u64();
                    assert_eq!(op["end"].as_u64() - start, 65536);
                    assert!(scattered.insert(start / (512 * 1024)));
                    assert_eq!(costs["useful_bytes"].as_u64(), 65536);
                    assert_eq!(costs["data_requests"].as_u64(), 1);
                }
                "video_boundary" => {
                    boundary_wire += costs["wire_bytes"].as_u64();
                    assert_eq!(
                        costs["data_requests"].as_u64() - costs["retries"].as_u64(),
                        2
                    );
                    if outcome == "corrupt_rejected" {
                        assert_eq!(costs["leaf_payload_bytes"].as_u64(), 1 << 20);
                    }
                }
                _ => {}
            }
        }
        assert_eq!(scattered.len(), 4);
        assert_eq!(failures, ["unavailable", "unavailable", "corrupt_rejected"]);
        let boundary = run["summary"]
            .arr()
            .iter()
            .map(TestJson::obj)
            .find(|row| {
                row["phase"].as_str() == "one_shot" && row["operation"].as_str() == "video_boundary"
            })
            .unwrap();
        let totals = boundary["costs"].obj();
        assert_eq!(totals["retries"].as_u64(), 1);
        assert_eq!(totals["failed_object_requests"].as_u64(), 2);
        assert_eq!(totals["wire_bytes"].as_u64(), boundary_wire);
        assert_eq!(
            totals["wire_bytes_per_useful_byte"].as_f64(),
            boundary_wire as f64 / 131072.0
        );
    }
}

#[cfg(all(feature = "dpc-trial", any(target_os = "linux", target_os = "macos")))]
#[test]
#[ignore = "opt-in DPC-5 full local workload and temporary I/O, no hardware thresholds"]
fn dpc_local_reports_only_the_selected_arm_and_gates_its_process_peak() {
    let text = run_report(
        "dpc-experiment",
        &[
            "--local",
            "--arm=orion_ctx-mlkem768-5-lz4",
            "--hardware=test host",
        ],
    );
    let report = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = report.obj();
    let [row] = report["arms"].arr() else {
        panic!("expected one arm per process");
    };
    let row = row.obj();
    assert_eq!(row["arm"].obj()["id"].as_str(), "orion_ctx-mlkem768-5-lz4");
    assert_eq!(report["policies"].arr().len(), 1);
    let policy = report["policies"].arr()[row["content_index"].as_u64() as usize].obj();
    assert_eq!(policy["codec"].as_str(), "lz4");
    assert!(policy["private"].as_bool());
    assert!(!policy["leaves"].arr().is_empty());
    assert_eq!(row["grants"].arr().len(), 4);
    let timings_ok = policy["leaves"]
        .arr()
        .iter()
        .chain(row["grants"].arr())
        .all(|r| r.obj()["within_budget"].as_bool());
    assert_eq!(row["cpu_and_wall_passed"].as_bool(), timings_ok);

    assert_eq!(report["temporary_io"].arr().len(), 1);
    let proxy = report["temporary_io"].arr()[row["disk_index"].as_u64() as usize].obj();
    let peak = report["process_peak_rss_bytes"].as_u64();
    let before_io = report["process_peak_before_io_bytes"].as_u64();
    assert!((1..=peak).contains(&before_io));
    assert!((before_io..=peak).contains(&proxy["read"].obj()["process_peak_rss_bytes"].as_u64()));
    let limit = report["limits"].obj()["process_rss_bytes"].as_u64();
    assert_eq!(
        report["resource_gate_passed"].as_bool(),
        timings_ok && peak <= limit
    );
}

#[cfg(feature = "compression-trial")]
#[test]
fn compression_replays_personal_web_and_charges_the_selected_objects() {
    let args = ["--case=personal-web-tiny", "--seeds=1000"];
    let text = run_report("compression-experiment", &args);
    assert_eq!(text, run_report("compression-experiment", &args));
    let parsed = TestJson::parse_and_assert_canonical_key_order(&text);
    let trial = parsed.obj();
    let original =
        TestJson::parse_and_assert_canonical_key_order(&run_report("filesystem-experiment", &args));
    assert_eq!(
        trial["personal_web_sha256"],
        original.obj()["fixture_sha256"]
    );
    let inputs = trial["workload"].obj();
    for (key, old) in original.obj()["workload"].obj() {
        if matches!(key.as_str(), "checkpoints" | "requests") {
            assert_eq!(&inputs[key].arr()[..old.arr().len()], old.arr());
        } else {
            assert_eq!(&inputs[key], old);
        }
    }
    let arms = trial["arms"].arr();
    let baseline = arms[0].obj();
    let storage = baseline["storage"].obj()["checkpoints"].arr();
    assert_eq!(arms.len(), 4);
    for (arm, codec) in arms
        .iter()
        .map(TestJson::obj)
        .zip(["none", "zstd", "lz4", "brotli"])
    {
        assert_eq!(arm["codec"].as_str(), codec);
        assert_eq!(arm["status"].as_str(), "verified");
        let control = arm["control"].obj();
        assert!(control["history_independent"].as_bool() && control["replay_passed"].as_bool());
        let checkpoints = control["checkpoints"].arr();
        for (i, entry) in inputs["checkpoints"].arr().iter().enumerate() {
            let prior = &entry.obj()["same_as"];
            if !prior.is_null() {
                let old = checkpoints
                    .iter()
                    .find(|c| c.obj()["id"] == *prior)
                    .unwrap();
                for key in ["root_cid", "reachable_sha256"] {
                    assert_eq!(old.obj()[key], checkpoints[i].obj()[key]);
                }
            }
        }
        let rows = arm["storage"].obj()["checkpoints"].arr();
        let mixed = rows.last().unwrap().obj();
        assert!(mixed["duplicate_content_bytes_saved"].as_u64() > 0);
        if codec == "none" {
            for row in rows.iter().map(TestJson::obj) {
                assert_eq!(row["stored_bytes"], row["public_v1_reference_bytes"]);
            }
        } else {
            assert!(
                rows[0].obj()["stored_bytes"].as_u64() < storage[0].obj()["stored_bytes"].as_u64()
            );
            assert!(mixed["forced_expansion_bytes"].as_u64() > 0);
            for leaf in mixed["unique_content"].arr().iter().map(TestJson::obj) {
                if leaf["path"].as_str().ends_with(".txt") {
                    assert!(leaf["stored_bytes"].as_u64() < leaf["identity_bytes"].as_u64());
                } else {
                    assert_eq!(leaf["stored_bytes"], leaf["identity_bytes"]);
                }
            }
        }
        let post = rows[0].obj()["unique_content"]
            .arr()
            .iter()
            .map(TestJson::obj)
            .find(|leaf| leaf["path"].as_str().ends_with("hello-world.html"))
            .unwrap();
        for name in ["direct", "tor"] {
            let run = arm["profiles"].obj()[name].obj()["runs"].arr()[0].obj();
            let operations = run["operations"].arr();
            assert_eq!(operations.len(), inputs["requests"].arr().len() * 4);
            let cold = operations
                .iter()
                .map(TestJson::obj)
                .find(|op| {
                    op["phase"].as_str() == "one_shot" && op["operation"].as_str() == "blog_post"
                })
                .unwrap()["observation"]
                .obj();
            let costs = cold["costs"].obj();
            assert_eq!(
                costs["reply_bytes"].as_u64(),
                costs["metadata_bytes"].as_u64() + post["stored_bytes"].as_u64()
                    - post["framing_bytes"].as_u64()
            );
            assert_eq!(cold["first_verified_bytes_ns"], cold["latency_ns"]);
            for op in operations
                .iter()
                .map(TestJson::obj)
                .filter(|op| op["phase"].as_str() == "repeat")
            {
                let obs = op["observation"].obj();
                assert!(op["verified"].as_bool() && obs["first_verified_bytes_ns"].is_null());
                assert_eq!(obs["costs"].obj()["wire_bytes"].as_u64(), 0);
            }
        }
    }
}

#[test]
#[ignore = "opt-in personal web: wide album, multimedia and both flat bounds"]
fn personal_web_keeps_oversized_inputs_out_of_the_timing_samples() {
    let text = run_report(
        "filesystem-experiment",
        &["--case=personal-web", "--seeds=1000"],
    );
    let report = TestJson::parse_and_assert_canonical_key_order(&text);
    let rows = report.obj()["control"].obj()["checkpoints"].arr();
    let requests = report.obj()["workload"].obj()["requests"].arr();
    for (id, limit) in [
        ("album-257", "directory_entries"),
        ("video-overflow", "file_parts"),
    ] {
        let row = rows
            .iter()
            .map(TestJson::obj)
            .find(|r| r["id"].as_str() == id)
            .unwrap();
        assert_eq!(row["limit"].as_str(), limit);
        assert_eq!(row["required"].as_u64(), 257);
        assert_eq!(row["maximum"].as_u64(), 256);
        assert!(!row.contains_key("root_cid"));
        for name in ["direct", "tor"] {
            let run = report.obj()["profiles"].obj()[name].obj()["runs"].arr()[0].obj();
            let unsupported: Vec<_> = run["operations"]
                .arr()
                .iter()
                .map(TestJson::obj)
                .filter(|o| {
                    requests[o["target_index"].as_u64() as usize].obj()["checkpoint"].as_str() == id
                })
                .collect();
            assert!(!unsupported.is_empty());
            assert!(
                unsupported
                    .iter()
                    .all(|o| o["outcome"].as_str() == "unsupported"
                        && !o["eligible"].as_bool()
                        && o["observation"].is_null())
            );
        }
    }
}

#[test]
#[ignore = "opt-in FSX-03 multipart range and sequential read measurements"]
fn filesystem_experiment_measures_only_the_intersecting_parts() {
    let text = run_report("filesystem-experiment", &["--case=edits", "--seeds=1000"]);
    let archive = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = archive.obj();
    assert_eq!(
        report["fixture_sha256"].as_str(),
        "5ead2190d4d62035bbc5bce3f058844c0fa94e9765a767b9b983be72d494685e"
    );
    for name in ["direct", "tor"] {
        let operations =
            report["profiles"].obj()[name].obj()["runs"].arr()[0].obj()["operations"].arr();
        let sample = |kind| {
            let row = operations
                .iter()
                .map(TestJson::obj)
                .find(|r| r["phase"].as_str() == "one_shot" && r["operation"].as_str() == kind)
                .unwrap();
            assert!(row["verified"].as_bool());
            row["observation"].obj()
        };
        let seq = sample("sequential_read");
        let all = seq["requested_cids"].arr();
        assert_eq!(all.len(), 10);
        assert_eq!(seq["costs"].obj()["useful_bytes"].as_u64(), 8 << 20);
        assert_eq!(sample("first_64_kib")["requested_cids"].arr(), &all[..3]);
        let cross = sample("cross_boundary_range");
        assert_eq!(cross["requested_cids"].arr(), &all[..4]);
        for row in [cross, sample("random_range")] {
            let costs = row["costs"].obj();
            assert_eq!(costs["useful_bytes"].as_u64(), 64 << 10);
            assert_eq!(costs["metadata_objects"].as_u64(), 2);
            assert!(costs["wire_bytes_per_useful_byte"].as_f64() > 16.0);
        }
    }
}

#[test]
#[ignore = "opt-in FSX-07 paired sizing sweeps and incremental history checks"]
fn filesystem_sizes_pair_only_eligible_reads_and_distinguish_payload_from_wire() {
    let local = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-corpus",
        &["--case=sizes"],
    ));
    let text = run_report("filesystem-experiment", &["--case=sizes", "--seeds=1000"]);
    let result = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = result.obj();
    assert_eq!(report["workload"], local.obj()["workload"]);
    assert_eq!(
        report["fixture_sha256"].as_str(),
        "be370b577dfcb252a8eccf1e5d52e228b5b690beafe5881aecf2ce84108cdf67"
    );
    let layouts = report["layouts"].arr();
    let controls = local.obj()["file_sizes"].obj()["layouts"].arr();
    assert_eq!(layouts.len(), controls.len());
    let inputs = report["combined_inputs"].obj();
    assert_eq!(inputs.len(), layouts.len());
    let mut targets = BTreeMap::<_, BTreeSet<_>>::new();
    let mut thresholds = BTreeSet::new();
    let mut chunk_profile = None;
    for (index, (layout, control)) in layouts.iter().zip(controls).enumerate() {
        let layout = layout.obj();
        assert_eq!(&layout["control"], control);
        let c = control.obj();
        assert!(c["eligible"].as_bool() && c["history_independent"].as_bool());
        let input = inputs[c["profile"].as_str()].obj();
        assert_eq!(input["layout_index"].as_u64(), index as u64);
        let supported = c["checkpoints"]
            .arr()
            .iter()
            .enumerate()
            .filter(|(_, row)| row.obj()["status"].as_str() == "verified")
            .map(|(i, _)| i as u64);
        assert!(
            input["checkpoint_indices"]
                .arr()
                .iter()
                .map(TestJson::as_u64)
                .eq(supported)
        );
        let algorithm = c["algorithm"].as_str();
        let fixed = algorithm == "fixed";
        let target = c["target_bytes"].as_u64();
        let cutoff = c["encoding"].obj()["inline_limit_bytes"].as_u64();
        if cutoff == 4096 {
            assert!(targets.entry(algorithm).or_default().insert(target));
        }
        if fixed && target == 1 << 20 {
            assert_eq!(
                *chunk_profile.get_or_insert(&c["chunk_profile"]),
                &c["chunk_profile"]
            );
            assert!(thresholds.insert(cutoff));
        }
        let row = |name: &str| {
            c["checkpoints"]
                .arr()
                .iter()
                .map(TestJson::obj)
                .find(|r| r["id"].as_str() == name)
                .unwrap()
        };
        assert_eq!(
            row("overwrite")["root_cid"],
            row("overwrite-via-insert")["root_cid"]
        );
        assert_eq!(
            row("original")["reachable_sha256"],
            row("undo")["reachable_sha256"]
        );
        let insert = row("insert");
        assert_eq!(insert["delta"].obj()["retained_bytes"].as_u64() == 0, fixed);
        assert_eq!(
            insert["publication_scan_bytes"].as_u64()
                + insert["suffix"].obj()["reused_bytes"].as_u64(),
            (8 << 20) + 64
        );
        let limited = (fixed && target == 65536) || algorithm == "rabin64";
        if limited {
            assert_eq!(row("capacity")["part_count"].as_u64(), 256);
            let over = row("over-capacity");
            assert_eq!(over["status"].as_str(), "unsupported");
            assert_eq!(over["required"].as_u64(), 257);
            assert!(!over.contains_key("root_cid"));
        }
        for network in ["direct", "tor"] {
            let profile = layout["profiles"].obj()[network].obj();
            let stats = |op: &str, phase: &str| {
                profile["summary"]
                    .arr()
                    .iter()
                    .map(TestJson::obj)
                    .find(|s| s["operation"].as_str() == op && s["phase"].as_str() == phase)
                    .unwrap()
            };
            for phase in ["one_shot", "after_listing"] {
                for op in [
                    "first_64_kib",
                    "random_range",
                    "aligned_range",
                    "cross_boundary_range",
                    "sequential_read",
                ] {
                    let s = stats(op, phase);
                    assert_eq!(s["verified_successes"], s["scheduled"]);
                    assert!(
                        s["p50_ns"].as_u64() > 0 && s["p95_ns"].as_u64() >= s["p50_ns"].as_u64()
                    );
                    let costs = s["costs"].obj();
                    assert!(costs["useful_bytes_per_second"].as_f64() > 0.0);
                    assert_eq!(
                        costs["wire_bytes"].as_u64(),
                        costs["wire_overhead_bytes"].as_u64() + costs["remote_body_bytes"].as_u64()
                    );
                    if fixed && matches!(op, "aligned_range" | "cross_boundary_range") {
                        let leaves = if op == "aligned_range" { 1 } else { 2 };
                        let ratio = (leaves * target) as f64 / 65536.0;
                        assert_eq!(costs["leaf_payload_bytes_per_useful_byte"].as_f64(), ratio);
                        assert!(costs["wire_bytes_per_useful_byte"].as_f64() > ratio);
                    }
                }
                for n in [1023, 1024, 1025, 4095, 4096, 4097, 16383, 16384, 16385] {
                    let id = format!("page_{n}");
                    let page = stats(&id, phase);
                    assert_eq!(page["verified_successes"].as_u64(), 1);
                    assert_eq!(row(&id)["inline"].as_bool(), n <= cutoff);
                    let costs = page["costs"].obj();
                    assert_eq!(
                        costs["inline_payload_bytes"].as_u64(),
                        if n <= cutoff { n } else { 0 }
                    );
                    assert_eq!(costs["data_requests"].as_u64(), u64::from(n > cutoff));
                }
                let over = stats("over-capacity", phase);
                assert_eq!(over["eligible_attempts"].as_u64(), u64::from(!limited));
                assert_eq!(over["costs"].is_null(), limited);
            }
            assert_eq!(
                stats("sequential_read", "repeat")["costs"].obj()["wire_bytes"].as_u64(),
                0
            );
            assert!(
                stats("empty_file", "one_shot")["costs"].obj()["wire_bytes_per_useful_byte"]
                    .is_null()
            );
        }
    }
    assert_eq!(thresholds, BTreeSet::from([1024, 4096, 16384]));
    for method in ["fixed", "fastcdc-gear", "rabin64"] {
        assert_eq!(
            targets[method],
            BTreeSet::from([65536, 262144, 524288, 1048576])
        );
    }
}

#[test]
#[ignore = "opt-in FSX-14 five-seed catalog comparison"]
fn filesystem_catalogs_pair_mixed_paths_transitions_and_faults_without_file_fetches() {
    let local = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-corpus",
        &["--case=catalogs"],
    ));
    let result = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-experiment",
        &["--case=catalogs", "--seeds=1000..=1004"],
    ));
    let report = result.obj();
    assert_eq!(report["fixture_sha256"], local.obj()["fixture_sha256"]);
    let targets = report["workload"].obj()["requests"].arr();
    let controls = local.obj()["directory_layouts"].obj()["layouts"].arr();
    assert_eq!(report["layouts"].arr().len(), 3);
    for (i, layout) in report["layouts"]
        .arr()
        .iter()
        .map(TestJson::obj)
        .enumerate()
    {
        assert_eq!(layout["control"], controls[i]);
        let control = controls[i].obj();
        let arm = control["catalog"].as_str();
        assert_eq!(arm, ["flat", "ordered", "adaptive"][i]);
        assert!(control["replay_passed"].as_bool() && control["history_independent"].as_bool());
        let rows: BTreeMap<_, _> = control["checkpoints"]
            .arr()
            .iter()
            .map(|c| (c.obj()["id"].as_str(), c.obj()))
            .collect();
        if arm == "adaptive" {
            for (a, b) in [
                ("album-255", "undo-all"),
                ("album-256", "collapse"),
                ("album-257", "regrow"),
                ("album-257", "renamed"),
                ("staged", "undo-rename"),
            ] {
                assert_eq!(rows[a]["root_cid"], rows[b]["root_cid"]);
                assert_eq!(rows[a]["reachable_sha256"], rows[b]["reachable_sha256"]);
            }
            for (id, pages) in [("album-257", 12), ("collapse", 1), ("regrow", 12)] {
                let row = rows[id];
                for dir in row["directories"].arr().iter().map(TestJson::obj) {
                    let album = dir["path"].as_str() == "web/album";
                    assert_eq!(dir["pages"].as_u64(), if album { pages } else { 1 });
                    assert_eq!(
                        dir["representation"].as_str() == "ordered",
                        album && pages > 1
                    );
                }
                let delta = row["delta"].obj();
                assert_eq!(delta["ancestors_changed"].as_u64(), 2);
                assert_eq!(delta["new_directory_pages"].as_u64(), pages + 2);
                assert!(delta["reused_directory_bytes"].as_u64() > 0);
                let work = row["work"].obj();
                assert_eq!(work["metadata_bytes_encoded"], delta["new_directory_bytes"]);
                assert!(work["peak_edit_entries"].as_u64() >= 257);
            }
        }
        for name in ["direct", "tor"] {
            let profile = layout["profiles"].obj()[name].obj();
            let checks = profile["cold_directory_metadata"].arr();
            let runs = profile["runs"].arr();
            assert_eq!(checks.len(), 5);
            assert_eq!(checks.len(), runs.len());
            for (check, run) in checks.iter().zip(runs) {
                let check = check.obj();
                assert_eq!(check["seed"], run.obj()["seed"]);
                assert_eq!(check["verified_257_listings"].as_u64() > 0, arm != "flat");
                assert_eq!(check["over_limit"].as_u64() > 0, arm == "ordered");
                let worst = check["worst_by_operation"].obj();
                for (kind, extra) in [
                    ("path_hit", 1),
                    ("lookup_miss", 2),
                    ("first_listing", 1),
                    ("complete_listing", 8),
                ] {
                    assert_eq!(
                        worst[kind].obj()["extra_requests"].as_u64(),
                        if arm == "ordered" { extra } else { 0 }
                    );
                }
                let operations = run.obj()["operations"].arr();
                assert_eq!(operations.len(), 4 * targets.len());
                for (target, phases) in targets.iter().zip(operations.as_chunks::<4>().0) {
                    let id = target.obj()["checkpoint"].as_str();
                    if arm == "flat" && rows[id]["status"].as_str() == "unsupported" {
                        assert!(
                            phases.iter().all(|p| p.obj()["observation"].is_null()
                                && !p.obj()["eligible"].as_bool())
                        );
                        continue;
                    }
                    let first = phases[0].obj();
                    let cold = first["observation"].obj();
                    let costs = cold["costs"].obj();
                    assert_eq!(costs["object_requests"], costs["directory_requests"]);
                    assert_eq!(
                        costs["logical_lookups"].as_u64(),
                        cold["lookup_cids"].arr().len() as u64
                    );
                    assert!(phases[1..].iter().all(|p| p.obj()["verified"].as_bool()));
                    assert_eq!(
                        phases[3].obj()["observation"].obj()["costs"].obj()["wire_bytes"].as_u64(),
                        0
                    );
                    match first["operation"].as_str() {
                        "missing_proof" => assert_eq!(first["outcome"].as_str(), "unavailable"),
                        "corrupt_proof" => {
                            assert_eq!(first["outcome"].as_str(), "corrupt_rejected")
                        }
                        "retry_proof" => assert_eq!(costs["retries"].as_u64(), 1),
                        _ => assert!(first["verified"].as_bool()),
                    }
                }
            }
        }
    }
}

#[test]
fn filesystem_parallel_overlaps_only_required_pages_and_charges_every_attempt() {
    let result = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-experiment",
        &["--case=parallel", "--seeds=1000"],
    ));
    let report = result.obj();
    assert!(report["control"].obj()["history_independent"].as_bool());
    let primary = report["primary"].obj()["target_index"].as_u64() as usize;
    let [one, four] = report["arms"].arr() else {
        panic!("expected two schedules")
    };
    for network in ["direct", "tor"] {
        let serial = one.obj()["profiles"].obj()[network].obj();
        let parallel = four.obj()["profiles"].obj()[network].obj();
        assert_eq!(
            serial["link_profile_sha256"],
            parallel["link_profile_sha256"]
        );
        let incomplete = parallel["summary"]
            .arr()
            .iter()
            .map(TestJson::obj)
            .find(|row| {
                row["phase"].as_str() == "one_shot" && row["operation"].as_str() == "missing_proof"
            })
            .unwrap();
        assert_eq!(incomplete["verified_successes"].as_u64(), 0);
        for p in ["p50", "p95"] {
            assert!(incomplete[&format!("{p}_censored")].as_bool());
            assert!(incomplete[&format!("{p}_ns")].is_null());
        }
        let [a, b] = [serial, parallel].map(|p| p["runs"].arr()[0].obj()["operations"].arr());
        assert_eq!(
            a.len(),
            report["workload"].obj()["requests"].arr().len() * 4
        );
        assert_eq!(a.len(), b.len());
        let cold = |i: usize| b[4 * i].obj()["observation"].obj();
        let listing = cold(primary);
        let old = a[4 * primary].obj()["observation"].obj();
        assert_eq!(listing["reader_cids"], old["lookup_cids"]);
        assert_eq!(listing["requested_cids"].arr().len(), 12);
        assert_eq!(
            listing["costs"].obj()["wire_bytes"],
            old["costs"].obj()["wire_bytes"]
        );
        assert_eq!(listing["costs"].obj()["dependency_waves"].as_u64(), 5);
        assert_eq!(
            listing["costs"].obj()["peak_requests_in_flight"].as_u64(),
            4
        );
        assert!(listing["latency_ns"].as_u64() < old["latency_ns"].as_u64());
        for (i, (left, right)) in a.iter().zip(b).enumerate() {
            let (left, right) = (left.obj(), right.obj());
            assert_eq!(left["outcome"], right["outcome"]);
            let obs = right["observation"].obj();
            let costs = obs["costs"].obj();
            assert!(
                costs["peak_working_bytes"].as_u64() <= report["working_set_limit_bytes"].as_u64()
            );
            assert_eq!(
                costs["network_calls"].as_u64(),
                obs["calls"].arr().len() as u64
            );
            if i % 4 == 3 {
                assert!(right["verified"].as_bool());
                assert_eq!(costs["sent_wire_bytes"].as_u64(), 0);
                assert_eq!(costs["dependency_waves"].as_u64(), 0);
            }
            if i % 4 != 0 {
                continue;
            }
            if !right["verified"].as_bool() {
                assert!(obs["latency_ns"].is_null());
                assert_eq!(costs["useful_bytes"].as_u64(), 0);
                assert_eq!(costs["extra_bytes"], costs["sent_wire_bytes"]);
            }
            match right["operation"].as_str() {
                "one_object" => {
                    assert_eq!(costs["network_calls"].as_u64(), 1);
                    assert_eq!(obs["latency_ns"], left["observation"].obj()["latency_ns"]);
                }
                "first_listing" => assert_eq!(costs["network_calls"].as_u64(), 3),
                "sibling_seek" | "sequential_read" => {
                    assert_eq!(costs["file_metadata_requests"].as_u64(), 3);
                    assert_eq!(costs["data_requests"].as_u64(), 2);
                    assert_eq!(costs["dependency_waves"].as_u64(), 5);
                    assert!(right["verified"].as_bool());
                }
                "lookup_miss" => {
                    assert_eq!(right["outcome"].as_str(), "proven_miss");
                    assert_eq!(costs["network_calls"].as_u64(), 4);
                    assert_eq!(costs["dependency_waves"].as_u64(), 3);
                }
                "missing_proof" | "missing_index" => {
                    assert_eq!(right["outcome"].as_str(), "unavailable");
                    // Immediate failure and sibling cancellation share a timestamp.
                    assert_eq!(costs["peak_requests_in_flight"].as_u64(), 2);
                    assert_eq!(costs["cancelled_lookups"].as_u64(), 1);
                }
                "corrupt_proof" | "corrupt_index" | "corrupt_data" => {
                    assert_eq!(right["outcome"].as_str(), "corrupt_rejected");
                    assert_eq!(costs["corrupt_rejections"].as_u64(), 1);
                }
                "interrupted_proof" => {
                    assert_eq!(right["outcome"].as_str(), "cancelled");
                    assert_eq!(costs["cancelled_lookups"].as_u64(), 2);
                    assert_eq!(costs["late_bytes"].as_u64(), 0);
                }
                "retry_proof" => {
                    assert_eq!(right["outcome"].as_str(), "proven_miss");
                    assert_ne!(obs["completion_cids"], obs["lookup_cids"]);
                    assert_eq!(costs["network_calls"].as_u64(), 5);
                    assert_eq!(costs["logical_lookups"].as_u64(), 4);
                    assert_eq!(costs["dependency_waves"].as_u64(), 4);
                    assert_eq!(costs["retries"].as_u64(), 1);
                    assert!(obs["calls"].arr()[2].obj()["request_bytes"].as_u64() > 0);
                    assert_eq!(
                        obs["requested_cids"].arr()[2],
                        obs["requested_cids"].arr()[4]
                    );
                }
                _ => {}
            }
        }
    }
}

#[test]
fn filesystem_batch_charges_real_frames_for_the_same_verified_pages() {
    let result = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-experiment",
        &["--case=batch", "--seeds=1000"],
    ));
    let report = result.obj();
    let primary = report["primary"].obj();
    assert_eq!(primary["metric"].as_str(), "network_calls");
    assert_eq!(primary["control"].as_str(), "parallel");
    let listing = 4 * primary["target_index"].as_u64() as usize;
    let control = report["control"].obj();
    assert!(control["replay_passed"].as_bool());
    assert!(control["comparisons"].arr().iter().all(|pair| {
        pair.obj()["root_equal"].as_bool() && pair.obj()["reachable_bytes_equal"].as_bool()
    }));
    let [serial, parallel, batch] = report["arms"].arr() else {
        panic!("expected three retrieval schedules")
    };
    assert_eq!(parallel.obj()["width"], batch.obj()["width"]);
    for network in ["direct", "tor"] {
        let [a, b, c] = [serial, parallel, batch].map(|arm| {
            arm.obj()["profiles"].obj()[network].obj()["runs"].arr()[0].obj()["operations"].arr()
        });
        assert_eq!(
            c.len(),
            4 * report["workload"].obj()["requests"].arr().len()
        );
        let full = c[listing].obj()["observation"].obj();
        let singles = b[listing].obj()["observation"].obj()["costs"].obj();
        let costs = full["costs"].obj();
        assert_eq!(costs["logical_lookups"].as_u64(), 12);
        assert_eq!(singles["network_calls"].as_u64(), 12);
        assert_eq!(costs["network_calls"].as_u64(), 5);
        assert_eq!(costs["dependency_waves"], singles["dependency_waves"]);
        assert_eq!(costs["raw_reply_bytes"], singles["raw_reply_bytes"]);
        assert!(costs["sent_wire_bytes"].as_u64() > singles["sent_wire_bytes"].as_u64());
        let calls = full["calls"].arr();
        assert_eq!(
            calls
                .iter()
                .map(|c| c.obj()["cids"].arr().len())
                .collect::<Vec<_>>(),
            [1, 2, 4, 4, 1]
        );
        for call in calls[1..4].iter().map(TestJson::obj) {
            let ids = call["cids"].arr();
            let mut request = vec![collective_host::PEER_WIRE_VERSION_DRAFT_V1, ids.len() as u8];
            for id in ids {
                request
                    .extend_from_slice(Cid::from_text(id.as_str()).unwrap().as_canonical_bytes());
            }
            assert_eq!(call["request_sha256"].as_str(), sha256_hex(&request));
            assert_eq!(call["request_bytes"].as_u64(), request.len() as u64);
            assert_eq!(call["reply_items"].arr().len(), ids.len());
            let mut reply_bytes = request.len() as u64;
            for item in call["reply_items"].arr().iter().map(TestJson::obj) {
                assert!(ids.contains(&item["cid"]));
                reply_bytes += 5 + item["raw_bytes"].as_u64();
            }
            assert_eq!(call["publisher_tx_bytes"].as_u64(), reply_bytes);
            assert_eq!(call["reply_bytes"].as_u64(), reply_bytes);
        }
        for (i, row) in c.iter().map(TestJson::obj).enumerate() {
            let obs = row["observation"].obj();
            let costs = obs["costs"].obj();
            let calls = obs["calls"].arr();
            assert_eq!(costs["network_calls"].as_u64(), calls.len() as u64);
            assert!(costs["peak_objects_in_flight"].as_u64() <= 4);
            assert!(
                costs["peak_bytes_in_flight"].as_u64() <= report["in_flight_limit_bytes"].as_u64()
            );
            for baseline in [a, b] {
                assert_eq!(row["outcome"], baseline[i].obj()["outcome"]);
                if row["verified"].as_bool() {
                    assert_eq!(
                        obs["reader_cids"],
                        baseline[i].obj()["observation"].obj()["reader_cids"]
                    );
                }
            }
            if row["phase"].as_str() == "repeat" {
                assert!(row["verified"].as_bool() && calls.is_empty());
                assert_eq!(costs["sent_wire_bytes"].as_u64(), 0);
            }
            if row["phase"].as_str() != "one_shot" {
                continue;
            }
            if !row["verified"].as_bool() {
                assert!(obs["latency_ns"].is_null());
                assert_eq!(costs["extra_bytes"], costs["sent_wire_bytes"]);
            }
            match row["operation"].as_str() {
                "one_object" | "first_listing" => assert_eq!(costs["batch_calls"].as_u64(), 0),
                "lookup_miss" => {
                    assert_eq!(row["outcome"].as_str(), "proven_miss");
                    assert_eq!(calls[2].obj()["cids"].arr().len(), 2);
                }
                "sibling_seek" | "sequential_read" => {
                    assert_eq!(costs["file_metadata_requests"].as_u64(), 2);
                    assert_eq!(costs["data_requests"].as_u64(), 2);
                    assert_eq!(costs["batch_calls"].as_u64(), 1);
                }
                "missing_proof" | "missing_index" => {
                    assert_eq!(row["outcome"].as_str(), "unavailable");
                    assert_eq!(costs["missing_items"].as_u64(), 1);
                }
                "corrupt_proof" | "corrupt_index" => {
                    assert_eq!(row["outcome"].as_str(), "corrupt_rejected");
                    assert_eq!(costs["retries"].as_u64(), 0);
                }
                "retry_proof" => {
                    assert_eq!(costs["logical_lookups"].as_u64(), 4);
                    assert_eq!(costs["transport_failures"].as_u64(), 1);
                    assert_eq!(costs["retries"].as_u64(), 2);
                    assert_eq!(costs["dependency_waves"].as_u64(), 4);
                    let lost = calls[2].obj();
                    assert!(!lost["transport_error"].is_null());
                    assert_eq!(calls.len(), 5);
                    for retry in calls[3..].iter().map(TestJson::obj) {
                        assert!(lost["cids"].arr().contains(&retry["cid"]));
                        assert_eq!(retry["attempt"].as_u64(), 2);
                    }
                }
                "interrupted_proof" => {
                    assert_eq!(row["outcome"].as_str(), "cancelled");
                    assert_eq!(costs["cancelled_lookups"].as_u64(), 2);
                    assert_eq!(costs["late_bytes"].as_u64(), 0);
                    assert_eq!(costs["retries"].as_u64(), 0);
                }
                _ => {}
            }
        }
    }
}

#[test]
#[ignore = "opt-in FSX-15 manifest transitions and 256 MiB capacity probe"]
fn filesystem_manifests_pair_gear_leaves_and_limit_every_supported_cold_read() {
    let local = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-corpus",
        &["--case=manifests"],
    ));
    let result = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-experiment",
        &["--case=manifests", "--seeds=1000..=1004"],
    ));
    let report = result.obj();
    assert_eq!(report["workload"], local.obj()["workload"]);
    assert_eq!(report["fixture_sha256"], local.obj()["fixture_sha256"]);
    let targets = report["workload"].obj()["requests"].arr();
    let controls = local.obj()["file_manifests"].obj()["layouts"].arr();
    let mut leaves = BTreeMap::new();
    let mut flat = BTreeMap::new();
    let layouts = report["layouts"].arr();
    assert_eq!(layouts.len(), 3);
    for (i, layout) in layouts.iter().map(TestJson::obj).enumerate() {
        assert_eq!(layout["control"], controls[i]);
        let control = layout["control"].obj();
        let arm = control["manifest"].as_str();
        assert_eq!(arm, ["flat", "indexed", "adaptive"][i]);
        assert!(control["replay_passed"].as_bool() && control["history_independent"].as_bool());
        let rows: BTreeMap<_, _> = control["checkpoints"]
            .arr()
            .iter()
            .map(|c| (c.obj()["id"].as_str(), c.obj()))
            .collect();
        for (&id, row) in &rows {
            if arm == "flat" && matches!(id, "parts-257" | "indexed-append" | "regrow" | "large") {
                assert_eq!(row["status"].as_str(), "unsupported");
                assert!(!row.contains_key("root_cid"));
                continue;
            }
            let scan = row["files"]
                .arr()
                .iter()
                .map(TestJson::obj)
                .find(|f| f["path"].as_str() == "shelf/scan.bin")
                .unwrap();
            let digest = &scan["ordered_parts_sha256"];
            assert_eq!(*leaves.entry(id).or_insert(digest), digest);
            let count = scan["part_count"].as_u64();
            let expected = if scan["length"].as_u64() <= 16_384 {
                "inline"
            } else if arm == "indexed" || count > 256 {
                "file-index"
            } else {
                "flat"
            };
            assert_eq!(scan["representation"].as_str(), expected, "{arm} {id}");
            match id {
                "parts-255" => assert_eq!(count, 255),
                "parts-256" | "max-flat" => {
                    assert_eq!(count, 256);
                    assert_eq!(scan["distinct_data_cids"].as_u64(), 1);
                }
                "parts-257" | "large" => {
                    assert_eq!(count, 257);
                    assert_eq!(scan["length"].as_u64() > 256 << 20, id == "large");
                    let work = row["work"].obj();
                    let delta = row["delta"].obj();
                    assert_eq!(delta["retained_parts"].as_u64(), 256);
                    assert!(work["bytes_encoded"].as_u64() > delta["new_object_bytes"].as_u64());
                    assert!(work["objects_encoded"].as_u64() > delta["objects_changed"].as_u64());
                }
                _ => {}
            }
        }
        for (a, b) in [
            ("original", "undo-insert"),
            ("overwrite", "overwrite-via-insert"),
            ("page_16384", "restore_16384"),
            ("parts-256", "truncate"),
            ("parts-255", "undo-parts"),
        ] {
            assert_eq!(rows[a]["root_cid"], rows[b]["root_cid"]);
            assert_eq!(rows[a]["reachable_sha256"], rows[b]["reachable_sha256"]);
        }
        for network in ["direct", "tor"] {
            let profile = layout["profiles"].obj()[network].obj();
            let checks = profile["cold_file_metadata"].arr();
            let runs = profile["runs"].arr();
            assert_eq!(checks.len(), 5);
            assert_eq!(runs.len(), checks.len());
            for (check, run) in checks.iter().zip(runs) {
                assert_eq!(check.obj()["seed"], run.obj()["seed"]);
                assert_eq!(check.obj()["over_limit"].as_u64() > 0, arm == "indexed");
                let operations = run.obj()["operations"].arr();
                assert_eq!(operations.len(), 4 * targets.len());
                for (target, phases) in targets.iter().zip(operations.as_chunks::<4>().0) {
                    let id = target.obj()["checkpoint"].as_str();
                    if rows[id]["status"].as_str() == "unsupported" {
                        assert!(
                            phases
                                .iter()
                                .all(|p| p.obj()["outcome"].as_str() == "unsupported"
                                    && p.obj()["observation"].is_null())
                        );
                        continue;
                    }
                    assert!(phases[1..].iter().all(|p| p.obj()["verified"].as_bool()));
                    let costs = |n: usize| phases[n].obj()["observation"].obj()["costs"].obj();
                    assert_eq!(costs(3)["wire_bytes"].as_u64(), 0);
                    let key = (
                        network,
                        run.obj()["seed"].as_u64(),
                        phases[0].obj()["target_index"].as_u64(),
                    );
                    let metadata = costs(0)["file_metadata_requests"].as_u64();
                    let data = costs(0)["data_requests"].as_u64();
                    if arm == "flat" {
                        flat.insert(key, (metadata, data));
                    } else if let Some(&(baseline, payload)) = flat.get(&key) {
                        assert_eq!(data, payload);
                        if arm == "adaptive" {
                            assert!(metadata <= baseline + 2);
                        }
                    }
                    match phases[0].obj()["operation"].as_str() {
                        "large_tail" | "wide_tail" => {
                            assert_eq!(costs(0)["useful_bytes"].as_u64(), 65536);
                            assert_eq!(costs(0)["data_requests"].as_u64(), 2);
                        }
                        "retry_data" => assert_eq!(costs(0)["retries"].as_u64(), 1),
                        "missing_data" | "corrupt_data" | "wide_corrupt_data" => {
                            assert!(!phases[0].obj()["verified"].as_bool());
                            assert_eq!(costs(0)["useful_bytes"].as_u64(), 0);
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

#[test]
#[ignore = "opt-in FSX-13b composition and 256 MiB capacity boundary"]
fn filesystem_combined_pairs_only_representable_public_trees_and_checks_faults() {
    let run = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-experiment",
        &["--case=combined"],
    ));
    let local = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-corpus",
        &["--case=combined"],
    ));
    let report = run.obj();
    assert_eq!(report["workload"], local.obj()["workload"]);
    assert_eq!(report["fixture_sha256"], local.obj()["fixture_sha256"]);
    assert!(report["duplicate_seed_trace_check"].as_bool());
    let requests = report["workload"].obj()["requests"].arr();
    let controls = local.obj()["combined"].obj()["layouts"].arr();
    assert_eq!(controls.len(), 2);
    assert_eq!(report["layouts"].arr().len(), 2);
    for (index, layout) in report["layouts"].arr().iter().enumerate() {
        let layout = layout.obj();
        let control = layout["control"].obj();
        assert_eq!(layout["control"], controls[index]);
        let flat = index == 0;
        assert!(control["eligible"].as_bool());
        assert!(control["history_independent"].as_bool());
        let checkpoints: BTreeMap<_, _> = control["checkpoints"]
            .arr()
            .iter()
            .map(|c| (c.obj()["id"].as_str(), c.obj()))
            .collect();
        for id in ["names-257", "parts-257"] {
            let c = checkpoints[id];
            if flat {
                assert_eq!(c["status"].as_str(), "unsupported");
                assert_eq!(c["required"].as_u64(), 257);
                assert!(!c.contains_key("root_cid"));
            } else {
                assert_eq!(c["status"].as_str(), "verified");
            }
        }
        for id in ["restore_16383", "undo-insert", "undo-rename", "undo-name"] {
            assert_eq!(
                checkpoints[id]["root_cid"],
                checkpoints["original"]["root_cid"]
            );
        }
        assert_eq!(
            checkpoints["insert-rename"]["root_cid"],
            checkpoints["rename-insert"]["root_cid"]
        );
        assert_eq!(
            checkpoints["parts-256"]["root_cid"],
            checkpoints["undo-part"]["root_cid"]
        );
        assert_eq!(
            checkpoints["rename"]["delta"].obj()["new_unique_data_bytes"].as_u64(),
            0
        );
        if !flat {
            assert!(checkpoints["insert"]["delta"].obj()["retained_bytes"].as_u64() > 0);
            let reel = checkpoints["parts-257"]["files"]
                .arr()
                .iter()
                .map(TestJson::obj)
                .find(|f| f["path"].as_str() == "shelf/reel.bin")
                .unwrap();
            assert_eq!(reel["part_count"].as_u64(), 257);
            assert_eq!(reel["tail_bytes"].as_u64(), 17);
            assert!(reel["file_levels"].as_u64() >= 3);
        }
        for profile in ["direct", "tor"] {
            let runs = layout["profiles"].obj()[profile].obj()["runs"].arr();
            assert_eq!(runs.len(), 5);
            for (seed, run) in (1000..=1004).zip(runs) {
                assert_eq!(run.obj()["seed"].as_u64(), seed);
                let operations = run.obj()["operations"].arr();
                assert_eq!(operations.len(), requests.len() * 4);
                let mut faults = Vec::new();
                for (request, phases) in requests.iter().zip(operations.as_chunks::<4>().0) {
                    let id = request.obj()["checkpoint"].as_str();
                    if flat && matches!(id, "names-257" | "parts-257") {
                        assert!(
                            phases
                                .iter()
                                .all(|p| p.obj()["outcome"].as_str() == "unsupported"
                                    && p.obj()["observation"].is_null())
                        );
                        continue;
                    }
                    let costs = |i: usize| phases[i].obj()["observation"].obj()["costs"].obj();
                    assert!(phases[1..].iter().all(|p| p.obj()["verified"].as_bool()));
                    assert_eq!(costs(3)["wire_bytes"].as_u64(), 0);
                    let first = phases[0].obj();
                    if !first["verified"].as_bool() {
                        faults.push(first["outcome"].as_str());
                        assert_eq!(costs(0)["useful_bytes"].as_u64(), 0);
                        assert!(first["observation"].obj()["latency_ns"].is_null());
                    }
                    match first["operation"].as_str() {
                        "corrupt_data" => {
                            assert_eq!(costs(0)["corrupt_rejections"].as_u64(), 1);
                            assert!(costs(0)["leaf_payload_bytes"].as_u64() > 0);
                        }
                        "first_listing" if id == "names-256" => {
                            assert_eq!(
                                costs(0)["directory_requests"].as_u64(),
                                if flat { 1 } else { 2 }
                            );
                            assert_eq!(costs(0)["file_metadata_requests"].as_u64(), 0);
                        }
                        "page_16384" => {
                            assert_eq!(costs(0)["data_requests"].as_u64(), u64::from(flat))
                        }
                        "page_16385" => assert_eq!(costs(0)["data_requests"].as_u64(), 1),
                        "cross_boundary_range" | "large_tail" => {
                            assert_eq!(costs(0)["data_requests"].as_u64(), 2);
                            assert_eq!(costs(0)["useful_bytes"].as_u64(), 65536);
                        }
                        _ => {}
                    }
                }
                assert_eq!(faults, ["unavailable", "unavailable", "corrupt_rejected"]);
                assert_eq!(
                    operations.last().unwrap().obj()["operation"].as_str(),
                    "sequential_read"
                );
            }
        }
    }
}

#[test]
#[ignore = "opt-in FSX-08 file indexes, large-file seeks and sequential reads"]
fn filesystem_trees_pair_verified_reads_and_compare_only_representable_flat_inputs() {
    let text = run_report("filesystem-experiment", &["--case=trees", "--seeds=1000"]);
    let result = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = result.obj();
    let local = TestJson::parse_and_assert_canonical_key_order(&run_report(
        "filesystem-corpus",
        &["--case=trees"],
    ));
    assert_eq!(report["workload"], local.obj()["workload"]);
    assert_eq!(
        report["fixture_sha256"].as_str(),
        "cfac2eeb403aeed59f50a9960e87d8156b131e30c7b185466dc249cb6aa902aa"
    );
    let layouts = report["layouts"].arr();
    let controls = local.obj()["file_trees"].obj()["layouts"].arr();
    assert_eq!(layouts.len(), 3);
    assert_eq!(controls.len(), layouts.len());
    let mut data = BTreeMap::new();
    for (layout, control) in layouts.iter().zip(controls) {
        let layout = layout.obj();
        assert_eq!(&layout["control"], control);
        let control = control.obj();
        let flat = control["policy"].as_str().starts_with("public-flat");
        assert!(control["eligible"].as_bool());
        for pair in control["comparisons"].arr() {
            for key in [
                "root_equal",
                "ordered_parts_equal",
                "file_index_levels_equal",
                "file_nodes_equal",
                "directory_nodes_equal",
                "reachable_bytes_equal",
            ] {
                assert!(pair.obj()[key].as_bool());
            }
        }
        let rows = control["checkpoints"].arr();
        let mut unsupported = BTreeSet::new();
        for row in rows.iter().map(TestJson::obj) {
            let id = row["id"].as_str();
            if flat && matches!(id, "grow" | "large") {
                assert_eq!(row["status"].as_str(), "unsupported");
                assert_eq!(
                    row["required"].as_u64(),
                    if id == "grow" { 257 } else { 4112 }
                );
                assert!(!row.contains_key("root_cid"));
                unsupported.insert(id);
            } else {
                assert_eq!(row["status"].as_str(), "verified");
                let digest = row["ordered_parts_sha256"].as_str();
                assert_eq!(*data.entry(id).or_insert(digest), digest);
            }
        }
        assert_eq!(unsupported.len(), if flat { 2 } else { 0 });
        let depth = rows[0].obj()["file_level_widths"].arr().len() as u64;
        for profile in ["direct", "tor"] {
            let p = layout["profiles"].obj()[profile].obj();
            let requests = report["workload"].obj()["requests"].arr();
            let ops = p["runs"].arr()[0].obj()["operations"].arr();
            assert_eq!(ops.len(), 4 * requests.len());
            for (request, visit) in requests.iter().zip(ops.as_chunks::<4>().0) {
                let id = request.obj()["checkpoint"].as_str();
                if unsupported.contains(id) {
                    assert!(visit.iter().all(|row| !row.obj()["eligible"].as_bool()
                        && row.obj()["observation"].is_null()));
                    continue;
                }
                assert!(visit.iter().all(|r| r.obj()["verified"].as_bool()));
                let costs = |phase: usize| visit[phase].obj()["observation"].obj()["costs"].obj();
                assert_eq!(costs(3)["wire_bytes"].as_u64(), 0);
                let operation = visit[0].obj()["operation"].as_str();
                if id == "original" && operation == "first_64_kib" {
                    assert_eq!(costs(0)["metadata_objects"].as_u64(), depth + 2);
                    assert_eq!(costs(0)["object_requests"].as_u64(), depth + 3);
                    assert_eq!(costs(2)["object_requests"].as_u64(), depth + 1);
                }
                if operation == "sequential_read" {
                    assert_eq!(costs(0)["useful_bytes"].as_u64(), 255 * 65536);
                    assert!(costs(0)["useful_bytes_per_second"].as_f64() > 0.0);
                }
                if operation == "large_tail" {
                    assert_eq!(costs(0)["useful_bytes"].as_u64(), 65536);
                    assert!(costs(0)["object_requests"].as_u64() <= 7);
                }
            }
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn fsx19_dry_run_enforces_preflight_and_reports_pins() {
    use std::os::unix::fs::PermissionsExt;

    let work = TempTestDir::new("fsx19-dry-run");
    let shared = work.path("shared");
    fs::create_dir(&shared).unwrap();
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o755)).unwrap();

    let base_args = [
        "filesystem-benchmark",
        "--case",
        "combined",
        "--layout",
        "adaptive",
        "--hardware",
        "ci-test",
        "--rustc",
        "ci-test",
        "--repeats",
        "5",
    ];

    // Non-private TMPDIR must be refused before any fixture work.
    let bad_tmp = Command::new(BIN_PATH)
        .current_dir(repo_root())
        .env("TMPDIR", &shared)
        .args(base_args)
        .args(["--fsx-19", "dry-run"])
        .output()
        .unwrap();
    assert!(!bad_tmp.status.success());
    let bad_tmp_err = String::from_utf8_lossy(&bad_tmp.stderr);
    #[cfg(any(
        target_os = "linux",
        all(target_os = "macos", feature = "macos-cold-io")
    ))]
    assert!(
        bad_tmp_err.contains("private local TMPDIR"),
        "unexpected stderr: {bad_tmp_err}"
    );
    #[cfg(all(target_os = "macos", not(feature = "macos-cold-io")))]
    assert!(
        bad_tmp_err.contains("macos-cold-io"),
        "unexpected stderr: {bad_tmp_err}"
    );

    // Dry-run refuses --output.
    let bad_out = Command::new(BIN_PATH)
        .current_dir(repo_root())
        .args(base_args)
        .args(["--fsx-19", "dry-run", "--output", "out.json"])
        .output()
        .unwrap();
    assert!(!bad_out.status.success());

    // Measure mode refuses debug builds.
    if cfg!(debug_assertions) {
        let debug_measure = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(base_args)
            .args(["--fsx-19", "measure"])
            .output()
            .unwrap();
        assert!(!debug_measure.status.success());
        assert!(
            String::from_utf8_lossy(&debug_measure.stderr).contains("release build"),
            "unexpected stderr: {}",
            String::from_utf8_lossy(&debug_measure.stderr)
        );
    }

    // With a private 0700 TMPDIR on a supported platform, dry-run prints pinned preflight JSON.
    #[cfg(any(
        target_os = "linux",
        all(target_os = "macos", feature = "macos-cold-io")
    ))]
    {
        let private = work.path("private");
        fs::create_dir(&private).unwrap();
        fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).unwrap();

        let out = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .env("TMPDIR", &private)
            .args(base_args)
            .args(["--fsx-19", "dry-run"])
            .output()
            .unwrap();
        if out.status.success() {
            let report = TestJson::parse_and_assert_canonical_key_order(
                &String::from_utf8(out.stdout).unwrap(),
            );
            let obj = report.obj();
            assert_eq!(obj["kind"].as_str(), "fsx19_preflight");
            assert!(!obj["hardware_qualification"].as_bool());
            assert_eq!(obj["repeats"].as_u64(), 5);
            assert_eq!(obj["warmups"].as_u64(), 1);
            assert_eq!(
                obj["expected_fixture_sha256"].as_str(),
                "36b367e5c28e3e14988faad8cfece3e0bc78ce87fb5fcebb2f60abbfedabf803"
            );
            assert_eq!(
                obj["fsx18_policy_sha256"].as_str(),
                "12151c1e1d4650956fffc0c697ff3602d275d3c5e37230751d485fc76b908bd1"
            );
            let res = obj["resources"].obj();
            assert_eq!(res["minimum_memory_bytes"].as_u64(), 1024 << 20);
            assert_eq!(res["max_scratch_file_bytes"].as_u64(), 12 << 20);
            assert_eq!(fs::read_dir(&private).unwrap().count(), 0);
        } else {
            // On Linux CI inside a container, TMPDIR may reside on overlayfs/tmpfs rather than
            // block-backed ext4; verify that only that explicit filesystem preflight failed.
            let stderr = String::from_utf8_lossy(&out.stderr);
            #[cfg(target_os = "macos")]
            panic!("macOS APFS dry-run failed unexpectedly: {stderr}");
            #[cfg(target_os = "linux")]
            assert!(
                stderr.contains("expected local block-backed ext4")
                    || stderr.contains("at least 1024 MiB available memory")
                    || stderr.contains("at least 1 GiB free"),
                "unexpected Linux dry-run failure: {stderr}"
            );
        }
    }
}
