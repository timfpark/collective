use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;

use collective_fs::draft::directory::Directory;
use collective_fs::draft::file::File;
use collective_fs::draft::snapshot::{Snapshot, SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_host::GetObjectRequest;
use collective_object::FormatPolicy;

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
    for flag in ["--case=parts", "--case=sizes", "--layout=unknown"] {
        assert_eq!(
            run_cli(&["directory-experiment", flag]).status.code(),
            Some(2)
        );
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
