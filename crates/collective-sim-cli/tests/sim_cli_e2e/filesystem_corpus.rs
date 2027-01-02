use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;

use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::config::sha256_hex;
use super::harness::{BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, run_cli};
use super::json::JsonValue;

type Row = BTreeMap<String, TestJson>;

fn run(args: &[&str]) -> String {
    let temp = TempTestDir::new("filesystem-corpus");
    let path = temp.path("inputs.json");
    let result = Command::new(BIN_PATH)
        .arg("filesystem-corpus")
        .args(args)
        .arg("--output")
        .arg(&path)
        .output()
        .unwrap();
    assert_compare_succeeded("filesystem-corpus", &result);
    fs::read_to_string(path).unwrap()
}

fn pinned(text: &str, fingerprint: &str) -> TestJson {
    let report = TestJson::parse_and_assert_canonical_key_order(text);
    let parsed = JsonValue::parse(text).unwrap();
    let inputs = parsed.as_object().unwrap()["workload"]
        .to_canonical_compact()
        .unwrap();
    assert_eq!(sha256_hex(inputs.as_bytes()), fingerprint);
    assert_eq!(report.obj()["fixture_sha256"].as_str(), fingerprint);
    report
}

fn checkpoint<'a>(block: &'a TestJson, id: &str) -> &'a Row {
    block.obj()["checkpoints"]
        .arr()
        .iter()
        .map(TestJson::obj)
        .find(|row| row["id"].as_str() == id)
        .unwrap()
}

fn equivalent(report: &TestJson, id: &str, original: &str) {
    let inputs = &report.obj()["workload"];
    let control = &report.obj()["control"];
    assert_eq!(checkpoint(inputs, id)["same_as"].as_str(), original);
    let changed = checkpoint(control, id);
    assert_eq!(changed["build"].as_str(), "incremental_matches_fresh");
    for key in ["root_cid", "reachable_sha256"] {
        assert_eq!(changed[key], checkpoint(control, original)[key]);
    }
}

fn check_catalog(report: &TestJson, width: u32) {
    let id = format!("names-{width}");
    let workload = &report.obj()["workload"];
    let requests: Vec<_> = workload.obj()["requests"]
        .arr()
        .iter()
        .map(TestJson::obj)
        .filter(|r| r["checkpoint"].as_str() == id)
        .collect();
    assert_eq!(requests[1]["expected"].as_str(), "absent");
    assert_eq!(requests[2]["expected"].obj()["names"].as_u64(), 32);
    assert_eq!(
        requests[3]["expected"].obj()["names"].as_u64(),
        u64::from(width)
    );
    assert_eq!(
        requests[4]["path"].as_str(),
        format!("item-{:06}", width - 1)
    );
    assert_eq!(
        requests[4]["expected"].obj()["sha256"].as_str(),
        sha256_hex(&(width - 1).to_le_bytes())
    );
    let result = checkpoint(&report.obj()["control"], &id);
    if width <= 256 {
        assert_eq!(result["requests_checked"].as_u64(), requests.len() as u64);
    } else {
        assert_eq!(result["status"].as_str(), "unsupported");
        assert_eq!(result["limit"].as_str(), "directory_entries");
        assert_eq!(result["required"].as_u64(), u64::from(width));
        assert!(!result.contains_key("root_cid"));
        assert!(!result.contains_key("requests_checked"));
    }
}

#[test]
fn quick_replays_the_town_and_preserves_empty_directories_and_wide_catalogs() {
    let text = run(&[]);
    assert_eq!(text, run(&["--case", "quick"]));
    let report = pinned(
        &text,
        "870cfc274b5eec470757409ddf9aa73c225da802551208629ab8c0d6497f075a",
    );
    let town = checkpoint(&report.obj()["control"], "town-history-v1");
    assert_eq!(town["objects"].as_u64(), 7);
    assert_eq!(
        town["root_cid"].as_str(),
        "818120339cbc7fc5153fdf0107bcc7ed6109e9389b74952117c8614b721ec829854142"
    );
    equivalent(&report, "note-undone", "shelf");
    equivalent(&report, "renamed", "ordered");
    equivalent(&report, "restored", "ordered");
    let inputs = &report.obj()["workload"];
    let removed = checkpoint(inputs, "without-empty");
    assert!(removed["same_as"].is_null());
    assert_ne!(
        removed["logical_sha256"],
        checkpoint(inputs, "ordered")["logical_sha256"]
    );
    for width in [255, 256, 257] {
        check_catalog(&report, width);
    }
}

#[test]
fn corpus_rejects_unpinned_inputs() {
    for args in [
        &["filesystem-corpus", "--case=holdout"][..],
        &["filesystem-corpus", "--case=quick", "--case=million"],
        &["filesystem-corpus", "--seeds=1000"],
        &["filesystem-corpus", "--case=million", "--memberships=8"],
        &["filesystem-corpus", "--memberships=1000001"],
        &["filesystem-corpus", "--max-generated=2"],
        &["filesystem-experiment", "--memberships=9"],
    ] {
        assert_eq!(run_cli(args).status.code(), Some(2));
    }
}

#[test]
fn membership_control_regenerates_across_processes_and_binds_both_hashes() {
    let text = run(&["--memberships", "8"]);
    assert_eq!(text, run(&["--memberships=8"]));
    let report = pinned(
        &text,
        "5793dcce2546cb3ea4e035a507fa91c50e36f3a65a0d7d64ca1ba7967f011a5e",
    );
    let setup = report.obj()["setup"].obj();
    assert_eq!(setup["synthetic_metadata"].as_u64(), 8);
    assert_eq!(setup["verified_joins"].as_u64(), 0);
    let parsed = JsonValue::parse(&text).unwrap();
    let workload = parsed.as_object().unwrap()["workload"].as_object().unwrap();
    for (field, digest) in [
        ("inputs", "input_sha256"),
        ("operations", "operations_sha256"),
    ] {
        let bytes = workload[field].to_canonical_compact().unwrap();
        assert_eq!(
            workload[digest].as_str().unwrap(),
            sha256_hex(bytes.as_bytes())
        );
    }
    let plan = report.obj()["workload"].obj();
    let phases = plan["operations"].arr();
    let count: usize = phases.iter().map(|p| p.obj()["steps"].arr().len()).sum();
    assert_eq!(plan["operation_count"].as_u64(), count as u64);
    let first = |name| {
        phases
            .iter()
            .map(TestJson::obj)
            .find(|p| p["phase"].as_str() == name)
            .unwrap()["steps"]
            .arr()[0]
            .obj()
    };
    let control = first("control");
    let catalog = first("catalog_with_space");
    assert_eq!(control["binding"], catalog["binding"]);
    assert_eq!(
        control["expected"].obj()["outcome"].as_str(),
        "reader_limit"
    );
    assert!(control["expected"].obj()["peer_requests"].arr().is_empty());
    assert_eq!(
        catalog["expected"].obj()["peer_requests"].arr()[0],
        catalog["binding"].obj()["root_cid"]
    );
}

#[test]
fn membership_stop_never_certifies_a_partial_stress_probe() {
    let temp = TempTestDir::new("membership-stop");
    let path = temp.path("stopped.json");
    let result = run_cli(&[
        "filesystem-corpus",
        "--memberships=1000000",
        "--max-generated=2",
        "--output",
        path.to_str().unwrap(),
    ]);
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stdout.is_empty());
    assert!(String::from_utf8_lossy(&result.stderr).contains("truncated at 2/1000000"));
    let report = TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(path).unwrap());
    let setup = report.obj()["setup"].obj();
    assert_eq!(setup["status"].as_str(), "truncated");
    assert_eq!(setup["stop_reason"].as_str(), "max_generated");
    assert_eq!(setup["requested"].as_u64(), 1_000_000);
    assert_eq!(setup["synthetic_metadata"].as_u64(), 2);
    assert_eq!(setup["verified_joins"].as_u64(), 0);
    assert!(report.obj()["workload"].is_null() && report.obj()["fixture_sha256"].is_null());
}

fn comparison<'a>(profile: &'a Row, left: &str, right: &str) -> &'a Row {
    profile["comparisons"]
        .arr()
        .iter()
        .map(TestJson::obj)
        .find(|row| row["left_history"].as_str() == left && row["right_history"].as_str() == right)
        .unwrap_or_else(|| panic!("missing {left} vs {right}"))
}

#[test]
fn personal_web_reopens_old_citations_and_checks_every_edited_tree() {
    let report = pinned(
        &run(&["--case=personal-web-tiny"]),
        "265d26b70b0ae29f067bf8dd18658272b2e8b73dced346a7de0a144f29f83f80",
    );
    let inputs = &report.obj()["workload"];
    let control = &report.obj()["control"];
    assert!(control.obj()["history_independent"].as_bool());
    for input in inputs.obj()["checkpoints"].arr() {
        let row = input.obj();
        let id = row["id"].as_str();
        let fresh = format!("fresh:{id}");
        let mut histories = vec![fresh.as_str()];
        if !row["same_as"].is_null() {
            histories.push(row["same_as"].as_str());
        }
        for history in histories {
            let check = comparison(control.obj(), history, id);
            assert!(check["root_equal"].as_bool() && check["reachable_bytes_equal"].as_bool());
        }
    }
    for (id, old) in [
        ("undo-correction", "blog"),
        ("correct-last", "prepend"),
        ("undo-rename", "album"),
    ] {
        assert_eq!(checkpoint(inputs, id)["same_as"].as_str(), old);
    }
    let rename = checkpoint(control, "rename")["delta"].obj();
    assert!(rename["new_directory_bytes"].as_u64() > 0);
    assert_eq!(rename["new_object_bytes"], rename["new_directory_bytes"]);
    let requests = inputs.obj()["requests"].arr();
    let answer = |id, kind| {
        &requests
            .iter()
            .map(TestJson::obj)
            .find(|r| r["checkpoint"].as_str() == id && r["operation"].as_str() == kind)
            .unwrap()["expected"]
    };
    assert_ne!(
        answer("blog", "blog_post"),
        answer("correction", "blog_post")
    );
    assert_eq!(
        answer("blog", "blog_index"),
        answer("prepend", "blog_index")
    );
    let window = answer("album", "first_listing");
    assert_eq!(window.obj()["names"].as_u64(), 32);
    assert_ne!(window, answer("rename", "first_listing"));
    assert_eq!(window, answer("undo-rename", "first_listing"));
    assert_eq!(
        answer("album", "photo_read"),
        answer("rename", "photo_read")
    );
    for (request, id, kind) in [
        (&requests[requests.len() - 2], "blog", "blog_post"),
        (requests.last().unwrap(), "album", "photo_read"),
    ] {
        assert_eq!(request.obj()["checkpoint"].as_str(), id);
        assert_eq!(&request.obj()["expected"], answer(id, kind));
    }
}

#[test]
fn history_gate_distinguishes_valid_reads_from_identical_editions() {
    let report = pinned(
        &run(&["--case", "history"]),
        "fd7bd9aa6ed1453a937ea98392c34024ba90779fb1199c55f1f10e9420d2ccdc",
    );
    let gate = report.obj()["history_independence"].obj();
    for check in ["safety_passed", "replay_passed", "expectations_met"] {
        assert!(gate[check].as_bool());
    }
    let profiles: BTreeMap<_, _> = gate["profiles"]
        .arr()
        .iter()
        .map(TestJson::obj)
        .map(|p| (p["profile"].as_str(), p))
        .collect();
    for name in [
        "public-flat-v0-fixed-1mib-v1",
        "public-pages3-fixed-768kib-v1",
    ] {
        let good = profiles[name];
        assert!(good["eligible"].as_bool() && good["history_independent"].as_bool());
        for row in good["comparisons"].arr().iter().map(TestJson::obj) {
            assert_eq!(row["left_root"], row["right_root"]);
            assert!(row["ordered_parts_equal"].as_bool());
            assert!(row["file_nodes_equal"].as_bool());
            assert!(row["directory_nodes_equal"].as_bool());
            assert!(row["reachable_bytes_equal"].as_bool());
            assert!(row["first_difference"].is_null());
        }
        for (left, right) in [
            ("fresh:shelf", "permuted:shelf"),
            ("fresh:split", "batched:split"),
            ("import:shelf", "edit:merged"),
            ("edit:split", "edit:renamed"),
            ("import:original", "edit:undone"),
            ("edit:grown", "edit:overwritten"),
        ] {
            comparison(good, left, right);
        }
    }
    let grow = profiles["public-pages3-grow-part-768kib-v1"];
    let split = profiles["public-pages3-local-split-768kib-v1"];
    for bad in [grow, split] {
        assert!(bad["negative_control"].as_bool());
        assert!(!bad["eligible"].as_bool() && !bad["history_independent"].as_bool());
        assert_eq!(bad["requests_checked"].as_u64(), 152);
    }
    let cuts = comparison(grow, "fresh:grown", "edit:grown");
    assert_ne!(cuts["left_root"], cuts["right_root"]);
    assert!(!cuts["ordered_parts_equal"].as_bool());
    assert!(!cuts["reachable_bytes_equal"].as_bool());
    let diff = cuts["first_difference"].obj();
    assert_eq!(diff["path"].as_str(), "scan.bin");
    assert_eq!(diff["node"].as_str(), "part[0]");
    let lengths = |key: &str| {
        diff[key]
            .arr()
            .iter()
            .map(|p| p.obj()["length"].as_u64())
            .collect::<Vec<_>>()
    };
    assert_eq!(lengths("left"), [768 << 10, 612 << 10]);
    assert_eq!(lengths("right"), [868 << 10, 512 << 10]);
    let pages = comparison(split, "fresh:split", "edit:split");
    assert_ne!(pages["left_root"], pages["right_root"]);
    assert!(pages["ordered_parts_equal"].as_bool() && pages["file_nodes_equal"].as_bool());
    assert!(!pages["directory_nodes_equal"].as_bool());
    assert!(!pages["reachable_bytes_equal"].as_bool());
    assert_eq!(
        pages["first_difference"].obj()["node"].as_str(),
        "directory_page[0]"
    );
}

#[test]
#[ignore = "opt-in FSX-04 full edit sequence at four initial fills"]
fn fill_pairs_measure_real_edits_and_charge_publication_separately() {
    let report = pinned(
        &run(&["--case=fill"]),
        "ffe7f0156ce09f74c21d42f35691780eeac0b9d60d3390f2436b536203c3ec90",
    );
    let experiment = report.obj()["fill_factors"].obj();
    assert!(experiment["expectations_met"].as_bool());
    let profiles = experiment["profiles"].arr();
    assert_eq!(profiles.len(), 8);
    let mib = 1_u64 << 20;
    for (fill, stride) in [(50, 524_288), (75, 786_432), (90, 943_718), (100, mib)] {
        for local in [false, true] {
            let profile = profiles
                .iter()
                .find(|p| {
                    p.obj()["initial_fill_percent"].as_u64() == fill
                        && (p.obj()["part_update"].as_str() == "local") == local
                })
                .unwrap();
            let policy = profile.obj();
            assert_eq!(policy["control"].as_bool(), !local && fill == 100);
            assert_eq!(policy["part_target_bytes"].as_u64(), stride);
            assert!(policy["eligible"].as_bool() && policy["history_independent"].as_bool());
            for (left, right) in [
                ("fresh:grown", "published:grown"),
                ("grown", "published:overwritten"),
                ("original", "published:undo"),
                ("insert", "published:delete"),
                ("overwrite", "published:overwrite-via-insert"),
            ] {
                let pair = comparison(policy, left, right);
                assert_eq!(pair["left_root"], pair["right_root"]);
                assert!(pair["reachable_bytes_equal"].as_bool());
            }
            let limit = checkpoint(profile, "parts-257");
            assert_eq!(limit["status"].as_str(), "unsupported");
            assert_eq!(limit["required"].as_u64(), (257 * mib).div_ceil(stride));
            assert!(!limit.contains_key("published"));

            let row = |id| checkpoint(profile, id);
            let original = row("original")["published"].obj();
            let parts = original["parts"].arr();
            let count = (8 * mib).div_ceil(stride);
            assert_eq!(parts.len() as u64, count);
            let overwrite = row("overwrite")["published"].obj()["delta"].obj();
            assert_eq!(overwrite["retained_cids"].as_u64(), count - 1);
            assert_eq!(overwrite["retained_bytes"].as_u64(), 8 * mib - stride);
            assert_eq!(overwrite["new_unique_data_bytes"].as_u64(), stride + 31);
            for id in ["prepend", "insert"] {
                let published = row(id)["published"].obj();
                assert_eq!(published["delta"].obj()["retained_bytes"].as_u64(), 0);
                assert_eq!(
                    published["work"].obj()["bytes_scanned"].as_u64(),
                    8 * mib + 64
                );
            }
            if !local {
                assert!(row("insert")["draft"].is_null());
                continue;
            }
            let raw = policy["direct_draft_control"].obj();
            assert!(!raw["eligible"].as_bool() && !raw["history_independent"].as_bool());
            let prepend = row("prepend")["draft"].obj();
            assert_eq!(&prepend["parts"].arr()[1..], parts);
            assert_eq!(prepend["part_bytes"].obj()["min"].as_u64(), 64);
            assert_eq!(prepend["delta"].obj()["new_unique_data_bytes"].as_u64(), 93);
            assert_eq!(prepend["work"].obj()["prior_bytes_decoded"].as_u64(), 0);
            let insert = row("insert")["draft"].obj();
            let cut = if fill == 100 { 2 } else { 1 };
            assert_eq!(&insert["parts"].arr()[cut..], &parts[1..]);
            assert_eq!(insert["work"].obj()["bytes_scanned"].as_u64(), stride + 64);
            assert_eq!(
                insert["delta"].obj()["retained_bytes"].as_u64(),
                8 * mib - stride
            );
            let total = row("insert")["total_work"].obj();
            assert_eq!(total["bytes_scanned"].as_u64(), 8 * mib + stride + 128);
            assert_eq!(total["ancestors_touched"].as_u64(), 4);
            assert_eq!(row("undo")["draft"].obj()["parts"], original["parts"]);
            if fill == 75 {
                let grown = comparison(raw, "fresh:grown", "draft:grown");
                assert!(
                    !grown["root_equal"].as_bool() && !grown["reachable_bytes_equal"].as_bool()
                );
                let draft = row("grown")["draft"].obj();
                assert_eq!(draft["parts"].arr()[0].obj()["length"].as_u64(), 868 * 1024);
                assert_eq!(draft["delta"].obj()["retained_bytes"].as_u64(), 512 * 1024);
            }
        }
    }
}

#[test]
#[ignore = "opt-in FSX-05 paired file chunking and history trials"]
fn chunks_compare_matched_bounds_and_positional_suffix_reuse() {
    let text = run(&["--case=chunks"]);
    assert_eq!(text, run(&["--case", "chunks"]));
    let report = pinned(
        &text,
        "5c93e258dd062c34445732ce8c790624633ab1b0dd5d848a8912d873a991c255",
    );
    let experiment = report.obj()["chunking"].obj();
    assert!(experiment["expectations_met"].as_bool());
    let profiles = experiment["profiles"].arr();
    assert_eq!(profiles.len(), 3);
    let size = 8_u64 << 20;
    for (name, count, first_cut) in [
        ("fixed", 32, 262_144),
        ("fastcdc-gear", 30, 81_521),
        ("rabin64", 29, 187_080),
    ] {
        let profile = profiles
            .iter()
            .find(|p| p.obj()["algorithm"].as_str() == name)
            .unwrap();
        let policy = profile.obj();
        assert!(policy["eligible"].as_bool() && policy["history_independent"].as_bool());
        assert_eq!(policy["min_bytes"].as_u64(), 65_536);
        assert_eq!(policy["target_bytes"].as_u64(), 262_144);
        assert_eq!(policy["max_bytes"].as_u64(), 1 << 20);
        let row = |id| checkpoint(profile, id);
        let original = row("original");
        assert_eq!(original["part_count"].as_u64(), count);
        assert_eq!(
            original["mean_part_bytes"].as_f64(),
            size as f64 / count as f64
        );
        assert_eq!(
            original["parts"].arr()[0].obj()["length"].as_u64(),
            first_cut
        );
        for (left, right) in [
            ("fresh:repeat", "repeat"),
            ("original", "undo"),
            ("original", "middle-undo"),
            ("original", "end-undo"),
            ("overwrite", "overwrite-via-insert"),
        ] {
            let pair = comparison(policy, left, right);
            assert_eq!(pair["left_root"], pair["right_root"]);
            assert!(pair["reachable_bytes_equal"].as_bool());
        }
        let insert = row("insert");
        assert_eq!(insert["bytes_scanned"].as_u64(), size + 64);
        assert_eq!(insert["new_unique_metadata_objects"].as_u64(), 2);
        let suffix = insert["suffix"].obj();
        let delta = insert["delta"].obj();
        assert_eq!(suffix["unchanged_bytes"].as_u64(), size - 64);
        if name == "fixed" {
            assert!(suffix["bytes_until_resync"].is_null());
            assert_eq!(insert["new_unique_data_objects"].as_u64(), count + 1);
            assert_eq!(delta["retained_bytes"].as_u64(), 0);
        } else {
            assert_eq!(suffix["bytes_until_resync"].as_u64(), first_cut - 64);
            assert_eq!(suffix["reused_bytes"].as_u64(), size - first_cut);
            assert_eq!(suffix["reused_parts"].as_u64(), count - 1);
            assert_eq!(insert["new_unique_data_objects"].as_u64(), 1);
            assert_eq!(delta["new_unique_data_bytes"].as_u64(), first_cut + 64 + 31);
            assert_eq!(row("constant")["forced_cuts"].as_u64(), 2);
        }
        assert_eq!(row("end")["suffix"].obj()["status"].as_str(), "no_resync");
        assert_eq!(
            row("append")["suffix"].obj()["status"].as_str(),
            "no_suffix"
        );
        let zeros = row("zeroes");
        if name == "rabin64" {
            assert_eq!(zeros["status"].as_str(), "unsupported");
            assert_eq!(zeros["required"].as_u64(), 257);
            assert_eq!(zeros["maximum"].as_u64(), 256);
            assert!(!zeros.contains_key("root_cid"));
        } else {
            assert_eq!(zeros["status"].as_str(), "verified");
        }
    }
}

#[test]
#[ignore = "opt-in FSX-06 incremental publication and long draft histories"]
fn hybrid_checks_every_publication_and_charges_scans_through_eof() {
    let text = run(&["--case=hybrid"]);
    assert_eq!(text, run(&["--case", "hybrid"]));
    let report = pinned(
        &text,
        "2473ab7bd8c57060ef3aef2270a22f92da7dd93850e22eb889db2b75c9086727",
    );
    let experiment = report.obj()["rechunking"].obj();
    assert!(experiment["expectations_met"].as_bool());
    let profiles = experiment["profiles"].arr();
    assert_eq!(profiles.len(), 3);
    let inputs = report.obj()["workload"].obj()["checkpoints"].arr();
    let mib = 1 << 20;
    for profile in profiles {
        let policy = profile.obj();
        assert!(policy["eligible"].as_bool() && policy["history_independent"].as_bool());
        for input in inputs.iter().map(TestJson::obj) {
            let id = input["id"].as_str();
            let mut required = vec![format!("fresh:{id}")];
            if !input["same_as"].is_null() {
                required.push(input["same_as"].as_str().into());
            }
            for left in required {
                let pair = comparison(policy, &left, &format!("published:{id}"));
                for field in [
                    "ordered_parts_equal",
                    "file_nodes_equal",
                    "directory_nodes_equal",
                    "root_equal",
                    "reachable_bytes_equal",
                ] {
                    assert!(pair[field].as_bool());
                }
            }
        }
        for (control, stage) in [("local_control", "local"), ("hybrid_control", "draft")] {
            let control = policy[control].obj();
            assert!(!control["eligible"].as_bool() && !control["history_independent"].as_bool());
            let drift = comparison(control, "periodic", &format!("{stage}:trim-32"));
            assert!(!drift["root_equal"].as_bool() && !drift["reachable_bytes_equal"].as_bool());
        }
        let row = |id| checkpoint(profile, id);
        let last = row("trim-32");
        assert!(last["draft"].obj()["extra_parts_over_fresh"].as_u64() >= 31);
        assert_eq!(
            last["published"].obj()["parts"],
            row("periodic")["published"].obj()["parts"]
        );
        let costs = policy["costs"].obj();
        assert_eq!(costs["reuse_mismatches"].as_u64(), 0);
        let mut scans = 0;
        let mut bytes = 0;
        for edit in policy["checkpoints"]
            .arr()
            .iter()
            .map(TestJson::obj)
            .filter(|r| r.contains_key("draft"))
        {
            let fresh = edit["fresh_work"].obj()["bytes_scanned"].as_u64();
            let published = edit["published"].obj();
            let window = published["window"].obj();
            let scanned = published["work"].obj()["bytes_scanned"].as_u64();
            let draft = edit["draft"].obj()["work"].obj()["bytes_scanned"].as_u64();
            assert_eq!(
                edit["total_work"].obj()["bytes_scanned"].as_u64(),
                scanned + draft
            );
            assert_eq!(window["cutter_bytes"].as_u64(), scanned);
            assert_eq!(
                window["suffix_bytes_skipped"],
                edit["suffix"].obj()["reused_bytes"]
            );
            assert_eq!(
                window["start"].as_u64() + scanned + window["suffix_bytes_skipped"].as_u64(),
                fresh
            );
            if scanned == fresh {
                scans += 1;
                bytes += scanned;
            }
        }
        assert_eq!(costs["full_scans"].as_u64(), scans);
        assert_eq!(costs["full_scan_bytes"].as_u64(), bytes);
        let insert = row("insert");
        let scanned = insert["published"].obj()["work"].obj()["bytes_scanned"].as_u64();
        match policy["algorithm"].as_str() {
            "fixed" => assert_eq!(scanned, 8 * mib + 64),
            "fastcdc-gear" => assert_eq!(scanned, 81_521 + 64),
            "rabin64" => assert_eq!(scanned, 187_080 + 64),
            other => panic!("unexpected algorithm {other}"),
        }
        let shifted = row("constant-insert");
        assert_eq!(shifted["suffix"].obj()["status"].as_str(), "no_resync");
        let published = shifted["published"].obj();
        assert!(published["delta"].obj()["retained_cids"].as_u64() > 0);
        assert_eq!(
            published["work"].obj()["bytes_scanned"].as_u64(),
            2 * mib + 81
        );
        assert_eq!(
            row("append")["suffix"].obj()["status"].as_str(),
            "no_suffix"
        );
        assert_eq!(
            row("whole-part-undo")["published"].obj()["work"].obj()["bytes_scanned"].as_u64(),
            0
        );
    }
}

#[test]
#[ignore = "opt-in FSX-01 edit, file and catalog scaling inputs"]
fn larger_cases_keep_original_ranges_and_do_not_shrink_unsupported_inputs() {
    let edits = pinned(
        &run(&["--case=edits"]),
        "5ead2190d4d62035bbc5bce3f058844c0fa94e9765a767b9b983be72d494685e",
    );
    equivalent(&edits, "overwrite-via-insert", "overwrite");
    equivalent(&edits, "insert-again", "insert");
    equivalent(&edits, "undo", "original");
    equivalent(&edits, "undo-again", "original");
    let inputs = &edits.obj()["workload"];
    let mut bytes = vec![0; 8 << 20];
    ChaCha20Rng::from_seed_u64(inputs.obj()["data_seed"].as_u64()).fill_bytes(&mut bytes);
    let window = 64 << 10;
    assert_eq!(bytes.chunks(window).collect::<BTreeSet<_>>().len(), 128);
    let requests = inputs.obj()["requests"].arr();
    for start in [1 << 20, (1 << 20) - window / 2] {
        let range = requests
            .iter()
            .map(TestJson::obj)
            .find(|r| {
                let TestJson::Obj(op) = &r["op"] else {
                    return false;
                };
                r["checkpoint"].as_str() == "original"
                    && op.get("start") == Some(&TestJson::Uint(start as u128))
            })
            .unwrap();
        assert_eq!(
            range["expected"].obj()["sha256"].as_str(),
            sha256_hex(&bytes[start..start + window])
        );
    }
    let last = requests.last().unwrap().obj();
    assert_eq!(last["checkpoint"].as_str(), "original");
    assert_eq!(
        last["expected"].obj()["sha256"].as_str(),
        sha256_hex(&bytes)
    );

    let parts = pinned(
        &run(&["--case=parts"]),
        "b6c82e46a1dd4e1dfd03a6552d053b3d90ba9d4716542c40512418e947d70239",
    );
    let control = &parts.obj()["control"];
    for id in ["parts-255", "parts-256"] {
        assert_eq!(checkpoint(control, id)["status"].as_str(), "verified");
    }
    let too_long = checkpoint(control, "parts-257");
    assert_eq!(too_long["status"].as_str(), "unsupported");
    assert_eq!(too_long["limit"].as_str(), "file_parts");
    assert_eq!(too_long["required"].as_u64(), 257);
    assert!(!too_long.contains_key("root_cid"));
    let million = pinned(
        &run(&["--case=million"]),
        "161f15094a07d482c551c19f8bf8fad604f25f632708a596d908dd94430d291a",
    );
    check_catalog(&million, 1_000_000);
}
