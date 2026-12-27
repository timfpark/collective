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
    ] {
        assert_eq!(run_cli(args).status.code(), Some(2));
    }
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
