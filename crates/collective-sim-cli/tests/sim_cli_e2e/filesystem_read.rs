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

#[test]
fn filesystem_read_replays_and_reports_only_the_verified_path() {
    let temp = TempTestDir::new("filesystem-read");
    let run = |name, args: &[&str]| {
        let output = temp.path(name);
        let result = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .arg("filesystem-read")
            .args(args)
            .arg("--output")
            .arg(&output)
            .output()
            .unwrap();
        assert_compare_succeeded("filesystem-read", &result);
        fs::read_to_string(&output).unwrap()
    };
    let text = run("reads.json", &[]);
    assert_eq!(text, run("replay.json", &["--seeds", "1000..=1004"]));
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
    for flag in ["holdout", "--seeds=42", "--scenario=stage1-opening-speed"] {
        let output = run_cli(&["filesystem-read", flag]);
        assert_eq!(output.status.code(), Some(2), "{flag}");
    }
}
