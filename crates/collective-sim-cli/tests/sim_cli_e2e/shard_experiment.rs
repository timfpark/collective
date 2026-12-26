//! Only smoke inputs are executed here. The separate Holdout command has
//! no scenario, shape or tuning-seed overrides.

use std::fs;
use std::process::Command;

use super::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, run_cli,
};

#[test]
fn single_factor_pairs_replay_and_charge_real_storage_and_traffic() {
    let temp = TempTestDir::new("shard-pairs");
    let output = temp.path("experiment.json");
    let run = |factor, jobs| {
        let result = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args([
                "shard-experiment",
                "smoke",
                "--vary",
                factor,
                "--target-bytes",
                "2048",
                "--seeds",
                "1000",
                "--jobs",
                jobs,
                "--output",
            ])
            .arg(&output)
            .output()
            .unwrap();
        assert_compare_succeeded(factor, &result);
        fs::read_to_string(&output).unwrap()
    };
    let mut controls = None;
    for factor in [
        "implicit",
        "multi-root",
        "content-defined",
        "target=8192",
        "overlap=8192",
        "paged",
        "bloom",
        "prefix",
    ] {
        let text = run(factor, "2");
        if factor == "implicit" {
            assert_eq!(text, run(factor, "1"));
        }
        assert!(!text.contains("objects_pre_sharding"));
        let doc = TestJson::parse_and_assert_canonical_key_order(&text);
        let meta = doc.obj();
        let pairs = meta["pairs"].arr();
        assert_eq!(pairs.len(), 2);
        assert_eq!(
            meta["control"]
                .obj()
                .iter()
                .filter(|(k, v)| meta["candidate"].obj()[*k] != **v)
                .count(),
            1
        );
        let current: Vec<_> = pairs
            .iter()
            .map(|p| {
                p.obj()["control"].obj()["trace_fingerprint"]
                    .as_str()
                    .to_owned()
            })
            .collect();
        assert_eq!(&current, controls.get_or_insert_with(|| current.clone()));
        for (pair, profile) in pairs.iter().zip(["direct", "tor"]) {
            let pair = pair.obj();
            assert_eq!(pair["profile"].as_str(), profile);
            let control = pair["control"].obj();
            let candidate = pair["candidate"].obj();
            for (arm, implicit, hinted) in [
                (control, false, false),
                (
                    candidate,
                    factor == "implicit",
                    matches!(factor, "prefix" | "bloom"),
                ),
            ] {
                let storage = arm["final_storage"].obj();
                let wire = arm["total_metadata_wire"].obj();
                for sample in [storage, wire] {
                    assert!(sample["index_bytes"].as_u64() > 0);
                    assert_eq!(sample["manifest_bytes"].as_u64() == 0, implicit);
                    assert_eq!(sample["hint_bytes"].as_u64() > 0, hinted);
                }
                let metadata = [
                    "descriptor_bytes",
                    "manifest_bytes",
                    "index_bytes",
                    "hint_bytes",
                ];
                let control_cost: u64 = metadata.iter().map(|k| wire[*k].as_u64()).sum();
                assert_eq!(
                    control_cost,
                    arm["total_wire"].obj()["control_bytes"].as_u64()
                );
                let retained: u64 = metadata.iter().map(|k| storage[*k].as_u64()).sum();
                assert_eq!(
                    retained + storage["retention_bytes"].as_u64(),
                    storage["metadata_bytes"].as_u64()
                );
                assert!(arm["verified_reads"].as_u64() > 0);
                assert!(arm["read_object_fetches"].as_u64() > 0);
                assert!(arm["read_metadata_round_trips"].as_u64() > 0);
                assert!(arm["repair_window_wire"].obj()["total_bytes"].as_u64() > 0);
                assert!(arm["sleep_events"].as_u64() > 0);
                assert_eq!(arm["edits"].arr().len(), 2);
                let first = arm["editions"].arr()[0].obj();
                assert_eq!(first["manifest_page_count"].as_u64() == 0, implicit);
                assert_eq!(first["max_manifest_page_bytes"].is_null(), implicit);
                assert_eq!(first["reused_manifest_pages"].as_u64(), 0);
                assert_eq!(
                    first["new_index_and_hint_bytes"].as_u64(),
                    first["index_bytes"].as_u64() + first["hint_bytes"].as_u64()
                );
                for (edit, edition) in arm["edits"].arr().iter().zip(&arm["editions"].arr()[1..]) {
                    let edit = edit.obj();
                    let edition = edition.obj();
                    if !implicit {
                        assert!(
                            edition["reused_manifest_pages"].as_u64()
                                >= edition["reused_shards"].as_u64()
                        );
                    }
                    assert!(
                        edit["bytes_sent_per_edit"].as_u64() >= edit["control_tx_bytes"].as_u64()
                    );
                    assert!(edit["control_tx_bytes"].as_u64() > 0);
                    assert_eq!(
                        edit["shards_changed_per_edit"].as_u64(),
                        edition["shard_count"].as_u64() - edition["reused_shards"].as_u64()
                    );
                }
            }
            if factor == "paged" {
                let updated = candidate["editions"].arr()[1].obj();
                assert!(
                    updated["new_index_and_hint_bytes"].as_u64() < updated["index_bytes"].as_u64()
                );
                assert!(
                    candidate["read_metadata_round_trips"].as_u64()
                        > control["read_metadata_round_trips"].as_u64()
                );
            }
            if matches!(factor, "implicit" | "paged" | "bloom" | "prefix") {
                for (a, b) in control["editions"]
                    .arr()
                    .iter()
                    .zip(candidate["editions"].arr())
                {
                    assert_eq!(a.obj()["shard_set_sha256"], b.obj()["shard_set_sha256"]);
                }
            }
            let edit = control["edits"].arr()[0].obj();
            assert_ne!(
                edit["objects_changed_per_edit"],
                edit["shards_changed_per_edit"]
            );
        }
    }
}

#[test]
fn reject_mixed_controls_and_holdout_tuning_before_opening_inputs() {
    for (tier, option, value) in [
        ("full", "--seeds", "90000"),
        ("full", "--vary", "prefix"),
        ("holdout", "--scenario", "only-one"),
        ("holdout", "--shape", "deep"),
        ("holdout", "--seeds", "90000"),
    ] {
        let result = run_cli(&[
            "shard-experiment",
            tier,
            "--vary",
            "bloom",
            option,
            value,
            "--output",
            "unused",
        ]);
        assert_eq!(result.status.code(), Some(2));
    }
    let unsupported = run_cli(&[
        "shard-experiment",
        "smoke",
        "--vary",
        "erasure",
        "--output",
        "unused",
    ]);
    assert_eq!(unsupported.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&unsupported.stderr).contains("unknown --vary"));
}
