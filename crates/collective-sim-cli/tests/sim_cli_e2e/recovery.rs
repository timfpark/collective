//! Only the locked smoke input is executed. Holdout selectors must fail
//! before loading any of the reserved workloads.

use std::fs;
use std::process::Command;

use super::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, run_cli,
};

#[test]
fn recovery_pairs_replay_without_changing_citations_or_crediting_symbols_as_copies() {
    let temp = TempTestDir::new("recovery");
    let path = temp.path("pair.json");
    let run = |jobs, k, m, tier| {
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args([
                "recovery-experiment",
                "smoke",
                "--seeds",
                "1000",
                "--jobs",
                jobs,
                "--k",
                k,
                "--m",
                m,
                "--hot-replicas",
                "0",
                "--boundary-tier",
                tier,
                "--output",
            ])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("recovery experiment", &output);
        fs::read_to_string(&path).unwrap()
    };
    let text = run("2", "2", "2", "coded");
    assert_eq!(text, run("1", "2", "2", "coded"));
    let doc = TestJson::parse_and_assert_canonical_key_order(&text);
    let recoded = TestJson::parse_and_assert_canonical_key_order(&run("2", "3", "1", "coded"));
    let promoted = TestJson::parse_and_assert_canonical_key_order(&run("2", "2", "2", "full"));
    assert_eq!(doc.obj()["kind"].as_str(), "recovery_experiment");
    for (i, profile) in ["direct", "tor"].into_iter().enumerate() {
        let pair = doc.obj()["pairs"].arr()[i].obj();
        assert_eq!(pair["profile"].as_str(), profile);
        let full = pair["control"].obj();
        let coded = pair["candidate"].obj();
        assert_eq!(full["editions"], coded["editions"]);
        for other in [&recoded, &promoted] {
            let candidate = other.obj()["pairs"].arr()[i].obj()["candidate"].obj();
            assert_eq!(candidate["editions"], full["editions"]);
        }
        let promoted = promoted.obj()["pairs"].arr()[i].obj()["candidate"].obj();
        assert_eq!(
            promoted["recovery"].obj()["final"].obj()["coded_boundary_shards"].as_u64(),
            0
        );
        assert_eq!(full["total_fragment_wire_bytes"].as_u64(), 0);
        assert!(coded["total_fragment_wire_bytes"].as_u64() > 0);
        assert!(coded["total_record_wire_bytes"].as_u64() > 0);
        assert!(coded["sleep_events"].as_u64() > 0);
        assert!(coded["departures"].arr()[0].obj()["departed_original_publisher"].as_bool());
        let audit = coded["recovery"].obj();
        let end = audit["final"].obj();
        assert!(end["coded_boundary_shards"].as_u64() > 0);
        assert!(end["reconstructable_without_available_copy"].as_u64() > 0);
        assert_eq!(end["available_boundary_copies"].as_u64(), 0);
        let repair = audit["repair_window"].obj();
        let delivered =
            repair["restored_object_bytes"].as_u64() + repair["restored_fragment_bytes"].as_u64();
        assert!(repair["rebuilt_fragments"].as_u64() > 0);
        assert_eq!(
            repair["repair_byte_amplification"].as_f64(),
            repair["background_tx_bytes"].as_f64() / delivered as f64
        );
        let storage = coded["recovery_storage"].obj();
        let recoded_storage =
            recoded.obj()["pairs"].arr()[i].obj()["candidate"].obj()["recovery_storage"].obj();
        assert!(storage["source_framing_bytes"].as_u64() > 0);
        // These namespaced frames divide evenly into two symbols, but not three.
        assert_eq!(storage["source_padding_bytes"].as_u64(), 0);
        let padding = recoded_storage["source_padding_bytes"].as_u64();
        assert!(padding > 0);
        assert_eq!(
            recoded_storage["source_bytes"].as_u64(),
            storage["source_bytes"].as_u64() + padding
        );
        assert!(
            storage["fragment_storage_bytes"].as_u64()
                > storage["source_bytes"].as_u64() + storage["parity_bytes"].as_u64()
        );
        let totals = coded["final_storage"].obj();
        assert_eq!(
            totals["durable_bytes"].as_u64(),
            totals["metadata_bytes"].as_u64() + totals["object_bytes"].as_u64()
        );
        assert!(totals["busiest_storage_utilization"].as_f64() <= 1.0);
    }
}

#[test]
fn reject_changed_partitions_invalid_codes_and_holdout_filters() {
    for (tier, option, value) in [
        ("full", "--vary", "implicit"),
        ("smoke", "--target-bytes", "1024"),
        ("full", "--k", "0"),
        ("full", "--m", "254"),
        ("smoke", "--boundary-tier", "force"),
        ("holdout", "--scenario", "select"),
        ("holdout", "--seeds", "90000"),
        ("holdout", "--shape", "deep"),
        ("holdout", "--extra-seeds", "99999"),
    ] {
        let output = run_cli(&[
            "recovery-experiment",
            tier,
            option,
            value,
            "--output",
            "unused",
        ]);
        assert_eq!(output.status.code(), Some(2), "{option}");
    }
}
