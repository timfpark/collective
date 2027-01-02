//! Stage 2 synthetic generic-DAG end-to-end integration tests covering
//! dual-profile determinism, durability/hosting cost, edit cost and Dimensions
//! 1–4 `compare`, and shared-DAG determinism/validation.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;

use crate::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, direct_profile_json, repo_root,
    run_cli, tor_profile_json,
};

#[test]
fn hosting_experiment_rejects_protected_seeds_and_scale_overrides() {
    for arg in ["--seeds=90000", "--seeds=1000,1000", "--peers=10000"] {
        assert_eq!(run_cli(&["hosting-experiment", arg]).status.code(), Some(2));
    }
}

#[test]
fn personal_web_experiment_rejects_out_of_scope_inputs() {
    for arg in [
        "--seeds=90000",
        "--seeds=1000..=1005",
        "--seeds=1001,1001",
        "--days=90",
        "--profile=direct",
    ] {
        assert_eq!(
            run_cli(&["personal-web-experiment", arg]).status.code(),
            Some(2)
        );
    }
}

#[test]
#[ignore = "explicit HE-11 paired personal web replay outside PR Smoke"]
fn personal_web_experiment_pairs_three_profiles_and_keeps_monthly_bills_unknown() {
    let dir = TempTestDir::new("personal-web");
    let run = |file| {
        let path = dir.path(file);
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["personal-web-experiment", "--seeds=1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("personal web", &output);
        fs::read_to_string(path).unwrap()
    };
    let raw = run("first.json");
    assert!(raw == run("second.json"));
    let report = TestJson::parse_and_assert_canonical_key_order(&raw);
    let root = report.obj();
    assert_eq!(root["schema_version"].as_u64(), 1);
    assert!(root["calibrated_estimates"].arr().is_empty());
    let mut paired = None;
    for name in ["direct", "tor", "dual"] {
        let p = root["profiles"].obj()[name].obj();
        assert!(p["whole_graph_projection"].is_null());
        let unknown = p["monthly_whole_graph"].obj();
        assert_eq!(unknown["status"].as_str(), "unsupported");
        assert!(unknown["reason"].as_str().contains("HE-10"));
        for phase in unknown["phases"].obj().values() {
            assert!(phase.obj()["tx_bytes"].is_null() && phase.obj()["rx_bytes"].is_null());
        }
        let run = p["runs"].arr()[0].obj();
        let schedule = run["paired_schedule_sha256"].as_str();
        assert_eq!(*paired.get_or_insert(schedule), schedule);
        let result = run["result"].obj();
        let reads = result["sampled_reads"].obj();
        let mut bytes = 0;
        for (collection, row) in reads["collections"].obj() {
            let input = root["inputs"].obj()["collections"].obj()[collection].obj();
            let size = input["payload"].obj()["initial_logical_bytes"].as_u64();
            let sample = row.obj()["sample"].obj();
            let positions = sample["sampled_leaf_ordinals"].arr();
            assert_eq!(positions[0].as_u64(), 0);
            assert_eq!(
                (positions[3].as_u64() + 1) * row.obj()["leaf_bytes"].as_u64(),
                size
            );
            assert_eq!(sample["verified_requests"].as_u64(), 4);
            assert!(sample["whole_graph_projection"].is_null());
            bytes += size;
        }
        assert_eq!(bytes, 1_360_100_000_000);
        assert_eq!(reads["aggregate"].obj()["logical_bytes"].as_u64(), bytes);
        for key in ["copies_2", "copies_3"] {
            let policy = result["policies"].obj()[key].obj();
            let small = policy["bounded_device_loss"].obj();
            let wire = small["transport"].obj();
            let tor = wire["tor_circuits_opened"].as_u64() + wire["tor_circuits_reused"].as_u64();
            assert_eq!(tor > 0, name != "direct");
            assert_eq!(tor < wire["requests_succeeded"].as_u64(), name != "tor");
            let exact = small["accounting"].obj();
            for bill in exact["community"].obj()["collections"].obj().values() {
                let service = bill.obj()["service"].obj();
                assert_eq!(service["status"].as_str(), "exact");
                assert!(service["value"].obj()["verified_older"].as_u64() > 0);
                assert!(service["value"].obj()["verified_new"].as_u64() > 0);
            }
            for month in policy["months"].obj().values() {
                assert!(month.obj()["whole_graph_projection"].is_null());
                let ledger = month.obj()["inventory"].obj()["accounting"].obj();
                let mut time = 0;
                for home in ledger["households"].obj().values() {
                    let total = home.obj()["aggregate"].obj();
                    time += total["durable_byte_ns"].as_u128();
                    assert_eq!(
                        total["used_bytes"].as_u64() + home.obj()["spare_bytes"].as_u64(),
                        home.obj()["capacity_bytes"].as_u64()
                    );
                    assert!(total["service"].obj()["value"].is_null());
                }
                assert_eq!(
                    time,
                    ledger["community"].obj()["aggregate"].obj()["durable_byte_ns"].as_u128()
                );
            }
        }
    }
}

#[test]
fn scale_experiment_refuses_unbounded_combinations_and_protected_seeds() {
    let temp = TempTestDir::new("scale-args");
    let dir = temp.path("unused");
    for flag in [
        "--seeds=90000",
        "--seeds=1000..=1005",
        "--peers=10001",
        "--days=91",
    ] {
        let out = run_cli(&["scale-experiment", "--run-dir", dir.to_str().unwrap(), flag]);
        assert_eq!(out.status.code(), Some(2));
    }
    assert!(!dir.exists());
}

#[test]
#[ignore = "explicit HE-10 calibration, large cells and HE-09 control outside PR Smoke"]
fn scale_experiment_matches_he09_and_resumes_only_complete_independent_cells() {
    let temp = TempTestDir::new("scale");
    let dir = temp.path("trial");
    let run = |args: &[&str]| {
        Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["scale-experiment", "--run-dir"])
            .arg(&dir)
            .args(args)
            .output()
            .unwrap()
    };
    assert_compare_succeeded("scale", &run(&["--seeds=1000"]));
    let path = dir.join("report.json");
    let raw = fs::read_to_string(&path).unwrap();
    let report = TestJson::parse_and_assert_canonical_key_order(&raw);
    let control = temp.path("he09.json");
    let out = Command::new(BIN_PATH)
        .current_dir(repo_root())
        .args(["hosting-experiment", "--seeds=1000", "--output"])
        .arg(&control)
        .output()
        .unwrap();
    assert_compare_succeeded("HE-09", &out);
    let he09 =
        TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(control).unwrap());
    for profile in ["direct", "tor"] {
        let p = report.obj()["profiles"].obj()[profile].obj();
        let exact = p["exact_runs"].arr()[0].obj();
        let rows =
            he09.obj()["profiles"].obj()[profile].obj()["runs"].arr()[0].obj()["cells"].obj();
        for (name, value) in exact["he09"].obj() {
            let row = rows[name].obj();
            let costs = value.obj()["measurements"].obj();
            assert_eq!(value.obj()["trace_sha256"], row["trace_fingerprint"]);
            assert_eq!(costs["placement_ns"], row["initial"].obj()["converged_ns"]);
            assert_eq!(
                costs["requests"],
                row["traffic"].obj()["attempt_counts"].obj()["total"]
            );
            assert_eq!(
                costs["mean_durable_bytes"].as_f64(),
                row["costs"].obj()["mean_durable_bytes"].as_f64()
            );
            let total = ["warmup", "measurement"].map(|period| {
                let window = row["traffic"].obj()[period].obj();
                window["tx_bytes"].as_u64() + window["rx_bytes"].as_u64()
            });
            assert_eq!(costs["interface_bytes"].as_u64(), total.iter().sum::<u64>());
        }
        let cal = p["calibration"].obj();
        assert!(cal["promoted_candidate"].is_null());
        let flags = cal["runs"].arr()[0].obj()["divergences"].obj()["retry"].obj();
        assert!(flags["decisions"].as_bool() && flags["failures"].as_bool());
        let reads = exact["sparse_reads"].obj();
        assert_eq!(
            reads["tib_reads"].obj()["verified_payload_bytes"].as_u64(),
            4 << 20
        );
        assert_eq!(
            reads["population_reads"].obj()["verified_requests"].as_u64(),
            9999
        );
        assert_eq!(
            reads["quarter_reads"].obj()["elapsed_ns"].as_u64(),
            90 * 86_400_000_000_000
        );
        for cell in reads.values() {
            assert!(cell.obj()["whole_graph_projection"].is_null());
            assert_eq!(cell.obj()["tx_bytes"], cell.obj()["rx_bytes"]);
        }
    }
    assert_compare_succeeded("check saved scale report", &run(&["--check"]));
    assert!(!run(&["--seeds=1001"]).status.success());
    let cell = dir.join("direct-1000-tib_reads.json");
    fs::remove_file(&cell).unwrap();
    assert!(!run(&[]).status.success());
    fs::remove_file(&path).unwrap();
    fs::write(dir.join(".scale-pending-interrupted.partial"), "{").unwrap();
    let resumed = run(&[]);
    assert_compare_succeeded("resume", &resumed);
    assert_eq!(
        String::from_utf8_lossy(&resumed.stdout)
            .matches("Completed ")
            .count(),
        1
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), raw);
    fs::write(&path, &raw[..raw.len() / 2]).unwrap();
    assert!(!run(&["--check"]).status.success());
    fs::write(&path, raw).unwrap();
    fs::copy(dir.join("tor-1000-tib_reads.json"), &cell).unwrap();
    assert!(!run(&[]).status.success());
}

#[test]
#[ignore = "explicit HE-09 scale sweep outside PR Smoke"]
fn hosting_experiment_reconciles_charges_and_validates_unseen_sizes_on_each_network() {
    let dir = TempTestDir::new("hosting-experiment");
    let path = dir.path("report.json");
    let run = || {
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["hosting-experiment", "--seeds=1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("hosting-experiment", &output);
        fs::read_to_string(&path).unwrap()
    };
    let raw = run();
    assert!(raw == run());
    let json = TestJson::parse_and_assert_canonical_key_order(&raw);
    let report = json.obj();
    for profile in ["direct", "tor"] {
        let p = report["profiles"].obj()[profile].obj();
        let cells = p["runs"].arr()[0].obj()["cells"].obj();
        for (name, plan) in report["plan"].obj() {
            let exact = plan.obj()["status"].as_str() == "exact";
            assert_eq!(cells[name].is_null(), !exact);
            if !exact {
                continue;
            }
            let row = cells[name].obj();
            let storage = row["storage"].obj();
            let billed = storage["measurement"].obj();
            let sum: u128 = [
                "current_content",
                "history_only_content",
                "framing_links_indexes",
                "local_metadata",
                "unreclaimed",
                "unknown",
            ]
            .iter()
            .map(|k| billed[&format!("{k}_byte_ns")].as_u128())
            .sum();
            assert!(billed["local_metadata_byte_ns"].as_u128() > 0);
            assert_eq!(sum, billed["durable_byte_ns"].as_u128());
            assert_eq!(
                sum as f64 / storage["duration_ns"].as_f64(),
                row["costs"].obj()["mean_durable_bytes"].as_f64()
            );
            for period in ["warmup", "measurement"] {
                let window = row["traffic"].obj()[period].obj();
                let total = window["tx_bytes"].as_u64() + window["rx_bytes"].as_u64();
                assert_eq!(
                    total,
                    window["by_cause_bytes"]
                        .obj()
                        .values()
                        .map(TestJson::as_u64)
                        .sum::<u64>()
                );
            }
        }
        let reference = cells["reference"].obj();
        let shared = cells["shared"].obj();
        assert!(shared["initial"].obj()["shared_subtrees"].as_u64() > 0);
        assert!(
            shared["initial"].obj()["physical_objects"].as_u64()
                < reference["initial"].obj()["physical_objects"].as_u64()
        );
        assert_eq!(
            cells["idle"].obj()["costs"].obj()["requested_read_bytes"].as_u64(),
            0
        );
        let retry = cells["retry"].obj();
        let extra = retry["traffic"].obj()["measurement"].obj()["retry_bytes"].as_u64();
        assert!(extra > 0);
        assert_eq!(
            retry["costs"].obj()["requested_read_bytes"].as_u64(),
            cells["timeout"].obj()["costs"].obj()["requested_read_bytes"].as_u64() + extra
        );
        assert!(cells["shared_retired"].obj()["retirement"].obj()["reclaimed_bytes"].as_u64() > 0);
        for analysis in p["analysis"].obj().values() {
            assert!(analysis.obj()["validation_passed"].as_bool());
        }
    }
}

#[test]
fn storage_experiment_reconciles_hosts_and_both_profiles_with_the_ordinary_scorecard() {
    let dir = TempTestDir::new("storage-experiment");
    let run = |args: &[&str]| {
        let path = dir.path("report.json");
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(args)
            .args(["--seeds=1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded(args[0], &output);
        TestJson::parse_and_assert_canonical_key_order(&fs::read_to_string(path).unwrap())
    };
    let experiment = run(&["storage-experiment"]);
    let report = experiment.obj();
    let scenario = report["scenario"].as_str();
    let scorecard = run(&["smoke", "--scenario", scenario]);
    let provenance = scorecard.obj()["provenance"].obj();
    assert_eq!(
        report["scenario_manifest_sha256"],
        provenance["scenario_manifests_sha256"].obj()[scenario]
    );
    assert_eq!(report["runs"].arr().len(), 2);
    let components = [
        "current_content_byte_ns",
        "history_only_content_byte_ns",
        "framing_links_indexes_byte_ns",
        "local_metadata_byte_ns",
        "unreclaimed_byte_ns",
        "unknown_byte_ns",
    ];
    for (run, profile) in report["runs"].arr().iter().zip(["direct", "tor"]) {
        let run = run.obj();
        assert_eq!(run["profile"].as_str(), profile);
        assert_eq!(
            run["link_profile_sha256"],
            provenance["link_profiles_sha256"].obj()[profile]
        );
        let control = scorecard.obj()["scenarios"].obj()[scenario].obj()[profile].obj();
        assert_eq!(
            run["trace_fingerprint"],
            control["trace_fingerprints"].obj()["1000"]
        );
        for period in ["warmup", "measurement"] {
            let window = run[period].obj();
            let aggregate = window["aggregate"].obj();
            let hosts = window["per_host"].obj();
            for host in hosts.values() {
                let sum: u128 = components.iter().map(|&k| host.obj()[k].as_u128()).sum();
                assert_eq!(sum, host.obj()["durable_byte_ns"].as_u128());
            }
            for key in components.into_iter().chain(["durable_byte_ns"]) {
                let sum: u128 = hosts.values().map(|h| h.obj()[key].as_u128()).sum();
                assert_eq!(sum, aggregate[key].as_u128());
            }
        }
        let metric = control["dimensions"].obj()["hosting_cost"].obj()["metrics"].obj()
            ["storage_gb_per_useful_gb"].obj();
        let pair = metric["per_seed_byte_ns"].arr()[0].arr();
        let measured = run["measurement"].obj();
        assert_eq!(measured["aggregate"].obj()["durable_byte_ns"], pair[0]);
        assert_eq!(measured["u_corpus_byte_ns"], pair[1]);
        assert_eq!(run["storage_gb_per_useful_gb"], metric["median"]);
    }
    assert_eq!(
        run_cli(&["storage-experiment", "--seeds=90000"])
            .status
            .code(),
        Some(2)
    );
}

#[test]
fn replica_experiment_replays_the_control_and_reconciles_sparse_holder_changes() {
    let dir = TempTestDir::new("replica-experiment");
    let run = |diagnostics| {
        let path = dir.path("report.json");
        let mut command = Command::new(BIN_PATH);
        command
            .current_dir(repo_root())
            .args(["replica-experiment", "--seeds=1000"]);
        if diagnostics {
            command.arg("--diagnostics");
        }
        let output = command.arg("--output").arg(&path).output().unwrap();
        assert_compare_succeeded("replica control parity", &output);
        fs::read_to_string(path).unwrap()
    };
    let plain = run(false);
    assert!(!plain.contains("\"cid\"") && !plain.contains("\"host\""));
    let plain = TestJson::parse_and_assert_canonical_key_order(&plain);
    let raw = run(true);
    assert_eq!(raw, run(true));
    let report = TestJson::parse_and_assert_canonical_key_order(&raw);
    assert!(report.obj()["observation_parity"].as_bool());
    let runs = report.obj()["runs"].arr();
    assert_eq!(runs.len(), 2);
    for (i, run) in runs.iter().enumerate() {
        let run = run.obj();
        let summary = plain.obj()["runs"].arr()[i].obj();
        assert!(!summary.contains_key("diagnostics"));
        for (field, value) in summary {
            assert_eq!(value, &run[field]);
        }
        assert!(run["host_local_estimate"].is_null() && run["in_flight_reservations"].is_null());
        let window = run["measurement"].obj();
        let actual = window["actual"].obj();
        let start = window["start_ns"].as_u64();
        let end = window["end_ns"].as_u64();
        let audit = run["diagnostics"].obj();
        assert!(!audit["verified_gets"].arr().is_empty());
        assert!(
            run["timeline"]
                .arr()
                .iter()
                .any(|s| s.obj()["recent_verified_peer_cids"].as_u64() > 0)
        );

        // Independently bill each host/CID residence, including copies that
        // crossed warmup. Smoke assigns exactly one disk per host.
        let sizes: BTreeMap<_, _> = audit["requirements"]
            .arr()
            .iter()
            .map(|r| {
                let row = r.obj();
                (row["cid"].as_str(), row["raw_bytes"].as_u128())
            })
            .collect();
        let mut held = BTreeMap::new();
        let mut billed = 0;
        for change in audit["holder_changes"].arr() {
            let row = change.obj();
            let cid = row["cid"].as_str();
            let key = (row["host"].as_u64(), cid);
            let at = row["at_ns"].as_u64().max(start);
            if let Some(from) = held.remove(&key) {
                billed += sizes[cid] * u128::from(at - from);
            }
            if row["held"].as_bool() {
                held.insert(key, at);
            }
        }
        for ((_, cid), from) in held {
            billed += sizes[cid] * u128::from(end - from);
        }
        assert_eq!(
            billed + actual["deficit_byte_ns"].as_u128(),
            report.obj()["configured_k"].as_u128() * window["required_byte_ns"].as_u128()
                + actual["surplus_byte_ns"].as_u128()
        );
    }
}

#[test]
fn repair_experiment_joins_the_same_attempts_and_durable_windows_as_the_standalone_reports() {
    let dir = TempTestDir::new("repair-experiment");
    let run = |command: &str| {
        let path = dir.path("report.json");
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args([command, "--seeds=1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded(command, &output);
        fs::read_to_string(path).unwrap()
    };
    let raw = run("repair-experiment");
    assert!(raw == run("repair-experiment"));
    assert!(!raw.contains("oak-central") && !raw.contains("\"cid\""));
    let repair = TestJson::parse_and_assert_canonical_key_order(&raw);
    let upstream = [
        "traffic-experiment",
        "replica-experiment",
        "storage-experiment",
    ]
    .map(|name| TestJson::parse_and_assert_canonical_key_order(&run(name)));
    let report = repair.obj();
    assert_eq!(report["runs"].arr().len(), 2);
    for (index, run) in report["runs"].arr().iter().enumerate() {
        let run = run.obj();
        let [traffic, replicas, storage] = upstream.each_ref().map(|source| {
            assert_eq!(
                report["scenario_manifest_sha256"],
                source.obj()["scenario_manifest_sha256"]
            );
            let matched = source.obj()["runs"].arr()[index].obj();
            for key in ["profile", "seed", "link_profile_sha256"] {
                assert_eq!(run[key], matched[key]);
            }
            let trace = matched.get("control").map_or(matched, TestJson::obj);
            assert_eq!(run["trace_fingerprint"], trace["trace_fingerprint"]);
            matched
        });
        let traffic = traffic["traffic"].obj();
        let repair = run["repair"].obj();
        for period in ["warmup", "measurement"] {
            let window = repair[period].obj();
            for field in ["surplus_byte_ns", "deficit_byte_ns"] {
                assert_eq!(window[field], replicas[period].obj()["actual"].obj()[field]);
            }
            assert_eq!(
                window["durable_byte_ns"],
                storage[period].obj()["aggregate"].obj()["durable_byte_ns"]
            );
            for plane in ["payload", "control"] {
                let key = format!("{plane}_bytes");
                assert_eq!(
                    window["wire"].obj()[&key],
                    traffic[period].obj()["by_plane"].obj()[plane].obj()["honest_interface_bytes"]
                );
                assert_eq!(
                    window["wire"].obj()[&key].as_u64(),
                    window["pull_wire"].obj()[&key].as_u64()
                        + window["other_wire"].obj()[&key].as_u64()
                );
            }
        }
        let attempts = traffic["attempts"].arr();
        let mut bytes = vec![0u64; attempts.len()];
        for interval in traffic["intervals"].arr() {
            for charge in interval.obj()["charges"].arr() {
                let row = charge.arr();
                bytes[row[0].as_u64() as usize] +=
                    row[1..].iter().map(TestJson::as_u64).sum::<u64>();
            }
        }
        let mut linked = std::collections::BTreeSet::new();
        let pulls = repair["pulls"].arr();
        assert!(!pulls.is_empty());
        for pull in pulls {
            let pull = pull.obj();
            for (plane, calls) in [
                ("payload", pull["transfers"].arr()),
                ("control", pull["observation"].obj()["probes"].arr()),
            ] {
                let mut charged = 0;
                for call in calls {
                    let call = call.arr();
                    let id = call[0].as_u64() as usize;
                    assert!(linked.insert(id));
                    let original = attempts[id].arr();
                    assert_eq!(original[2], pull["host"]);
                    assert_eq!(original[7].as_str(), plane);
                    assert_eq!(original[13], call[4]);
                    assert_eq!(original[14..16], call[2..4]);
                    charged += bytes[id];
                }
                assert_eq!(
                    pull["wire"].obj()[&format!("{plane}_bytes")].as_u64(),
                    charged
                );
            }
        }
    }
    assert_eq!(
        run_cli(&["repair-experiment", "--seeds=90000"])
            .status
            .code(),
        Some(2)
    );
}

#[test]
fn fairness_experiment_joins_measured_sender_totals_and_preserves_departed_hosts() {
    let dir = TempTestDir::new("fairness-experiment");
    let run = |cmd: &str| {
        let path = dir.path("report.json");
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args([cmd, "--seeds=1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded(cmd, &output);
        let text = fs::read_to_string(path).unwrap();
        assert!(!text.contains("oak-central") && !text.contains("cedar-uni"));
        TestJson::parse_and_assert_canonical_key_order(&text)
    };
    let load = run("fairness-experiment");
    let traffic = run("traffic-experiment");
    let report = load.obj();
    assert_eq!(
        report["scenario_manifest_sha256"],
        traffic.obj()["scenario_manifest_sha256"]
    );
    assert!(report["observation_parity"].as_bool());
    assert_eq!(report["runs"].arr().len(), 2);
    for (i, profile) in ["direct", "tor"].iter().enumerate() {
        let measured = report["runs"].arr()[i].obj();
        let charges = traffic.obj()["runs"].arr()[i].obj();
        for key in [
            "seed",
            "link_profile_sha256",
            "trace_fingerprint",
            "trace_events",
        ] {
            assert_eq!(measured[key], charges[key]);
        }
        let window = measured["measurement"].obj();
        let traffic = charges["traffic"].obj();
        assert_eq!(measured["profile"].as_str(), *profile);
        for key in ["t_warm_ns", "t_end_ns"] {
            assert_eq!(window[key], traffic[key]);
        }
        assert_eq!(
            window["sender_only_bytes"],
            traffic["measurement"].obj()["total"].obj()["sender_only_bytes"]
        );
        let hosts = window["per_host"].arr();
        assert_eq!(hosts.len(), 20);
        for (index, row) in hosts.iter().enumerate() {
            let host = row.obj();
            let costs = traffic["per_host"].arr()[index].obj();
            assert_eq!(host["host"], costs["host"]);
            let bytes = costs["measurement"].obj()["total"].obj();
            assert_eq!(host["egress_bytes"], bytes["tx_bytes"]);
            assert_eq!(host["ingress_bytes"], bytes["rx_bytes"]);
            let bps = host["uplink_bps"].as_u128();
            let sent_at = |t: u128| {
                host["upload_spans"]
                    .arr()
                    .iter()
                    .map(|p| {
                        let elapsed = t.saturating_sub(p.arr()[0].as_u128());
                        (elapsed * bps / 8_000_000_000).min(p.arr()[1].as_u128())
                    })
                    .sum::<u128>()
            };
            assert_eq!(
                sent_at(window["t_end_ns"].as_u128()) - sent_at(window["t_warm_ns"].as_u128()),
                bytes["tx_bytes"].as_u128()
            );
            let online: u64 = host["online_intervals_ns"]
                .arr()
                .iter()
                .map(|p| p.arr()[1].as_u64() - p.arr()[0].as_u64())
                .sum();
            assert_eq!(host["online_ns"].as_u64(), online);
            assert_eq!(host["capacity_bps_ns"].as_u128(), bps * u128::from(online));
        }
        let publisher = hosts[0].obj();
        assert_eq!(publisher["end_state"].as_str(), "departed");
        assert_eq!(publisher["online_ns"].as_u64(), 275_000_000_000);
        assert!(publisher["peak_durable_bytes"].as_u64() > 0);
        assert_eq!(publisher["pinned_count"].as_u64(), 3);
        assert_eq!(publisher["pinned_evictions"].as_u64(), 0);
        let nat = hosts[10].obj();
        assert_eq!(nat["inbound_eligible"].as_bool(), *profile == "tor");
        assert_eq!(nat["eligible_online_ns"].as_u64() > 0, *profile == "tor");
    }
    assert_eq!(
        run_cli(&["fairness-experiment", "--seeds=90000"])
            .status
            .code(),
        Some(2)
    );
}

#[test]
fn resilience_experiment_accepts_only_fixed_public_schedules() {
    let temp = TempTestDir::new("resilience-reject");
    let path = temp.path("unexpected.json");
    for (tier, extra) in [
        ("holdout", None),
        ("smoke", Some("--seeds=1000,1000")),
        ("full", Some("--profile=direct")),
    ] {
        let result = Command::new(BIN_PATH)
            .args(["resilience-experiment", tier, "--output"])
            .arg(&path)
            .args(extra)
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(2));
        assert!(!path.exists());
    }
}

#[test]
#[ignore = "explicit SCX R1 cross-process matrix outside Stage 2 PR Smoke"]
fn resilience_experiment_replays_matched_service_and_preserves_losses() {
    let temp = TempTestDir::new("resilience");
    let run = |file| {
        let path = temp.path(file);
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["resilience-experiment", "smoke", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("paired service", &output);
        fs::read_to_string(path).unwrap()
    };
    let text = run("first.json");
    assert!(text == run("second.json"));
    let report = TestJson::parse_and_assert_canonical_key_order(&text);
    let root = report.obj();
    let profiles = root["profiles"].arr();
    let seeds = root["seeds"].arr();
    assert_eq!(profiles.len(), 2);
    assert_eq!(seeds.len(), 5);
    let mut late = 0;
    let mut missed = 0;
    for (profile, name) in profiles.iter().zip(["direct", "tor"]) {
        assert_eq!(profile.obj()["profile"].as_str(), name);
        let draws = profile.obj()["draws"].arr();
        assert_eq!(draws.len(), seeds.len());
        for (i, draw) in draws.iter().map(TestJson::obj).enumerate() {
            let inputs = draw["inputs"].obj();
            assert_eq!(inputs["seed"], seeds[i]);
            let reference = profiles[0].obj()["draws"].arr()[i].obj()["inputs"].obj();
            assert_eq!(inputs["workload_sha256"], reference["workload_sha256"]);
            let clean = draw["clean"].obj()["observations"].obj();
            let arms = draw["paired"].obj();
            assert!(draw["clean"] == arms["no_fault"]);
            let demand = root["workloads"].arr()[i].obj()["workload"].obj()["requests"].arr();
            for arm in arms.values() {
                let o = arm.obj()["observations"].obj();
                let reads = o["opening_speed"].obj();
                assert_eq!(reads["eligible"].as_u64(), demand.len() as u64);
                assert_eq!(reads["outcomes"].arr().len(), demand.len());
                let honest = o["sender_bill"].obj()["per_host"]
                    .arr()
                    .iter()
                    .map(TestJson::obj)
                    .filter(|h| h["honest"].as_bool())
                    .collect::<Vec<_>>();
                let community = o["fairness"].obj()["diagnostics"].obj()["community"].obj();
                assert_eq!(community["hosts"].as_u64(), honest.len() as u64);
                assert_eq!(
                    o["hosting_cost"].obj()["egress_bytes"].as_u64(),
                    honest
                        .iter()
                        .map(|h| h["egress_bytes"].as_u64())
                        .sum::<u64>()
                );
            }
            let cut = arms["interruption"].obj()["observations"].obj();
            let nat = |o: &BTreeMap<String, TestJson>| {
                let reads = o["opening_speed"].obj()["cohorts"].obj()["nat_broadband"].obj();
                (reads["eligible"].as_u64(), reads["completed"].as_u64())
            };
            assert_eq!(nat(cut).0, nat(clean).0);
            assert_eq!(nat(cut).1 + 2, nat(clean).1);
            assert!(cut["opening_speed"].obj()["ttfp_p95"].obj()["censored"].as_bool());
            let link = cut["connectivity"].obj();
            let reader = link["partitioned_slots"].arr()[0].as_u64() as usize;
            let intervals = link["per_host"].arr()[reader].obj()["isolated_intervals_ns"].arr();
            assert_eq!(intervals.len(), 1);
            assert_eq!(intervals[0].arr()[0], link["cut_ns"]);
            assert_eq!(intervals[0].arr()[1], link["heal_ns"]);

            let bad = arms["invalid_and_silent_replies"].obj()["observations"].obj();
            assert!(bad["opening_speed"].obj()["corrupt_rejections"].as_u64() > 0);
            assert_eq!(bad["safety"].obj()["corrupt_accepted_count"].as_u64(), 0);
            assert_eq!(bad["connectivity"], clean["connectivity"]);
            let group = bad["opening_speed"].obj()["cohorts"].obj()["nat_broadband"].obj();
            assert!(group["non_responses"].as_u64() > group["eligible"].as_u64());
            assert!(group["retries"].as_u64() > 0);
            late += group["late_verified"].as_u64();
            missed += group["deadline_misses"].as_u64();
            let occupancy = bad["occupancy"].obj();
            let slots = occupancy["outbound"].arr()[reader].obj();
            assert_eq!(slots["peak_occupied"], slots["slots"]);
            assert_eq!(
                slots["max_observed_hold_ns"],
                occupancy["request_timeout_ns"]
            );
        }
    }
    assert!(late > 0 && missed > 0);
}

#[test]
fn traffic_experiment_joins_every_charge_to_a_bounded_attempt() {
    let dir = TempTestDir::new("traffic-experiment");
    let path = dir.path("traffic.json");
    let output = Command::new(BIN_PATH)
        .current_dir(repo_root())
        .args(["traffic-experiment", "--seeds=1000", "--output"])
        .arg(&path)
        .output()
        .unwrap();
    assert_compare_succeeded("traffic-experiment", &output);
    let text = fs::read_to_string(path).unwrap();
    assert!(!text.contains("oak-central") && !text.contains("cedar-uni"));
    let report = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = report.obj();
    let runs = report["runs"].arr();
    assert_eq!(runs.len(), 2);
    for (run, name) in runs.iter().zip(["direct", "tor"]) {
        assert_eq!(run.obj()["profile"].as_str(), name);
        let traffic = run.obj()["traffic"].obj();
        let attempts = traffic["attempts"].arr();
        assert!(attempts.len() as u64 <= report["max_attempts_per_run"].as_u64());
        let mut sent = BTreeMap::new();
        for interval in traffic["intervals"].arr() {
            for charge in interval.obj()["charges"].arr() {
                let charge = charge.arr();
                let attempt = attempts[charge[0].as_u64() as usize].arr();
                assert_eq!(attempt[0], charge[0]);
                assert!(!attempt[1].is_null());
                let category = attempt[6].as_str();
                *sent.entry(category).or_insert(0) += charge[1].as_u64() + charge[3].as_u64();
                if attempt[4].as_str() == "v1.roots.announce" {
                    assert!(matches!(
                        attempt[5].as_str(),
                        "initial_placement" | "incremental_edit"
                    ));
                    assert_eq!(category, "discovery_announcement");
                    assert_eq!(attempt[7].as_str(), "control");
                }
            }
        }
        let whole = traffic["whole"].obj();
        assert_eq!(sent.len(), 6);
        assert_eq!(
            sent.values().sum::<u64>(),
            whole["total"].obj()["sender_only_bytes"].as_u64()
        );
        for (category, cost) in whole["by_category"].obj() {
            assert_eq!(
                cost.obj()["sender_only_bytes"].as_u64(),
                sent.get(category.as_str()).copied().unwrap_or(0)
            );
        }
        assert_eq!(
            whole["by_category"].obj()["unattributed"].obj()["sender_only_bytes"].as_u64(),
            0
        );
    }
    assert_eq!(
        run_cli(&["traffic-experiment", "--seeds=90000"])
            .status
            .code(),
        Some(2)
    );
}

#[test]
fn stage2_dag_dual_profile_separate_process_determinism_check() {
    let dir = TempTestDir::new("stage2-dual-determinism");
    let dual_profile_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles/dual.json");

    let scenario = r#"{
  "schema_version": 1,
  "name": "stage2-dag-dual-e2e",
  "windows": {
    "warmup_ms": 6000,
    "measurement_ms": 34000,
    "read_timeout_ms": 5000
  },
  "hosts": {
    "count": 8,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 2 },
      { "cohort": "direct", "count": 2 },
      { "cohort": "nat_broadband", "count": 2 },
      { "cohort": "tor", "count": 2 }
    ],
    "peer_order": "seeded_shuffle",
    "request_timeout_ms": 2500,
    "max_retries_per_peer": 1
  },
  "dag": {
    "depth": 2,
    "fan_out": 3,
    "leaf_bytes": 4096,
    "publish_mode": "keyed_envelope",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "replication": {
    "k_target": 3,
    "reconcile_interval_ms": 2000,
    "initial_jitter_max_ms": 500,
    "wake_jitter_max_ms": 200,
    "warmup_convergence_ms": 6000
  },
  "sleep_outages": [
    {
      "hosts": [5, 7],
      "sleep_at_ms": 8000,
      "duration_ms": 2000
    }
  ],
  "edits": [
    {
      "at_ms": 11000,
      "convergence_deadline_ms": 10000,
      "editor_host": 0,
      "leaf_index": 4,
      "mutation": "in_place"
    }
  ],
  "edition_retirements": [
    {
      "at_ms": 22000,
      "edition": 0,
      "mode": "collect_unreferenced",
      "grace_period_ms": 1000
    }
  ],
  "departures": [
    {
      "at_ms": 25000,
      "repair_horizon_ms": 14000,
      "fraction_bps": 2500,
      "include_original_publisher": true
    }
  ]
}"#;

    let scenario_path = dir.write_file("stage2-dag-dual.json", scenario);
    let out1 = dir.path("proc1.json");
    let out2 = dir.path("proc2.json");

    let proc1 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        dual_profile_path.to_str().unwrap(),
        "--seeds",
        "4242",
        "--output",
        out1.to_str().unwrap(),
    ]);
    let proc2 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        dual_profile_path.to_str().unwrap(),
        "--seeds",
        "4242",
        "--output",
        out2.to_str().unwrap(),
    ]);

    assert!(
        proc1.status.success(),
        "Stage 2 dual E2E proc1 failed:\nstderr={}",
        String::from_utf8_lossy(&proc1.stderr)
    );
    assert!(proc2.status.success());

    let stdout1 = String::from_utf8_lossy(&proc1.stdout);
    assert!(stdout1.contains("Dimension 2 (Durability):"));
    assert!(stdout1.contains("Dimension 3 (Hosting Cost):"));
    assert!(stdout1.contains("Dimension 4 (Edit Cost, converged="));
    assert!(stdout1.contains("Stage 2 Driver Telemetry:"));
    assert!(stdout1.contains("edit[0]: objects_changed=3"));
    assert!(stdout1.contains("departure[0]:"));
    assert_eq!(proc1.stdout, proc2.stdout);
    let json1_raw = fs::read_to_string(&out1).unwrap();
    let json2_raw = fs::read_to_string(&out2).unwrap();
    assert_eq!(json1_raw, json2_raw);

    let parsed = TestJson::parse_and_assert_canonical_key_order(&json1_raw);
    let dims =
        parsed.obj()["scenarios"].obj()["stage2-dag-dual-e2e"].obj()["dual"].obj()["dimensions"]
            .obj();
    assert_eq!(
        dims["opening_speed"].obj()["status"].as_str(),
        "not_yet_active"
    );
    assert_eq!(dims["durability"].obj()["status"].as_str(), "active");
    assert_eq!(dims["hosting_cost"].obj()["status"].as_str(), "active");
    assert_eq!(dims["edit_cost"].obj()["status"].as_str(), "active");
    for stage3_4 in ["fairness", "attack_survival", "privacy", "ease_of_use"] {
        assert_eq!(dims[stage3_4].obj()["status"].as_str(), "not_yet_active");
    }
}

#[test]
fn stage2_durability_and_hosting_cost_canonical_json_and_daily_rate() {
    let dir = TempTestDir::new("stage2-dim2-dim3-e2e");
    let direct_path = dir.write_file("direct.json", direct_profile_json());

    // 1. Multi-seed Stage 2 durability + hosting cost scenario with edits,
    //    edition retirement, and permanent departure (including publisher).
    let multi_seed_scenario = r#"{
  "schema_version": 1,
  "name": "stage2-dim2-dim3-multi-seed",
  "suite": "pr_smoke",
  "windows": {
    "warmup_ms": 5000,
    "measurement_ms": 30000,
    "read_timeout_ms": 4000
  },
  "hosts": {
    "count": 8,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 2 },
      { "cohort": "broadband", "count": 6 }
    ],
    "peer_order": "seeded_shuffle",
    "request_timeout_ms": 2000,
    "max_retries_per_peer": 1
  },
  "dag": {
    "depth": 2,
    "fan_out": 3,
    "leaf_bytes": 4096,
    "publish_mode": "keyed_envelope",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "replication": {
    "k_target": 3,
    "reconcile_interval_ms": 1500,
    "initial_jitter_max_ms": 400,
    "wake_jitter_max_ms": 150,
    "warmup_convergence_ms": 5000
  },
  "edits": [
    {
      "at_ms": 7000,
      "convergence_deadline_ms": 6000,
      "editor_host": 0,
      "leaf_index": 4,
      "mutation": "in_place"
    }
  ],
  "edition_retirements": [
    {
      "at_ms": 14000,
      "edition": 0,
      "mode": "collect_unreferenced",
      "grace_period_ms": 1000
    }
  ],
  "departures": [
    {
      "at_ms": 18000,
      "repair_horizon_ms": 16000,
      "fraction_bps": 2500,
      "include_original_publisher": true
    }
  ]
}"#;
    let multi_path = dir.write_file("multi.json", multi_seed_scenario);
    let multi_out = dir.path("multi-out.json");
    let multi_res = run_cli(&[
        "run",
        "--scenario",
        multi_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "1000..=1002",
        "--output",
        multi_out.to_str().unwrap(),
    ]);
    assert!(
        multi_res.status.success(),
        "multi-seed Stage 2 run failed:\nstderr={}",
        String::from_utf8_lossy(&multi_res.stderr)
    );

    let parsed = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&multi_out).expect("read multi json"),
    );
    let dims = parsed.obj()["scenarios"].obj()["stage2-dim2-dim3-multi-seed"].obj()["direct"].obj()
        ["dimensions"]
        .obj();

    // Dimension 2 (Durability) assertions.
    let dur = dims["durability"].obj();
    assert_eq!(dur["status"].as_str(), "active");
    assert!(dur["recovery_completed"].as_bool());
    assert_eq!(dur["recovery_scope"].as_str(), "full");
    let dur_metrics = dur["metrics"].obj();
    assert_eq!(
        dur_metrics["data_loss_fraction"].obj()["median"].as_f64(),
        0.0
    );
    assert_eq!(
        dur_metrics["data_loss_fraction"].obj()["worst"].as_f64(),
        0.0
    );
    assert_eq!(
        dur_metrics["data_loss_fraction"].obj()["per_seed_bytes"]
            .arr()
            .len(),
        3
    );
    assert!(dur_metrics["recovery_time_s"].obj()["recovery_completed"].as_bool());
    assert_eq!(
        dur_metrics["recovery_time_s"].obj()["per_seed_ns"]
            .arr()
            .len(),
        3
    );
    assert_eq!(
        dur_metrics["time_below_k2_s"].obj()["per_seed_ns"]
            .arr()
            .len(),
        3
    );
    assert_eq!(
        dur["diagnostics"].obj()["unrestored_object_fraction"].obj()["median"].as_f64(),
        0.0
    );

    // Dimension 3 (Hosting Cost) assertions.
    let hc = dims["hosting_cost"].obj();
    assert_eq!(hc["status"].as_str(), "active");
    let hc_metrics = hc["metrics"].obj();
    assert!(hc_metrics["storage_gb_per_useful_gb"].obj()["median"].as_f64() >= 2.0);
    assert_eq!(
        hc_metrics["storage_gb_per_useful_gb"].obj()["per_seed_byte_ns"]
            .arr()
            .len(),
        3
    );
    let traffic = hc_metrics["traffic_gb_per_useful_gb"].obj();
    assert!(traffic["median"].as_f64() > 0.0);
    let egress_bytes = traffic["egress"].obj()["per_seed_bytes"].arr()[0].as_u64();
    let ingress_bytes = traffic["ingress"].obj()["per_seed_bytes"].arr()[0].as_u64();
    let total_bytes = traffic["per_seed_wire_bytes"].arr()[0].as_u64();
    assert_eq!(egress_bytes + ingress_bytes, total_bytes);
    // Short window (30s < 0.25 days) omits daily traffic rate.
    assert!(!hc_metrics.contains_key("traffic_gb_per_useful_gb_per_day"));

    let hc_diag = hc["diagnostics"].obj();
    assert!(!hc_diag["steady_state_daily_rate_applicable"].as_bool());
    assert!(hc_diag["control_traffic_fraction"].obj()["median"].as_f64() > 0.0);
    assert!(hc_diag["state_bytes_per_host"].obj()["median"].as_f64() > 0.0);
    assert!(hc_diag["index_entries_per_host"].obj()["median"].as_f64() > 0.0);

    // Stage 3-4 remain not_yet_active.
    for inactive in ["fairness", "attack_survival", "privacy", "ease_of_use"] {
        assert_eq!(dims[inactive].obj()["status"].as_str(), "not_yet_active");
    }

    // 2. Unrecovered redundancy + steady-state window (exact 0.25 days = 6h = 21_600_000ms)
    //    proving recovery_time_s = null, recovery_completed = false, exact unrestored_object_fraction,
    //    and traffic_gb_per_useful_gb_per_day == 4.0 * traffic_gb_per_useful_gb with u128 byte-ns!
    let steady_unrecovered = r#"{
  "schema_version": 1,
  "name": "stage2-steady-daily-and-unrecovered",
  "windows": {
    "warmup_ms": 1000,
    "measurement_ms": 21600000,
    "read_timeout_ms": 4000
  },
  "hosts": {
    "count": 4,
    "storage_budget_bytes": 10485760,
    "reader_initial_cache": "empty",
    "cohorts": [
      { "cohort": "fiber", "count": 1 },
      { "cohort": "broadband", "count": 3 }
    ],
    "peer_order": "configured",
    "request_timeout_ms": 2000
  },
  "dag": {
    "depth": 1,
    "fan_out": 2,
    "leaf_bytes": 4096,
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0],
    "initial_replica_hosts": [1, 2]
  },
  "replication": {
    "enabled": false,
    "k_target": 3
  },
  "departures": [
    {
      "at_ms": 5000,
      "repair_horizon_ms": 10000,
      "hosts": [2]
    }
  ],
  "workload": {
    "requests": [
      { "at_ms": 2000, "reader_host": 3, "leaf_index": 0 }
    ]
  }
}"#;
    let steady_path = dir.write_file("steady.json", steady_unrecovered);
    let steady_out = dir.path("steady-out.json");
    let steady_res = run_cli(&[
        "run",
        "--scenario",
        steady_path.to_str().unwrap(),
        "--profile",
        direct_path.to_str().unwrap(),
        "--seeds",
        "2000",
        "--output",
        steady_out.to_str().unwrap(),
    ]);
    assert!(
        steady_res.status.success(),
        "steady-state unrecovered run failed:\nstderr={}",
        String::from_utf8_lossy(&steady_res.stderr)
    );

    let steady_parsed = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&steady_out).expect("read steady json"),
    );
    let sdims = steady_parsed.obj()["scenarios"].obj()["stage2-steady-daily-and-unrecovered"].obj()
        ["direct"]
        .obj()["dimensions"]
        .obj();

    // Unrecovered durability checks.
    let sdur = sdims["durability"].obj();
    assert_eq!(sdur["status"].as_str(), "active");
    assert!(!sdur["recovery_completed"].as_bool());
    assert_eq!(sdur["recovery_scope"].as_str(), "full");
    let sdur_m = sdur["metrics"].obj();
    assert!(sdur_m["recovery_time_s"].obj()["median"].is_null());
    assert!(!sdur_m["recovery_time_s"].obj()["recovery_completed"].as_bool());
    assert_eq!(sdur_m["time_below_k2_s"].obj()["median"].as_f64(), 0.0);
    assert_eq!(
        sdur["diagnostics"].obj()["unrestored_object_fraction"].obj()["median"].as_f64(),
        1.0
    );

    // Steady-state daily rate checks (exact 0.25 day window -> daily == 4 * window traffic).
    let shc = sdims["hosting_cost"].obj();
    assert_eq!(shc["status"].as_str(), "active");
    assert!(shc["diagnostics"].obj()["steady_state_daily_rate_applicable"].as_bool());
    let shc_m = shc["metrics"].obj();
    let window_traffic = shc_m["traffic_gb_per_useful_gb"].obj()["median"].as_f64();
    let daily_traffic = shc_m["traffic_gb_per_useful_gb_per_day"].obj()["median"].as_f64();
    assert!(window_traffic > 0.0);
    assert!(
        (daily_traffic - 4.0 * window_traffic).abs() < 1e-9,
        "expected daily traffic ({daily_traffic}) == 4 * window traffic ({window_traffic})"
    );
    // Verify u128 byte-ns integral fits > u64::MAX without precision loss!
    let storage_pair = shc_m["storage_gb_per_useful_gb"].obj()["per_seed_byte_ns"].arr()[0].arr();
    assert!(storage_pair[0].as_u128() > 0);
    assert_eq!(
        storage_pair[1].as_u128(),
        8_192u128 * 21_600_000_000_000u128
    );
}

#[test]
fn stage2_edit_cost_and_dimensions_1_to_4_compare_cli_e2e() {
    let dir = TempTestDir::new("stage2-dim4-and-compare-e2e");
    let scenarios_dir = dir.path("scenarios");
    let profiles_dir = dir.path("profiles");
    fs::create_dir_all(&scenarios_dir).unwrap();
    fs::create_dir_all(&profiles_dir).unwrap();

    fs::write(profiles_dir.join("direct.json"), direct_profile_json()).unwrap();
    fs::write(profiles_dir.join("tor.json"), tor_profile_json()).unwrap();

    // Focused Scenario A: Opening Speed only (leaves Stage 2 dimensions not_yet_active).
    let open_scenario = r#"{
  "schema_version": 1,
  "name": "s2-open",
  "suite": "pr_smoke",
  "seed_set_id": "stage2-e2e-v1",
  "seeds": [2000, 2001, 2002],
  "windows": { "warmup_ms": 200, "measurement_ms": 8000, "read_timeout_ms": 3000 },
  "hosts": {
    "count": 3,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 1 },
      { "cohort": "broadband", "count": 2 }
    ],
    "cache_policy": "disabled",
    "peer_order": "configured",
    "request_timeout_ms": 2500
  },
  "collection": {
    "books": [{ "title": "Archive", "page_count": 3, "page_bytes": 1024 }],
    "publisher_hosts": [0]
  },
  "workload": {
    "requests": [
      { "at_ms": 200, "reader_host": 1, "book": "Archive", "page": 1 },
      { "at_ms": 1500, "reader_host": 2, "book": "Archive", "page": 2 }
    ]
  }
}"#;

    // Focused Scenario B: Durability + Hosting Cost + Edit Cost (no reads -> opening_speed not_yet_active).
    let stage2_scenario = r#"{
  "schema_version": 1,
  "name": "s2-edits-and-departures",
  "suite": "pr_smoke",
  "seed_set_id": "stage2-e2e-v1",
  "seeds": [2000, 2001, 2002],
  "windows": { "warmup_ms": 15000, "measurement_ms": 100000, "read_timeout_ms": 6000 },
  "hosts": {
    "count": 5,
    "storage_budget_bytes": 10485760,
    "cohorts": [
      { "cohort": "fiber", "count": 2 },
      { "cohort": "broadband", "count": 3 }
    ],
    "peer_order": "seeded_shuffle",
    "request_timeout_ms": 5000,
    "max_retries_per_peer": 1
  },
  "dag": {
    "depth": 2,
    "fan_out": 2,
    "leaf_bytes": 2048,
    "publish_mode": "public",
    "pin_published_roots": true,
    "publisher_hosts": [0]
  },
  "replication": {
    "k_target": 3,
    "reconcile_interval_ms": 2000,
    "initial_jitter_max_ms": 300,
    "wake_jitter_max_ms": 150,
    "warmup_convergence_ms": 15000
  },
  "edits": [
    {
      "at_ms": 18000,
      "convergence_deadline_ms": 25000,
      "editor_host": 0,
      "leaf_index": 0,
      "mutation": "in_place"
    },
    {
      "at_ms": 45000,
      "convergence_deadline_ms": 25000,
      "editor_host": 0,
      "subtree_prefix": [0],
      "mutation": "prepend_insert",
      "insert_bytes": 32
    }
  ],
  "departures": [
    {
      "at_ms": 75000,
      "repair_horizon_ms": 35000,
      "hosts": [1]
    }
  ]
}"#;

    fs::write(scenarios_dir.join("s2-open.json"), open_scenario).unwrap();
    fs::write(
        scenarios_dir.join("s2-edits-and-departures.json"),
        stage2_scenario,
    )
    .unwrap();

    let baseline_path = dir.path("stage2-baseline.json");
    let smoke_res = run_cli(&[
        "smoke",
        "--scenarios-dir",
        scenarios_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--output",
        baseline_path.to_str().unwrap(),
    ]);
    assert!(
        smoke_res.status.success(),
        "Stage 2 multi-scenario smoke failed:\nstderr={}",
        String::from_utf8_lossy(&smoke_res.stderr)
    );

    let baseline_raw = fs::read_to_string(&baseline_path).unwrap();
    let baseline_parsed = TestJson::parse_and_assert_canonical_key_order(&baseline_raw);

    // Verify Dimension 4 (Edit Cost) canonical JSON on s2-edits-and-departures.
    let s2_direct_dims = baseline_parsed.obj()["scenarios"].obj()["s2-edits-and-departures"].obj()
        ["direct"]
        .obj()["dimensions"]
        .obj();
    assert_eq!(
        s2_direct_dims["opening_speed"].obj()["status"].as_str(),
        "not_yet_active"
    );
    let ec = s2_direct_dims["edit_cost"].obj();
    assert_eq!(ec["status"].as_str(), "active");
    assert!(ec["edit_converged"].as_bool());
    let ec_m = ec["metrics"].obj();
    assert_eq!(
        ec_m["shards_changed_per_edit_p50"].obj()["unit"].as_str(),
        "objects_pre_sharding"
    );
    // Edit 0 (leaf 0) -> 3 objects; Edit 1 (subtree [0], 2 leaves) -> 4 objects.
    // Nearest-rank across 2 edits: p50 = 3, p95 = 4 (never summed to 7!).
    assert_eq!(
        ec_m["shards_changed_per_edit_p50"].obj()["median"].as_u64(),
        3
    );
    assert_eq!(
        ec_m["shards_changed_per_edit_p95"].obj()["median"].as_u64(),
        4
    );
    assert!(ec_m["bytes_sent_per_edit_p50"].obj()["median"].as_u64() > 0);
    assert!(ec_m["edit_propagation_time_p50_s"].obj()["median"].as_f64() > 0.0);
    assert_eq!(
        ec["diagnostics"].obj()["per_seed_edits"].arr()[0]
            .arr()
            .len(),
        2
    );

    let thresholds_json = r#"{
  "active_stage": 2,
  "bootstrap_resamples": 1000,
  "bootstrap_seed": 20261223,
  "dimensions": {
    "attack_survival": { "stage": 3, "status": "not_yet_active" },
    "durability": { "stage": 2, "status": "active" },
    "ease_of_use": { "stage": 4, "status": "not_yet_active" },
    "edit_cost": { "stage": 2, "status": "active" },
    "fairness": { "stage": 3, "status": "not_yet_active" },
    "hosting_cost": { "stage": 2, "status": "active" },
    "opening_speed": { "stage": 1, "status": "active" },
    "privacy": { "stage": 3, "status": "not_yet_active" }
  },
  "safety_invariants": {
    "corrupt_accepted_count_max": 0,
    "pinned_eviction_count_max": 0,
    "require_trace_determinism": true,
    "storage_budget_violations_max": 0
  },
  "scenarios": {
    "s2-edits-and-departures": {
      "direct": {
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
          "recovery_time_s": { "direction": "lower_is_better", "floor": 15.0, "target": 5.0, "unit": "s" },
          "time_below_k2_s": { "direction": "lower_is_better", "floor": 15.0, "target": 2.0, "unit": "s" }
        },
        "edit_cost": {
          "bytes_sent_per_edit_p50": { "direction": "lower_is_better", "floor": 200000.0, "target": 10000.0, "unit": "bytes" },
          "bytes_sent_per_edit_p95": { "direction": "lower_is_better", "floor": 250000.0, "target": 15000.0, "unit": "bytes" },
          "edit_propagation_time_p50_s": { "direction": "lower_is_better", "floor": 10.0, "target": 2.0, "unit": "s" },
          "edit_propagation_time_p95_s": { "direction": "lower_is_better", "floor": 10.0, "target": 4.0, "unit": "s" },
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "target": 3.0, "unit": "objects_pre_sharding" },
          "shards_changed_per_edit_p95": { "direction": "lower_is_better", "floor": 8.0, "target": 4.0, "unit": "objects_pre_sharding" }
        },
        "hosting_cost": {
          "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 20.0, "target": 3.5, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 100.0, "target": 5.0, "unit": "GB/GB" }
        }
      },
      "tor": {
        "durability": {
          "data_loss_fraction": { "direction": "lower_is_better", "floor": 0.0, "target": 0.0, "unit": "rate", "worst_seed_floor": 0.0 },
          "recovery_time_s": { "direction": "lower_is_better", "floor": 35.0, "target": 5.0, "unit": "s" },
          "time_below_k2_s": { "direction": "lower_is_better", "floor": 35.0, "target": 2.0, "unit": "s" }
        },
        "edit_cost": {
          "bytes_sent_per_edit_p50": { "direction": "lower_is_better", "floor": 200000.0, "target": 10000.0, "unit": "bytes" },
          "bytes_sent_per_edit_p95": { "direction": "lower_is_better", "floor": 250000.0, "target": 15000.0, "unit": "bytes" },
          "edit_propagation_time_p50_s": { "direction": "lower_is_better", "floor": 25.0, "target": 2.0, "unit": "s" },
          "edit_propagation_time_p95_s": { "direction": "lower_is_better", "floor": 25.0, "target": 4.0, "unit": "s" },
          "shards_changed_per_edit_p50": { "direction": "lower_is_better", "floor": 6.0, "target": 3.0, "unit": "objects_pre_sharding" },
          "shards_changed_per_edit_p95": { "direction": "lower_is_better", "floor": 8.0, "target": 4.0, "unit": "objects_pre_sharding" }
        },
        "hosting_cost": {
          "storage_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 20.0, "target": 3.5, "unit": "GB/GB" },
          "traffic_gb_per_useful_gb": { "direction": "lower_is_better", "floor": 100.0, "target": 5.0, "unit": "GB/GB" }
        }
      }
    },
    "s2-open": {
      "direct": {
        "opening_speed": {
          "read_bandwidth_amplification": { "direction": "lower_is_better", "floor": 5.0, "target": 1.2, "unit": "ratio" },
          "read_success_rate": { "direction": "higher_is_better", "floor": 0.95, "target": 1.0, "unit": "rate", "worst_seed_floor": 0.9 },
          "ttfp_p50_ms": { "direction": "lower_is_better", "floor": 1000.0, "target": 100.0, "unit": "ms" },
          "ttfp_p95_ms": { "direction": "lower_is_better", "floor": 2000.0, "target": 300.0, "unit": "ms" }
        }
      },
      "tor": {
        "opening_speed": {
          "read_bandwidth_amplification": { "direction": "lower_is_better", "floor": 5.0, "target": 1.2, "unit": "ratio" },
          "read_success_rate": { "direction": "higher_is_better", "floor": 0.95, "target": 1.0, "unit": "rate", "worst_seed_floor": 0.9 },
          "ttfp_p50_ms": { "direction": "lower_is_better", "floor": 10000.0, "target": 1200.0, "unit": "ms" },
          "ttfp_p95_ms": { "direction": "lower_is_better", "floor": 20000.0, "target": 2500.0, "unit": "ms" }
        }
      }
    }
  },
  "schema_version": 1
}"#;
    let thresholds_path = dir.write_file("stage2-thresholds.json", thresholds_json);
    let md_path = dir.path("stage2-compare.md");
    let json_cmp_path = dir.path("stage2-compare.json");

    // 1. Matching Stage 2 suite passes compare cleanly and emits canonical JSON & Markdown.
    let cmp_ok = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        baseline_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
        "--markdown-out",
        md_path.to_str().unwrap(),
        "--json-out",
        json_cmp_path.to_str().unwrap(),
    ]);
    assert_compare_succeeded("Stage 2 compare failed", &cmp_ok);
    let md = fs::read_to_string(&md_path).unwrap();
    assert!(md.contains("## Collective Scorecard Comparison (Stage 2)"));
    assert!(md.contains("**Opening:**"));
    assert!(md.contains("**Durability:**"));
    assert!(md.contains("**Hosting:**"));
    assert!(md.contains("**Edit:**"));
    assert!(md.contains("`fairness` (Stage 3)"));

    let cmp_json = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&json_cmp_path).unwrap(),
    );
    assert!(cmp_json.obj()["passed"].as_bool());
    assert_eq!(cmp_json.obj()["active_stage"].as_u64(), 2);
    // s2-open: 2 profiles * 4 metrics = 8; s2-edits-and-departures: 2 profiles * (3 + 2 + 6) = 22 -> 30 total.
    assert_eq!(cmp_json.obj()["metric_rows"].arr().len(), 30);

    // 2. Incompatible unit (`objects_pre_sharding` -> `shards`) fails compare non-zero.
    let shards_cand_raw = baseline_raw.replacen(
        "\"unit\": \"objects_pre_sharding\"",
        "\"unit\": \"shards\"",
        1,
    );
    assert_ne!(shards_cand_raw, baseline_raw);
    let shards_cand_path = dir.write_file("stage2-shards-cand.json", &shards_cand_raw);
    let unit_fail = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        shards_cand_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
    ]);
    assert!(!unit_fail.status.success());
    assert!(
        String::from_utf8_lossy(&unit_fail.stderr).contains("incompatible metric units"),
        "expected incompatible unit error on stderr, got: {}",
        String::from_utf8_lossy(&unit_fail.stderr)
    );

    // 3. Unconverged edit scenario (`convergence_deadline_ms: 1`, `announce: false`)
    //    produces `edit_converged: false`, null propagation & bytes_sent percentiles,
    //    and causes `compare` to fail all 6 Edit Cost floors non-zero.
    let unconverged_scenario = stage2_scenario
        .replace(
            "\"convergence_deadline_ms\": 25000,\n      \"editor_host\": 0,\n      \"subtree_prefix\": [0],",
            "\"convergence_deadline_ms\": 1,\n      \"editor_host\": 0,\n      \"subtree_prefix\": [0],\n      \"announce\": false,",
        );
    assert_ne!(unconverged_scenario, stage2_scenario);
    let unconverged_dir = dir.path("scenarios-unconverged");
    fs::create_dir_all(&unconverged_dir).unwrap();
    fs::write(unconverged_dir.join("s2-open.json"), open_scenario).unwrap();
    fs::write(
        unconverged_dir.join("s2-edits-and-departures.json"),
        &unconverged_scenario,
    )
    .unwrap();
    let unconv_cand_path = dir.path("stage2-unconverged-cand.json");
    let unconv_smoke = run_cli(&[
        "smoke",
        "--scenarios-dir",
        unconverged_dir.to_str().unwrap(),
        "--profiles-dir",
        profiles_dir.to_str().unwrap(),
        "--output",
        unconv_cand_path.to_str().unwrap(),
    ]);
    assert!(
        unconv_smoke.status.success(),
        "unconverged smoke failed:\nstderr={}",
        String::from_utf8_lossy(&unconv_smoke.stderr)
    );
    let unconv_parsed = TestJson::parse_and_assert_canonical_key_order(
        &fs::read_to_string(&unconv_cand_path).unwrap(),
    );
    let unconv_ec = unconv_parsed.obj()["scenarios"].obj()["s2-edits-and-departures"].obj()
        ["direct"]
        .obj()["dimensions"]
        .obj()["edit_cost"]
        .obj();
    assert!(!unconv_ec["edit_converged"].as_bool());
    assert!(unconv_ec["metrics"].obj()["edit_propagation_time_p50_s"].obj()["median"].is_null());
    assert!(unconv_ec["metrics"].obj()["edit_propagation_time_p95_s"].obj()["median"].is_null());
    assert!(unconv_ec["metrics"].obj()["bytes_sent_per_edit_p50"].obj()["median"].is_null());
    // Committed objects_changed across both edits stays preserved without inventing zeros.
    assert_eq!(
        unconv_ec["metrics"].obj()["shards_changed_per_edit_p50"].obj()["median"].as_u64(),
        3
    );

    let unconv_cmp = run_cli(&[
        "compare",
        "--baseline",
        baseline_path.to_str().unwrap(),
        "--candidate",
        unconv_cand_path.to_str().unwrap(),
        "--thresholds",
        thresholds_path.to_str().unwrap(),
        "--allow-rebaseline-audit",
    ]);
    assert!(!unconv_cmp.status.success());
    let unconv_stderr = String::from_utf8_lossy(&unconv_cmp.stderr);
    assert!(
        unconv_stderr.contains("edit_converged is false")
            && unconv_stderr.contains("shards_changed_per_edit_p50"),
        "expected edit_converged failure across all edit_cost floors:\n{unconv_stderr}"
    );
}

#[test]
fn stage2_shared_dag_separate_process_determinism_and_invalid_sharing_rejection() {
    let dir = TempTestDir::new("stage2-shared-dag-e2e");
    let profile_path = dir.write_file("direct.json", direct_profile_json());

    let shared_scenario = r#"{
  "schema_version": 1,
  "name": "stage2-shared-dag-e2e",
  "windows": {
    "warmup_ms": 4000,
    "measurement_ms": 22000,
    "read_timeout_ms": 3000
  },
  "hosts": {
    "count": 5,
    "storage_budget_bytes": 10485760,
    "peer_order": "seeded_shuffle",
    "request_timeout_ms": 1500,
    "max_retries_per_peer": 1
  },
  "dag": {
    "depth": 3,
    "fan_out": 4,
    "leaf_count": 32,
    "min_leaf_bytes": 4096,
    "max_leaf_bytes": 8192,
    "publish_mode": "keyed_envelope",
    "pin_published_roots": true,
    "publisher_hosts": [0],
    "sharing": {
      "shared_subtrees": [
        { "source": [0, 1], "targets": [[1, 0]] }
      ],
      "shared_leaves": [
        { "source": 0, "targets": [28] }
      ],
      "subtree_share_bps": 2500,
      "subtree_depth": 2,
      "leaf_share_bps": 5000,
      "max_fan_in": 4
    }
  },
  "replication": {
    "k_target": 3,
    "reconcile_interval_ms": 1200,
    "initial_jitter_max_ms": 300,
    "wake_jitter_max_ms": 100,
    "warmup_convergence_ms": 4000
  },
  "edits": [
    {
      "at_ms": 6000,
      "convergence_deadline_ms": 6000,
      "editor_host": 0,
      "leaf_index": 0,
      "mutation": "in_place"
    }
  ],
  "edition_retirements": [
    {
      "at_ms": 13000,
      "edition": 0,
      "mode": "collect_unreferenced",
      "grace_period_ms": 0
    }
  ],
  "departures": [
    {
      "at_ms": 15000,
      "repair_horizon_ms": 10000,
      "hosts": [0]
    }
  ]
}"#;
    let scenario_path = dir.write_file("shared-dag.json", shared_scenario);
    let out1 = dir.path("shared-proc1.json");
    let out2 = dir.path("shared-proc2.json");

    let proc1 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        profile_path.to_str().unwrap(),
        "--seeds",
        "8242",
        "--output",
        out1.to_str().unwrap(),
    ]);
    let proc2 = run_cli(&[
        "run",
        "--scenario",
        scenario_path.to_str().unwrap(),
        "--profile",
        profile_path.to_str().unwrap(),
        "--seeds",
        "8242",
        "--output",
        out2.to_str().unwrap(),
    ]);
    assert!(
        proc1.status.success(),
        "shared DAG proc1 failed:\nstderr={}",
        String::from_utf8_lossy(&proc1.stderr)
    );
    assert!(proc2.status.success());

    let raw1 = fs::read_to_string(&out1).expect("read out1");
    let raw2 = fs::read_to_string(&out2).expect("read out2");
    assert_eq!(
        raw1, raw2,
        "separate OS processes must produce bit-identical canonical JSON for shared DAGs"
    );

    let parsed = TestJson::parse_and_assert_canonical_key_order(&raw1);
    let dims = parsed.obj()["scenarios"].obj()["stage2-shared-dag-e2e"].obj()["direct"].obj()
        ["dimensions"]
        .obj();
    assert_eq!(
        dims["durability"].obj()["metrics"].obj()["data_loss_fraction"].obj()["median"].as_f64(),
        0.0
    );
    assert!(dims["durability"].obj()["recovery_completed"].as_bool());
    // Physical deduplication keeps time-weighted storage_gb_per_useful_gb well below k_target (3.0).
    let storage_ratio = dims["hosting_cost"].obj()["metrics"].obj()["storage_gb_per_useful_gb"]
        .obj()["median"]
        .as_f64();
    assert!(
        storage_ratio > 0.0 && storage_ratio < 2.2,
        "expected shared DAG deduplication to hold storage_gb_per_useful_gb < 2.2 at k_target=3, got {storage_ratio}"
    );

    // Invalid sharing manifest fails explicitly with non-zero exit code.
    let bad_scenario = r#"{
  "schema_version": 1,
  "name": "bad-sharing-e2e",
  "windows": { "warmup_ms": 1000, "measurement_ms": 5000 },
  "hosts": { "count": 3, "storage_budget_bytes": 1048576 },
  "dag": {
    "depth": 2,
    "fan_out": 2,
    "leaf_bytes": 1024,
    "sharing": {
      "shared_leaves": [{ "source": 0, "targets": [1] }]
    }
  },
  "replication": { "enabled": false, "k_target": 2 }
}"#;
    let bad_path = dir.write_file("bad-sharing.json", bad_scenario);
    let bad_res = run_cli(&[
        "run",
        "--scenario",
        bad_path.to_str().unwrap(),
        "--profile",
        profile_path.to_str().unwrap(),
        "--seeds",
        "8242",
    ]);
    assert!(!bad_res.status.success());
    assert!(
        String::from_utf8_lossy(&bad_res.stderr).contains("distinct parent branches"),
        "expected explicit sharing validation error on stderr, got: {}",
        String::from_utf8_lossy(&bad_res.stderr)
    );
}
