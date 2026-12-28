use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;

use collective_host::{
    DagNode, GetManifestPageRequest, GetObjectRequest, GetShardDescriptorRequest,
    GetShardObjectsRequest, encode_dag_node_object_with_format, encode_shard_object_stream_frame,
};
use collective_object::{
    BuiltShard, Cid, CompressionCodec, CoreFormat, FormatPolicy, ManifestEntry, ObjectBounds,
    ObjectRef, ShardBounds, ShardFormat, WriteEncryption, build_shard,
};
use collective_storage::pin_record_bytes;

use super::config::sha256_hex;
use super::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, run_cli, sha256_hex_file,
};

type Row = BTreeMap<String, TestJson>;

// Recreate the public inputs using only the report and the draft codecs.
struct Witness {
    shard: BuiltShard,
    missing: Vec<Cid>,
    raw_len: u64,
    frame_len: u64,
    initial_storage: u64,
    digest: String,
}

impl Witness {
    fn rebuild(fixture: &Row) -> Self {
        assert_eq!(fixture["id"].as_str(), "public-shard-transfer-v2");
        let encode = |node: DagNode| {
            encode_dag_node_object_with_format(
                CoreFormat::NamespacedV1,
                &node,
                CompressionCodec::NONE,
                WriteEncryption::None,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap()
            .into_parts()
        };
        let size = fixture["leaf_payload_bytes"].as_u64() as usize;
        let mut objects = BTreeMap::new();
        let mut children = BTreeMap::new();
        for i in 0..fixture["leaf_count"].as_u64() {
            let digit = u8::try_from(i).unwrap();
            let (cid, raw) = encode(DagNode::leaf(vec![digit; size]));
            children.insert(vec![digit], ObjectRef::public(cid.clone()));
            objects.insert(cid, raw);
        }
        let (pin, leaf) = encode(DagNode::leaf(vec![0; size]));
        let (root, raw) = encode(DagNode::Branch(children));
        assert_eq!(root.to_text(), fixture["root_cid"].as_str());
        assert_eq!(pin.to_text(), fixture["pinned_cid"].as_str());
        let initial = (leaf.len() + raw.len()) as u64;
        assert_eq!(initial, fixture["initial_verified_bytes"].as_u64());
        objects.insert(root.clone(), raw);
        let entries = fixture["entries"].arr();
        assert_eq!(entries.len(), objects.len());
        let mut missing = Vec::new();
        let mut manifest = Vec::new();
        for ((cid, bytes), entry) in objects.iter().zip(entries) {
            let entry = entry.obj();
            assert_eq!(cid.to_text(), entry["cid"].as_str());
            assert_eq!(bytes.len() as u64, entry["raw_byte_length"].as_u64());
            let local = *cid == root || *cid == pin;
            assert_eq!(local, entry["initially_local"].as_bool());
            if !local {
                missing.push(cid.clone());
            }
            manifest.push(ManifestEntry::new(cid.clone(), bytes.len() as u64).unwrap());
        }
        let shard = build_shard(
            ShardFormat::DRAFT_V1,
            manifest,
            [root],
            [],
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap();
        assert_eq!(shard.shard_id().to_text(), fixture["shard_id"].as_str());
        assert_eq!(
            shard.manifest().manifest_root().to_text(),
            fixture["manifest_root"].as_str()
        );
        assert_eq!(
            shard.manifest().total_bytes() - initial,
            fixture["requested_bytes"].as_u64()
        );
        Self {
            shard,
            missing,
            raw_len: leaf.len() as u64,
            frame_len: encode_shard_object_stream_frame(&pin, &leaf).len() as u64,
            initial_storage: initial + pin_record_bytes(&pin),
            digest: sha256_hex(&objects.into_values().flatten().collect::<Vec<_>>()),
        }
    }

    fn check_wire(&self, sample: &Row, arm: &str, losses: u64) {
        let pipeline = arm == "multi_provider";
        let stream = arm != "point_pull";
        let id = self.shard.shard_id();
        let manifest = self.shard.manifest();
        let control = GetShardDescriptorRequest::new(id.clone()).encode().len()
            + self.shard.descriptor_bytes().len()
            + GetManifestPageRequest::new(manifest.manifest_root().clone())
                .encode()
                .len()
            + manifest.manifest_metadata_bytes();
        let counts = sample["verified_objects_by_provider"].arr();
        let first = counts[0].as_u64();
        let next = counts[1].as_u64();
        assert!(first > 0);
        assert_eq!(next > 0, pipeline || losses > 0);
        assert_eq!(
            sample["unique_verified_bytes"].as_u64(),
            (first + next) * self.raw_len
        );
        let partial = sample["partial_sent_bytes"].as_u64();
        let received = sample["partial_received_bytes"].as_u64();
        assert_eq!(received > 0, losses > 0);
        assert_eq!(partial > received, losses > 0);
        let reopened = u64::from(losses > 0);
        let open = |cids| {
            GetShardObjectsRequest::from_canonical(id.clone(), cids)
                .unwrap()
                .encode()
                .len() as u64
        };
        let (calls, requests, replies, retry) = if pipeline {
            assert!(sample["concurrent_verified_pull_ns"].as_u64() > 0);
            assert_eq!(sample["interrupted_streams"].as_u64(), losses);
            let a: Vec<_> = self.missing.iter().step_by(2).cloned().collect();
            let b = self.missing.iter().skip(1).step_by(2).cloned().collect();
            // With two interruptions the surviving stream never got to
            // retry the first one's holes. Both partial bodies still count.
            let retried = u64::from(losses == 1);
            assert_eq!(sample["retries"].as_u64(), retried);
            assert_eq!(
                sample["retry_slots_charged"].as_u64(),
                u64::from(losses > 0)
            );
            let resume = if retried == 1 {
                open(a[first as usize..].to_vec())
            } else {
                0
            };
            if retried == 0 {
                assert_eq!(sample["duplicate_body_bytes"].as_u64(), 0);
            }
            (
                2 + retried,
                open(a) + open(b) + resume,
                (first + next) * self.frame_len,
                resume + retried * self.frame_len,
            )
        } else if stream {
            let resume = if losses > 0 {
                open(self.missing[first as usize..].to_vec())
            } else {
                0
            };
            (
                1 + reopened,
                open(self.missing.clone()) + resume,
                (first + next) * self.frame_len,
                resume + reopened * self.frame_len,
            )
        } else {
            let request = GetObjectRequest::new(self.missing[0].clone())
                .encode()
                .len() as u64;
            let calls = first + next + losses;
            (
                calls,
                calls * request,
                (first + next) * self.raw_len,
                losses * request + next * (self.raw_len + request),
            )
        };
        assert_eq!(sample["payload_calls"].as_u64(), calls);
        assert_eq!(
            sample["wire_bytes"].as_u64(),
            control as u64 + requests + replies + partial
        );
        assert_eq!(sample["duplicate_retry_bytes"].as_u64(), retry + partial);
        if losses == 1 {
            let header = if stream {
                self.frame_len - self.raw_len
            } else {
                0
            };
            assert_eq!(sample["duplicate_body_bytes"].as_u64(), partial - header);
        }
    }
}

#[test]
fn paired_transfers_replay_across_processes_and_charge_interrupted_bodies() {
    let temp = TempTestDir::new("transfer");
    let run = |name, pipeline: bool| {
        let path = temp.path(name);
        let result = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .arg("transfer-experiment")
            .args(pipeline.then_some("--pipeline"))
            .args(["--seeds", "1004,1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("transfer-experiment", &result);
        fs::read_to_string(&path).unwrap()
    };
    let controls = TestJson::parse_and_assert_canonical_key_order(&run("controls.json", false));
    let text = run("pair.json", true);
    assert_eq!(text, run("replay.json", true));
    let json = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = json.obj();
    for field in ["fixture", "conditions", "seeds"] {
        assert_eq!(report[field], controls.obj()[field]);
    }
    assert!(!controls.obj().contains_key("pipeline_limits"));
    assert_eq!(
        report["pipeline_limits"].obj()["reader_max_concurrent_outbound"].as_u64(),
        2
    );
    assert_eq!(report["kind"].as_str(), "shard_transfer");
    assert!(report["duplicate_seed_trace_check"].as_bool());
    let fixture = report["fixture"].obj();
    let witness = Witness::rebuild(fixture);
    let requested = fixture["requested_bytes"].as_u64();
    let limits = report["conditions"].obj();
    let mut traces = BTreeSet::new();
    for profile in ["direct", "tor"] {
        let group = report["profiles"].obj()[profile].obj();
        let original = controls.obj()["profiles"].obj()[profile].obj();
        let source = repo_root().join(format!("scenarios/profiles/{profile}.json"));
        assert_eq!(
            group["link_profile_sha256"].as_str(),
            sha256_hex_file(&source)
        );
        for arm in ["point_pull", "single_stream", "multi_provider"] {
            let mut loss_elapsed = 0;
            let mut loss_retry = 0;
            let mut loss_completed = 0;
            for (case, losses) in [("uninterrupted", 0), ("failover", 1), ("exhaustion", 2)] {
                let control = original["cases"].obj()[case].obj();
                let case = group["cases"].obj()[case].obj();
                assert_eq!(case["departures_ms"], control["departures_ms"]);
                assert_eq!(case["departures_ms"].arr().len() as u64, losses);
                let pairs = case["pairs"].arr();
                assert_eq!(pairs.len(), 2);
                let mut slowest = 0;
                let completed = losses < 2 || (profile == "direct" && arm == "multi_provider");
                let interruptions = if completed { losses.min(1) } else { losses };
                for (i, (pair, seed)) in pairs.iter().zip([1004, 1000]).enumerate() {
                    assert_eq!(pair.obj()["seed"].as_u64(), seed);
                    let prior = control["pairs"].arr()[i].obj();
                    assert!(!prior.contains_key("multi_provider"));
                    if arm != "multi_provider" {
                        assert_eq!(prior[arm], pair.obj()[arm]);
                    }
                    let sample = pair.obj()[arm].obj();
                    assert!(traces.insert(sample["trace_fingerprint"].as_str()));
                    witness.check_wire(sample, arm, interruptions);
                    assert!(
                        sample["wire_bytes"].as_u64() <= limits["max_total_wire_bytes"].as_u64()
                    );
                    assert!(sample["retries"].as_u64() <= limits["max_total_retries"].as_u64());
                    assert!(
                        sample["reader_stored_bytes"].as_u64()
                            <= limits["storage_budget_bytes"].as_u64()
                    );
                    let elapsed = sample["elapsed_ns"].as_u64();
                    if losses > 0 {
                        loss_elapsed += elapsed;
                        loss_retry += sample["duplicate_retry_bytes"].as_u64();
                        loss_completed += u64::from(completed);
                    }
                    assert_eq!(sample["durable"].as_bool(), completed);
                    if completed {
                        if losses == 2 {
                            assert!(elapsed < case["departures_ms"].arr()[1].as_u64() * 1_000_000);
                        }
                        assert_eq!(sample["verified_sha256"].as_str(), witness.digest);
                        assert_eq!(sample["verified_completion_ns"].as_u64(), elapsed);
                        assert_eq!(
                            sample["flush_completed_ns"].as_u64(),
                            elapsed + sample["flush_duration_ns"].as_u64()
                        );
                        assert_eq!(sample["useful_verified_bytes"].as_u64(), requested);
                        slowest = slowest.max(elapsed);
                    } else {
                        assert!(sample["verified_sha256"].is_null());
                        assert!(sample["verified_completion_ns"].is_null());
                        assert!(sample["flush_completed_ns"].is_null());
                        assert_eq!(
                            sample["reader_stored_bytes"].as_u64(),
                            witness.initial_storage
                        );
                        assert_eq!(sample["useful_verified_bytes"].as_u64(), 0);
                        assert!(sample["unique_verified_bytes"].as_u64() < requested);
                    }
                }
                let summary = case["summary"].obj()[arm].obj();
                assert_eq!(summary["p95_empty"].as_bool(), !completed);
                if !completed {
                    assert!(summary["p95_verified_completion_ns"].is_null());
                } else {
                    assert_eq!(summary["p95_verified_completion_ns"].as_u64(), slowest);
                }
            }
            let combined = group["source_loss_summary"].obj()[arm].obj();
            assert_eq!(combined["attempts"].as_u64(), 4);
            assert_eq!(
                combined["completion_fraction"].as_f64(),
                loss_completed as f64 / 4.
            );
            assert_eq!(combined["p95_censored"].as_bool(), loss_completed < 4);
            assert!(!combined["p95_empty"].as_bool());
            assert_eq!(combined["duplicate_retry_bytes"].as_u64(), loss_retry);
            let rate = (loss_completed * requested) as f64 * 1e9 / loss_elapsed as f64;
            assert!((combined["useful_verified_bytes_per_second"].as_f64() - rate).abs() < 1e-8);
        }
    }
}

#[test]
fn transfer_rejects_unpaired_inputs() {
    for arg in [
        "holdout",
        "--seeds=90000",
        "--seeds=1000,1000",
        "--vary=bloom",
        "--profile=tor",
        "--pipeline=false",
    ] {
        assert_eq!(
            run_cli(&["transfer-experiment", arg]).status.code(),
            Some(2),
            "{arg}"
        );
    }
    assert_eq!(
        run_cli(&["transfer-experiment", "--pipeline", "--pipeline"])
            .status
            .code(),
        Some(2)
    );
    assert_eq!(
        run_cli(&["filesystem-read", "--pipeline"]).status.code(),
        Some(2)
    );
}
