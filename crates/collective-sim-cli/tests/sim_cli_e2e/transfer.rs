use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;

use collective_host::{
    GetManifestPageRequest, GetObjectRequest, GetShardDescriptorRequest, GetShardObjectsRequest,
    encode_shard_object_stream_frame,
};
use collective_object::{
    BuiltShard, Cid, CompressionCodec, FormatPolicy, ManifestEntry, ObjectBounds, ShardBounds,
    ShardFormat, WriteEncryption, build_shard, encode_object,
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
        let encode = |links: &[Cid], bytes: &[u8]| {
            encode_object(
                links,
                bytes,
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
        for i in 0..fixture["leaf_count"].as_u64() {
            let (cid, raw) = encode(&[], &vec![i as u8; size]);
            objects.insert(cid, raw);
        }
        let (pin, leaf) = encode(&[], &vec![0; size]);
        let links: Vec<_> = objects.keys().cloned().collect();
        let (root, raw) = encode(&links, fixture["id"].as_str().as_bytes());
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

    fn check_wire(&self, sample: &Row, stream: bool, losses: u64) {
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
        assert_eq!(next > 0, losses > 0);
        assert_eq!(
            sample["unique_verified_bytes"].as_u64(),
            (first + next) * self.raw_len
        );
        let partial = sample["partial_sent_bytes"].as_u64();
        let received = sample["partial_received_bytes"].as_u64();
        assert_eq!(received > 0, losses > 0);
        assert_eq!(partial > received, losses > 0);
        let reopened = u64::from(losses > 0);
        let (calls, requests, replies, retry) = if stream {
            let open = |start| {
                GetShardObjectsRequest::from_canonical(id.clone(), self.missing[start..].to_vec())
                    .unwrap()
                    .encode()
                    .len() as u64
            };
            let resume = if losses > 0 { open(first as usize) } else { 0 };
            (
                1 + reopened,
                open(0) + resume,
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
    let run = |name| {
        let path = temp.path(name);
        let result = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["transfer-experiment", "--seeds", "1004,1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("transfer-experiment", &result);
        fs::read_to_string(&path).unwrap()
    };
    let text = run("pair.json");
    assert_eq!(text, run("replay.json"));
    let json = TestJson::parse_and_assert_canonical_key_order(&text);
    let report = json.obj();
    assert_eq!(report["kind"].as_str(), "shard_transfer");
    assert!(report["duplicate_seed_trace_check"].as_bool());
    let fixture = report["fixture"].obj();
    let witness = Witness::rebuild(fixture);
    let requested = fixture["requested_bytes"].as_u64();
    let limits = report["conditions"].obj();
    let mut traces = BTreeSet::new();
    for profile in ["direct", "tor"] {
        let group = report["profiles"].obj()[profile].obj();
        let source = repo_root().join(format!("scenarios/profiles/{profile}.json"));
        assert_eq!(
            group["link_profile_sha256"].as_str(),
            sha256_hex_file(&source)
        );
        for arm in ["point_pull", "single_stream"] {
            let mut loss_elapsed = 0;
            let mut loss_retry = 0;
            for (case, losses) in [("uninterrupted", 0), ("failover", 1), ("exhaustion", 2)] {
                let case = group["cases"].obj()[case].obj();
                assert_eq!(case["departures_ms"].arr().len() as u64, losses);
                let pairs = case["pairs"].arr();
                assert_eq!(pairs.len(), 2);
                let mut slowest = 0;
                for (pair, seed) in pairs.iter().zip([1004, 1000]) {
                    assert_eq!(pair.obj()["seed"].as_u64(), seed);
                    let sample = pair.obj()[arm].obj();
                    assert!(traces.insert(sample["trace_fingerprint"].as_str()));
                    witness.check_wire(sample, arm == "single_stream", losses);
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
                    }
                    assert_eq!(sample["durable"].as_bool(), losses < 2);
                    if losses < 2 {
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
                assert_eq!(summary["p95_empty"].as_bool(), losses == 2);
                if losses == 2 {
                    assert!(summary["p95_verified_completion_ns"].is_null());
                } else {
                    assert_eq!(summary["p95_verified_completion_ns"].as_u64(), slowest);
                }
            }
            let combined = group["source_loss_summary"].obj()[arm].obj();
            assert_eq!(combined["attempts"].as_u64(), 4);
            assert_eq!(combined["completion_fraction"].as_f64(), 0.5);
            assert!(combined["p95_censored"].as_bool());
            assert!(!combined["p95_empty"].as_bool());
            assert_eq!(combined["duplicate_retry_bytes"].as_u64(), loss_retry);
            let rate = (2 * requested) as f64 * 1e9 / loss_elapsed as f64;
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
    ] {
        assert_eq!(
            run_cli(&["transfer-experiment", arg]).status.code(),
            Some(2),
            "{arg}"
        );
    }
}
