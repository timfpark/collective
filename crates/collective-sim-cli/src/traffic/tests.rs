use collective_host::{DagNode, encode_dag_node_object};
use collective_object::{CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption};

use super::report::Report;
use super::*;
use crate::config::{LinkProfileConfig, ScenarioManifest};
use crate::dag_workload::generate_dag_leaf_payload;
use crate::json::JsonValue as Json;
use crate::runner::{Experiment, run_single_seed, run_single_seed_inner};
use crate::scorecard::SeedRunResult;

fn replay(manifest: &str, uplink_bps: u64) -> (SeedRunResult, Ledger, Json) {
    let scenario = ScenarioManifest::parse_str(manifest).unwrap();
    let profile = LinkProfileConfig::parse_str(&format!(
        r#"{{
        "schema_version":1, "name":"direct", "transport_mode":"direct",
        "default_link":{{"preset":"ideal", "base_rtt_ms":10, "uplink_bps":{uplink_bps}}}
    }}"#
    ))
    .unwrap();
    let probe = Probe::default();
    let result = run_single_seed_inner(
        &scenario,
        &profile,
        451,
        None,
        Some(Experiment::Traffic(&probe)),
        false,
    )
    .unwrap();
    assert_eq!(result, run_single_seed(&scenario, &profile, 451).unwrap());
    let ledger = std::mem::take(&mut *probe.ledger());
    let json = Report::checked(&ledger, &result)
        .unwrap()
        .json(&ledger, &result);
    (result, ledger, json)
}

fn single_leaf_lengths() -> (u64, u64) {
    let (cid, raw) = encode_dag_node_object(
        &DagNode::leaf(generate_dag_leaf_payload(0, 0, 512)),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap()
    .into_parts();
    (
        GetObjectRequest::new(cid).encode().len() as u64,
        raw.len() as u64,
    )
}

fn value<'a>(mut node: &'a Json, path: &[&str]) -> &'a Json {
    for &key in path {
        node = &node.as_object().unwrap()[key];
    }
    node
}

#[test]
fn traffic_concurrent_read_and_repair_fetch_the_same_object_on_one_host() {
    let (result, ledger, json) = replay(
        r#"{
        "schema_version":1, "name":"concurrent", "tie_breaking":"chaos",
        "windows":{"warmup_ms":100, "measurement_ms":1000, "read_timeout_ms":500},
        "hosts":{"count":3, "storage_budget_bytes":65536, "reader_initial_cache":"empty",
                 "peer_order":"configured", "cache_policy":"disabled"},
        "dag":{"depth":0, "leaf_bytes":512, "initial_replica_hosts":[1]},
        "replication":{"k_target":2, "reconcile_interval_ms":100, "initial_jitter_max_ms":0,
                       "wake_jitter_max_ms":0, "announce_initial_roots":false},
        "departures":[{"at_ms":100, "hosts":[0], "repair_horizon_ms":800}],
        "workload":{"requests":[{"at_ms":190, "reader_host":2, "leaf_index":0}]}
    }"#,
        80_000,
    );
    assert!(result.stage2.departures[0].recovery_completed);
    let gets: Vec<_> = ledger
        .attempts
        .iter()
        .filter(|a| a.op == OP_GET_OBJECT && a.outcome == Outcome::Ok)
        .collect();
    assert_eq!(gets.len(), 2);
    assert_eq!(gets[0].caller, gets[1].caller);
    assert!(gets[1].start_ns < gets[0].end_ns.unwrap());
    assert!(gets[1].duplicate_of.is_some() && gets[1].retry_of.is_none());
    let (request, reply) = single_leaf_lengths();
    for purpose in ["user_read", "maintenance_repair"] {
        let bill = value(&json, &["repair_window", "by_category", purpose])
            .as_object()
            .unwrap();
        assert_eq!(bill["sender_only_bytes"], Json::uint(request + reply));
        assert_eq!(
            bill["honest_interface_bytes"],
            Json::uint(2 * (request + reply))
        );
    }
    assert_eq!(
        result.opening_speed.total_honest_read_wire_bytes,
        request + reply
    );
}

#[test]
fn traffic_retry_silent_drop_negative_lookup_and_corrupt_reply_are_charged_once() {
    let (result, ledger, json) = replay(
        r#"{
        "schema_version":1, "name":"retry",
        "windows":{"measurement_ms":1000, "read_timeout_ms":500},
        "hosts":{"count":2, "storage_budget_bytes":65536, "reader_initial_cache":"empty",
                 "peer_order":"configured", "hostile_peer_placement":"first",
                 "request_timeout_ms":30, "max_retries_per_peer":1},
        "hostile_peers":[{"count":1,"behavior":"silent_drop"},
                         {"count":1,"behavior":"corrupt_bytes","seed_objects":false},
                         {"count":1,"behavior":"corrupt_bytes"}],
        "dag":{"depth":0, "leaf_bytes":512},
        "workload":{"requests":[{"at_ms":0, "reader_host":1, "leaf_index":0}]}
    }"#,
        0,
    );
    let (request, reply) = single_leaf_lengths();
    assert_eq!(result.opening_speed.verified_complete_reads, 1);
    let attempts = &ledger.attempts;
    assert_eq!(attempts.len(), 5);
    for dropped in &attempts[..2] {
        let s = dropped.last.unwrap();
        assert_eq!(s.caller_wire.tx_bytes, request);
        assert_eq!(s.responder_wire.total_wire_bytes(), 0);
    }
    assert_eq!(attempts[1].retry_of, Some(0));
    assert_eq!(
        attempts[2].outcome,
        Outcome::Error(TransportError::NotFound)
    );
    assert_eq!(attempts[2].last.unwrap().responder_wire.rx_bytes, request);
    assert_eq!(attempts[3].outcome, Outcome::IntegrityMismatch);
    assert_eq!(attempts[4].outcome, Outcome::Ok);
    let bill = value(&json, &["whole", "total"]).as_object().unwrap();
    assert_eq!(
        bill["sender_only_bytes"],
        Json::uint(5 * request + 2 * reply)
    );
    assert_eq!(
        bill["network_rx_bytes"],
        Json::uint(3 * request + 2 * reply)
    );
    assert_eq!(bill["honest_egress_bytes"], Json::uint(5 * request + reply));
    assert_eq!(
        bill["honest_ingress_bytes"],
        Json::uint(request + 2 * reply)
    );
    assert_eq!(
        value(&json, &["whole", "retry", "sender_only_bytes"]),
        &Json::uint(request)
    );
    assert_eq!(
        value(&json, &["whole", "failed", "sender_only_bytes"]),
        &Json::uint(4 * request + reply)
    );
}

#[test]
fn traffic_edit_fetch_precedes_commit_and_concurrent_reader_is_not_edit_cost() {
    let (result, ledger, json) = replay(
        r#"{
        "schema_version":1, "name":"edit-fetch",
        "windows":{"measurement_ms":1500, "read_timeout_ms":500},
        "hosts":{"count":3, "storage_budget_bytes":65536, "reader_initial_cache":"empty",
                 "peer_order":"configured"},
        "dag":{"depth":1, "fan_out":2, "leaf_bytes":512},
        "replication":{"enabled":false, "k_target":2},
        "edits":[{"at_ms":100, "convergence_deadline_ms":500, "editor_host":1, "leaf_index":0,
                  "allow_remote_fetch":true, "allow_concurrent_reads":true, "announce":false}],
        "workload":{"requests":[{"at_ms":200, "reader_host":2, "leaf_index":0}]}
    }"#,
        0,
    );
    let edit = &result.stage2.edits[0];
    let commit = edit.t_edit_ns.unwrap();
    assert!(
        ledger
            .attempts
            .iter()
            .any(|a| a.origin == Origin::Edit(0) && a.start_ns < commit)
    );
    assert!(
        ledger
            .attempts
            .iter()
            .any(|a| matches!(a.origin, Origin::Read { .. })
                && a.start_ns > commit
                && a.start_ns < edit.deadline_ns.unwrap())
    );
    assert!(
        value(
            &json,
            &[
                "measurement",
                "by_category",
                "incremental_edit",
                "sender_only_bytes"
            ]
        )
        .as_u64()
        .unwrap()
            > 0
    );
    assert_eq!(edit.bytes_sent_per_edit, 0);
}

#[test]
fn traffic_cancelled_read_is_split_at_warmup_and_overlapping_waves() {
    let (mut result, ledger, json) = replay(
        r#"{
        "schema_version":1, "name":"interrupted",
        "windows":{"warmup_ms":55, "measurement_ms":200, "read_timeout_ms":80},
        "hosts":{"count":4, "storage_budget_bytes":65536, "reader_initial_cache":"empty",
                 "peer_order":"configured", "request_timeout_ms":150},
        "dag":{"depth":0, "leaf_bytes":512},
        "departures":[{"at_ms":50, "hosts":[2], "repair_horizon_ms":20},
                      {"at_ms":60, "hosts":[3], "repair_horizon_ms":15}],
        "workload":{"requests":[{"at_ms":0, "reader_host":1, "leaf_index":0}]}
    }"#,
        8_000,
    );
    // 1 B/ms, 5 ms propagation per leg. Cancel at 80 ms. The read
    // crosses both waves but contributes nothing to eligible reads.
    assert_eq!(ledger.attempts.len(), 1);
    assert_eq!(
        ledger.attempts[0].outcome,
        Outcome::Error(TransportError::Cancelled)
    );
    assert_eq!(result.opening_speed.total_honest_read_wire_bytes, 0);
    for (period, tx, rx) in [
        ("whole", 75, 70),
        ("warmup", 50, 45),
        ("measurement", 25, 25),
        ("repair_window", 20, 20),
        ("steady_state", 5, 5),
    ] {
        let read = value(&json, &[period, "by_category", "user_read"])
            .as_object()
            .unwrap();
        assert_eq!(read["honest_egress_bytes"], Json::uint(tx));
        assert_eq!(read["honest_ingress_bytes"], Json::uint(rx));
    }
    result.stage2.departures[0]
        .repair_window_wire
        .payload_rx_bytes += 1;
    assert!(Report::checked(&ledger, &result).is_err());
}
