//! Quiet-background DAG edit scheduling, preparation separation, corrupt copy
//! fallback, and Dimension 4 Edit Cost runner tests.

use collective_host::DagNode;
use collective_object::ObjectRef;

use crate::stage2::{ActiveEdition, LogicalLeafEntry};

use crate::runner::lifecycle::{
    collect_visible_member_cids_from_observer, resolve_dag_leaf_path,
    validate_committed_edit_not_noop,
};
use crate::runner::*;
#[test]
fn slow_link_in_flight_read_crossing_quiet_edit_window_is_blocked() {
    let slow_profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "slow-direct",
            "transport_mode": "direct",
            "default_link": {
                "preset": "home_broadband",
                "base_rtt_ms": 1500
            }
        }"#,
    )
    .expect("valid slow profile");

    // Programmatically bypass JSON validation to verify runtime quiet-window
    // enforcement when a slow-link remote read starts before t_edit and is
    // still in flight at t_edit.
    let mut manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "slow-link-quiet-edit-runtime",
            "windows": { "warmup_ms": 500, "measurement_ms": 10000, "read_timeout_ms": 4000 },
            "hosts": {
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 3000
            },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
            "edits": [{
                "at_ms": 2000,
                "convergence_deadline_ms": 3000,
                "editor_host": 0,
                "leaf_index": 0,
                "allow_concurrent_reads": true
            }],
            "workload": {
                "requests": [{ "at_ms": 1800, "reader_host": 1, "leaf_index": 1 }]
            }
        }"#,
    )
    .expect("valid manifest with allow_concurrent_reads=true");
    manifest.edits[0].allow_concurrent_reads = false;

    let err = run_single_seed(&manifest, &slow_profile, 202)
        .expect_err("runtime quiet-window guard must reject active read at t_edit");
    assert!(err.to_string().contains("in-flight read attempt"));
}

#[test]
fn remote_fetching_edit_separates_preparation_handles_pending_at_t_end_and_serializes_delayed_sequence()
 {
    let slow_profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "slow-direct",
            "transport_mode": "direct",
            "default_link": {
                "preset": "home_broadband",
                "base_rtt_ms": 800
            }
        }"#,
    )
    .expect("valid slow profile");

    // 1. Remote-fetching editor whose fetch crosses scheduled_at + W_edit_max:
    // commit happens after 1000 + 400 = 1400ms; wire baseline is taken at
    // commit (excluding preparatory fetch bytes), and propagation deadline
    // is commit_at + 400ms rather than leaking through t_end.
    let cross_deadline = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "remote-edit-crosses-deadline",
            "windows": { "warmup_ms": 500, "measurement_ms": 9500, "read_timeout_ms": 4000 },
            "hosts": {
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 4000
            },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
            "replication": { "enabled": false, "k_target": 2 },
            "edits": [{
                "at_ms": 1000,
                "convergence_deadline_ms": 400,
                "editor_host": 1,
                "leaf_index": 0,
                "allow_remote_fetch": true,
                "announce": false
            }]
        }"#,
    )
    .expect("valid manifest");

    let res_cross = run_single_seed(&cross_deadline, &slow_profile, 303)
        .expect("crossing-deadline remote edit should run cleanly");
    assert_eq!(res_cross.stage2.edits.len(), 1);
    let e0 = &res_cross.stage2.edits[0];
    assert!(e0.committed);
    assert_eq!(e0.scheduled_at_ns, 1_000_000_000);
    let commit_ns = e0.t_edit_ns.expect("committed edit must have t_edit_ns");
    assert!(
        commit_ns > 1_400_000_000,
        "remote fetch on 800ms RTT link must commit after scheduled deadline (got {commit_ns}ns)"
    );
    assert_eq!(e0.deadline_ns, Some(commit_ns + 400_000_000));
    assert!(!e0.converged);
    // Preparatory remote fetch traffic happened before commit; post-commit
    // propagation with replication disabled and announce=false sends 0 bytes.
    assert_eq!(e0.bytes_sent_per_edit, 0);
    assert!(res_cross.total_honest_tx_bytes > 0);

    // 2. Remote-fetching editor whose fetch remains pending at t_end:
    // must be explicitly accounted for in stage2.edits as uncommitted.
    let pending_at_end = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "remote-edit-pending-at-end",
            "windows": { "warmup_ms": 500, "measurement_ms": 1000, "read_timeout_ms": 500 },
            "hosts": {
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 5000
            },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
            "replication": { "enabled": false, "k_target": 2 },
            "edits": [{
                "at_ms": 1000,
                "convergence_deadline_ms": 400,
                "editor_host": 1,
                "leaf_index": 0,
                "allow_remote_fetch": true
            }]
        }"#,
    )
    .expect("valid manifest");

    let res_pending = run_single_seed(&pending_at_end, &slow_profile, 303)
        .expect("pending-at-t_end remote edit should not error");
    assert_eq!(res_pending.stage2.edits.len(), 1);
    let ep = &res_pending.stage2.edits[0];
    assert!(!ep.committed);
    assert!(!ep.converged);
    assert_eq!(ep.t_edit_ns, None);
    assert_eq!(ep.new_root_cid, None);
    assert_eq!(ep.bytes_sent_per_edit, 0);

    // 3. Delayed first remote-fetching editor followed by a second edit:
    // edits[0] commits after edits[1].at_ms, yet edits are serialized in
    // strict R0 -> R1 -> R2 order with non-overlapping windows and accurate
    // edition_retirements lookup by edition index.
    let delayed_sequence = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "delayed-first-editor-sequence",
            "windows": { "warmup_ms": 500, "measurement_ms": 15500, "read_timeout_ms": 4000 },
            "hosts": {
                "count": 3,
                "storage_budget_bytes": 2097152,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 4000
            },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
            "replication": {
                "k_target": 2,
                "reconcile_interval_ms": 1200,
                "initial_jitter_max_ms": 200,
                "participating_hosts": [0, 2],
                "warmup_convergence_ms": 500
            },
            "edits": [
                {
                    "at_ms": 1000,
                    "convergence_deadline_ms": 600,
                    "editor_host": 1,
                    "leaf_index": 0,
                    "allow_remote_fetch": true,
                    "announce": false
                },
                {
                    "at_ms": 1700,
                    "convergence_deadline_ms": 3000,
                    "editor_host": 0,
                    "leaf_index": 1,
                    "allow_remote_fetch": true
                }
            ],
            "edition_retirements": [
                {
                    "at_ms": 12000,
                    "edition": 1,
                    "mode": "unpin_only"
                }
            ]
        }"#,
    )
    .expect("valid delayed-sequence manifest");

    let res_seq = run_single_seed(&delayed_sequence, &slow_profile, 303)
        .expect("delayed sequential edits should succeed");
    assert_eq!(res_seq.stage2.edits.len(), 2);
    let seq0 = &res_seq.stage2.edits[0];
    let seq1 = &res_seq.stage2.edits[1];
    assert!(seq0.committed && seq1.committed);
    assert_eq!(seq0.edition_index, Some(1));
    assert_eq!(seq1.edition_index, Some(2));
    assert_eq!(
        seq1.previous_root_cid, seq0.new_root_cid,
        "second edit must chain onto first edit's committed root (R0 -> R1 -> R2)"
    );
    let seq0_end = seq0
        .t_propagated_ns
        .unwrap_or_else(|| seq0.deadline_ns.expect("committed deadline"));
    assert!(
        seq1.t_edit_ns.unwrap() >= seq0_end,
        "second edit must not overlap first edit's propagation window"
    );
    assert_eq!(res_seq.stage2.edition_retirements.len(), 1);
    assert!(
        res_seq.stage2.edition_retirements[0]
            .retired_roots
            .contains(seq0.new_root_cid.as_ref().unwrap()),
        "retirement of edition 1 must target edits[0]'s committed root"
    );
}

#[test]
fn delayed_quiet_edit_rejects_reads_active_at_commit_or_starting_during_shifted_window() {
    let slow_profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "slow-direct",
            "transport_mode": "direct",
            "default_link": {
                "preset": "home_broadband",
                "base_rtt_ms": 800
            }
        }"#,
    )
    .expect("valid slow profile");

    // 1. Read scheduled after nominal window [1000, 1400] at 1500ms passes
    // static JSON validation, yet is still active when the slow remote-
    // fetching edit actually commits after 1400ms.
    let active_at_delayed_commit = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "delayed-edit-active-read-at-commit",
            "windows": { "warmup_ms": 500, "measurement_ms": 9500, "read_timeout_ms": 4000 },
            "hosts": {
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 4000
            },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
            "replication": { "enabled": false, "k_target": 2 },
            "edits": [{
                "at_ms": 1000,
                "convergence_deadline_ms": 400,
                "editor_host": 1,
                "leaf_index": 0,
                "allow_remote_fetch": true,
                "announce": false
            }],
            "workload": {
                "requests": [{ "at_ms": 1500, "reader_host": 2, "leaf_index": 1 }]
            }
        }"#,
    )
    .expect("nominal schedule passes static validation");

    let err_active = run_single_seed(&active_at_delayed_commit, &slow_profile, 303)
        .expect_err("read active at delayed commit must be rejected");
    assert!(
        err_active.to_string().contains("in-flight read attempt"),
        "unexpected error: {err_active}"
    );

    // 2. Read scheduled after nominal window [1000, 1400] that starts
    // strictly during the shifted committed propagation window.
    let baseline_edit = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "delayed-edit-baseline",
            "windows": { "warmup_ms": 500, "measurement_ms": 9500, "read_timeout_ms": 4000 },
            "hosts": {
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 4000
            },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
            "replication": { "enabled": false, "k_target": 2 },
            "edits": [{
                "at_ms": 1000,
                "convergence_deadline_ms": 400,
                "editor_host": 1,
                "leaf_index": 0,
                "allow_remote_fetch": true,
                "announce": false
            }]
        }"#,
    )
    .expect("valid baseline manifest");
    let baseline_res =
        run_single_seed(&baseline_edit, &slow_profile, 303).expect("baseline edit succeeds");
    let commit_ns = baseline_res.stage2.edits[0]
        .t_edit_ns
        .expect("baseline edit must commit");
    let read_in_shifted_window_ns = commit_ns + 100_000_000;

    let start_in_shifted_window = ScenarioManifest::parse_str(&format!(
        r#"{{
            "schema_version": 1,
            "name": "delayed-edit-read-in-shifted-window",
            "windows": {{ "warmup_ms": 500, "measurement_ms": 9500, "read_timeout_ms": 4000 }},
            "hosts": {{
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 4000
            }},
            "dag": {{ "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] }},
            "replication": {{ "enabled": false, "k_target": 2 }},
            "edits": [{{
                "at_ms": 1000,
                "convergence_deadline_ms": 400,
                "editor_host": 1,
                "leaf_index": 0,
                "allow_remote_fetch": true,
                "announce": false
            }}],
            "workload": {{
                "requests": [{{ "at_ns": {read_in_shifted_window_ns}, "reader_host": 2, "leaf_index": 1 }}]
            }}
        }}"#
    ))
    .expect("shifted read passes static validation");

    let err_shifted = run_single_seed(&start_in_shifted_window, &slow_profile, 303)
        .expect_err("read starting inside shifted propagation window must be rejected");
    assert!(
        err_shifted.to_string().contains("active quiet edit[0]"),
        "unexpected error: {err_shifted}"
    );

    // 3. Delayed sequential second edit: edits[0]'s slow remote fetch shifts
    // edits[1]'s propagation window past its nominal [1700ms, 2100ms] range;
    // a read starting during edits[1]'s shifted window must be rejected.
    let delayed_seq_baseline = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "delayed-seq-quiet-baseline",
            "windows": { "warmup_ms": 500, "measurement_ms": 12000, "read_timeout_ms": 4000 },
            "hosts": {
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 4000
            },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
            "replication": { "enabled": false, "k_target": 2 },
            "edits": [
                {
                    "at_ms": 1000,
                    "convergence_deadline_ms": 400,
                    "editor_host": 1,
                    "leaf_index": 0,
                    "allow_remote_fetch": true,
                    "announce": false
                },
                {
                    "at_ms": 1700,
                    "convergence_deadline_ms": 400,
                    "editor_host": 1,
                    "leaf_index": 1,
                    "allow_remote_fetch": true,
                    "announce": false
                }
            ]
        }"#,
    )
    .expect("valid delayed sequential baseline");
    let seq_res = run_single_seed(&delayed_seq_baseline, &slow_profile, 303)
        .expect("delayed sequential baseline succeeds");
    let edit1_commit_ns = seq_res.stage2.edits[1]
        .t_edit_ns
        .expect("second edit must commit");
    let read_in_edit1_window_ns = edit1_commit_ns + 100_000_000;
    assert!(
        read_in_edit1_window_ns > 2_100_000_000,
        "second edit window must be shifted beyond nominal [1700ms, 2100ms]"
    );

    let delayed_seq_conflict = ScenarioManifest::parse_str(&format!(
        r#"{{
            "schema_version": 1,
            "name": "delayed-seq-quiet-conflict",
            "windows": {{ "warmup_ms": 500, "measurement_ms": 12000, "read_timeout_ms": 4000 }},
            "hosts": {{
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 4000
            }},
            "dag": {{ "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] }},
            "replication": {{ "enabled": false, "k_target": 2 }},
            "edits": [
                {{
                    "at_ms": 1000,
                    "convergence_deadline_ms": 400,
                    "editor_host": 1,
                    "leaf_index": 0,
                    "allow_remote_fetch": true,
                    "announce": false
                }},
                {{
                    "at_ms": 1700,
                    "convergence_deadline_ms": 400,
                    "editor_host": 1,
                    "leaf_index": 1,
                    "allow_remote_fetch": true,
                    "announce": false
                }}
            ],
            "workload": {{
                "requests": [{{ "at_ns": {read_in_edit1_window_ns}, "reader_host": 2, "leaf_index": 0 }}]
            }}
        }}"#
    ))
    .expect("read after nominal edits[1] window passes static validation");

    let err_seq = run_single_seed(&delayed_seq_conflict, &slow_profile, 303)
        .expect_err("read starting inside delayed edits[1] shifted window must be rejected");
    assert!(
        err_seq.to_string().contains("active quiet edit[1]"),
        "unexpected error: {err_seq}"
    );
}

#[test]
fn corrupt_durable_copy_never_satisfies_warmup_repair_or_edit_convergence_in_either_host_order() {
    use crate::stage2::WireByteSplit;
    use collective_object::{
        CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption, encode_object,
    };

    let encode = |links: &[Cid], payload: &[u8]| {
        let mut sorted = links.to_vec();
        sorted.sort();
        let enc = encode_object(
            &sorted,
            payload,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .expect("encode");
        (enc.cid().clone(), Arc::<[u8]>::from(enc.raw_bytes()))
    };

    let (leaf_v0_cid, leaf_v0_raw) = encode(&[], &vec![b'a'; 2048]);
    let (root_v0_cid, root_v0_raw) = encode(std::slice::from_ref(&leaf_v0_cid), b"root-v0");
    let (leaf_v1_cid, leaf_v1_raw) = encode(&[], &vec![b'b'; 2048]);
    let (root_v1_cid, root_v1_raw) = encode(std::slice::from_ref(&leaf_v1_cid), b"root-v1");

    let mut surviving_bytes_by_order = Vec::new();
    let mut durable_integrals_by_order = Vec::new();

    for (corrupt_idx, healthy_idx) in [(0u64, 1u64), (1u64, 0u64)] {
        // Sub-case A: One corrupt copy + one healthy copy blocks warmup,
        // edit convergence, and departure repair; an unflushed repair leaves
        // them blocked; flushing the repair unblocks all three at exact t_flush.
        let mut sim = Simulator::new(SimConfig::new(6200 + corrupt_idx));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..3u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }

        // Seed hosts 0 and 1 with flushed v0 and v1 objects, then corrupt
        // both leaf copies on `corrupt_idx`.
        for idx in [0u64, 1u64] {
            let s = stores[&HostId::new(idx)].clone();
            let objs = vec![
                (root_v0_cid.clone(), Arc::clone(&root_v0_raw)),
                (leaf_v0_cid.clone(), Arc::clone(&leaf_v0_raw)),
                (root_v1_cid.clone(), Arc::clone(&root_v1_raw)),
                (leaf_v1_cid.clone(), Arc::clone(&leaf_v1_raw)),
            ];
            sim.block_on(async move {
                for (c, r) in objs {
                    s.put_object(&c, r).await.unwrap();
                }
                s.flush().await.unwrap();
            })
            .unwrap();
        }

        let corrupt_host = HostId::new(corrupt_idx);
        let healthy_host = HostId::new(healthy_idx);
        let durable_before_corrupt = stores[&corrupt_host].usage_snapshot().durable_bytes();
        assert!(stores[&corrupt_host].corrupt_stored_object(&leaf_v0_cid));
        assert!(stores[&corrupt_host].corrupt_stored_object(&leaf_v1_cid));
        // Corrupt physical bytes stay in LocalStore durable accounting until repaired.
        assert_eq!(
            stores[&corrupt_host].usage_snapshot().durable_bytes(),
            durable_before_corrupt,
            "corrupt physical bytes must remain in storage accounting"
        );

        let obs = Stage2Observer::new(stores.clone(), transports, true, 2, 10_000);
        obs.register_initial_edition(
            ActiveEdition {
                edition_index: 0,
                root_ref: ObjectRef::public(root_v0_cid.clone()),
                envelope_cid: None,
                leaf_entries: vec![LogicalLeafEntry {
                    cid: leaf_v0_cid.clone(),
                    leaf_position: 0,
                    revision: 0,
                    logical_bytes: 2048,
                    path_cids: vec![root_v0_cid.clone(), leaf_v0_cid.clone()],
                }],
                leaf_paths: vec![],
                leaf_payloads: vec![],
                member_cids: BTreeSet::from([root_v0_cid.clone(), leaf_v0_cid.clone()]),
                retired: false,
                in_u_corpus: true,
            },
            0,
        );
        obs.on_host_flushed(healthy_host, 500);

        // Commit edit v1 at t = 1_000 (k_target = 2, deadline = 8_000).
        let edit_sig = CancellationToken::new();
        obs.register_scheduled_edit(0, 1_000, false, healthy_host, 2, vec![0]);
        obs.commit_edit_edition(
            0,
            1_000,
            8_000,
            root_v0_cid.clone(),
            ActiveEdition {
                edition_index: 1,
                root_ref: ObjectRef::public(root_v1_cid.clone()),
                envelope_cid: None,
                leaf_entries: vec![LogicalLeafEntry {
                    cid: leaf_v1_cid.clone(),
                    leaf_position: 0,
                    revision: 1,
                    logical_bytes: 2048,
                    path_cids: vec![root_v1_cid.clone(), leaf_v1_cid.clone()],
                }],
                leaf_paths: vec![],
                leaf_payloads: vec![],
                member_cids: BTreeSet::from([root_v1_cid.clone(), leaf_v1_cid.clone()]),
                retired: false,
                in_u_corpus: true,
            },
            vec![root_v1_cid.clone(), leaf_v1_cid.clone()],
            (root_v1_raw.len() + leaf_v1_raw.len()) as u64,
            WireByteSplit::default(),
            edit_sig.clone(),
        );
        assert!(
            !edit_sig.is_cancelled(),
            "corrupt flushed copy must not satisfy edit convergence (corrupt_idx={corrupt_idx})"
        );

        // Depart Host 2 at t = 2_000 (leaves Host 0 and Host 1: 1 healthy + 1 corrupt).
        sim.depart_host(HostId::new(2)).unwrap();
        obs.begin_departure_wave(0, 2_000, 6_000, 2, &[HostId::new(2)], false)
            .expect("departure begins");

        // Unflushed repair on corrupt_host at t = 3_000 must NOT satisfy warmup,
        // edit convergence, or departure repair!
        let s_corrupt = stores[&corrupt_host].clone();
        let (l0c, l0r, l1c, l1r) = (
            leaf_v0_cid.clone(),
            Arc::clone(&leaf_v0_raw),
            leaf_v1_cid.clone(),
            Arc::clone(&leaf_v1_raw),
        );
        sim.block_on(async move {
            s_corrupt.put_object(&l0c, l0r).await.unwrap();
            s_corrupt.put_object(&l1c, l1r).await.unwrap();
            // Deliberately NO flush() yet!
        })
        .unwrap();
        obs.on_host_flushed(healthy_host, 3_000);
        assert!(
            !edit_sig.is_cancelled(),
            "unflushed repair must not satisfy edit convergence"
        );

        // Flush the repair at t = 4_000 -> warmup, edit, and repair ALL converge at 4_000!
        let s_flush = stores[&corrupt_host].clone();
        sim.block_on(async move { s_flush.flush().await.unwrap() })
            .unwrap();
        obs.on_host_flushed(corrupt_host, 4_000);
        assert!(
            edit_sig.is_cancelled(),
            "flushed repair must unblock edit convergence"
        );

        obs.finalize_departure_wave(0, 8_000).unwrap();
        let tel = obs
            .finish(0, 8_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        assert!(tel.replication.initial_converged);
        assert_eq!(tel.replication.t_initial_converged_ns, Some(4_000));
        assert_eq!(tel.edits[0].t_propagated_ns, Some(4_000));
        assert!(tel.edits[0].converged);

        let dep = &tel.departures[0];
        assert_eq!(dep.pre_depart_bytes, 4096);
        assert_eq!(dep.verifiable_surviving_bytes, 4096);
        assert_eq!(dep.t_safe_k2_ns, Some(4_000));
        assert_eq!(dep.t_restored_ns, Some(4_000));
        assert_eq!(dep.recovery_time_ns, Some(2_000));
        assert_eq!(dep.time_below_k2_ns, Some(2_000));
        assert!(dep.recovery_completed);
        // At t = 2_000 (before flush), both leaves had only 1 valid replica!
        assert_eq!(dep.replica_timeline[0].min_recoverable_replicas, 1);
        assert_eq!(dep.replica_timeline[0].objects_below_k2, 2);

        // Sub-case B: Unrepaired corrupt copy yields exact 1 valid replica,
        // unrecovered k=2, identical surviving bytes, and retains corrupt physical
        // bytes in storage accounting in BOTH host orders.
        let mut sim_b = Simulator::new(SimConfig::new(6210 + corrupt_idx));
        let mut stores_b = BTreeMap::new();
        let mut transports_b = BTreeMap::new();
        for idx in 0..3u64 {
            let ctx = sim_b
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            stores_b.insert(ctx.host_id(), ctx.store().clone());
            transports_b.insert(ctx.host_id(), ctx.transport().clone());
        }
        for idx in [0u64, 1u64] {
            let s = stores_b[&HostId::new(idx)].clone();
            let (rc, rr, lc, lr) = (
                root_v0_cid.clone(),
                Arc::clone(&root_v0_raw),
                leaf_v0_cid.clone(),
                Arc::clone(&leaf_v0_raw),
            );
            sim_b
                .block_on(async move {
                    s.put_object(&rc, rr).await.unwrap();
                    s.put_object(&lc, lr).await.unwrap();
                    s.flush().await.unwrap();
                })
                .unwrap();
        }
        assert!(stores_b[&HostId::new(corrupt_idx)].corrupt_stored_object(&leaf_v0_cid));
        let obs_b = Stage2Observer::new(stores_b, transports_b, true, 2, 5_000);
        obs_b.register_initial_edition(
            ActiveEdition {
                edition_index: 0,
                root_ref: ObjectRef::public(root_v0_cid.clone()),
                envelope_cid: None,
                leaf_entries: vec![LogicalLeafEntry {
                    cid: leaf_v0_cid.clone(),
                    leaf_position: 0,
                    revision: 0,
                    logical_bytes: 2048,
                    path_cids: vec![root_v0_cid.clone(), leaf_v0_cid.clone()],
                }],
                leaf_paths: vec![],
                leaf_payloads: vec![],
                member_cids: BTreeSet::from([root_v0_cid.clone(), leaf_v0_cid.clone()]),
                retired: false,
                in_u_corpus: true,
            },
            0,
        );
        sim_b.depart_host(HostId::new(2)).unwrap();
        obs_b
            .begin_departure_wave(0, 1_000, 4_000, 2, &[HostId::new(2)], false)
            .expect("departure begins");
        obs_b.finalize_departure_wave(0, 5_000).unwrap();
        let tel_b = obs_b
            .finish(0, 5_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        assert!(!tel_b.replication.initial_converged);
        let dur_b = SeedDurability::from_departures(&tel_b.departures).expect("durability");
        assert_eq!(dur_b.verifiable_surviving_bytes, 2048);
        assert_eq!(dur_b.data_loss_fraction(), 0.0);
        assert!(!dur_b.recovery_completed);
        assert_eq!(dur_b.recovery_time_ns, None);
        assert_eq!(dur_b.time_below_k2_ns, None);
        assert_eq!(dur_b.unrestored_objects_at_deadline, 1);
        assert_eq!(dur_b.recoverable_objects, 2);

        let hc_b = SeedHostingCost::from_stage2(&tel_b).expect("hosting cost");
        let expected_two_host_bytes = 2 * (root_v0_raw.len() + leaf_v0_raw.len()) as u128;
        assert_eq!(
            hc_b.window_durable_byte_ns,
            expected_two_host_bytes * 5_000,
            "corrupt physical copy must remain counted in durable storage integral"
        );
        surviving_bytes_by_order.push(dur_b.verifiable_surviving_bytes);
        durable_integrals_by_order.push(hc_b.window_durable_byte_ns);
    }

    assert_eq!(surviving_bytes_by_order[0], surviving_bytes_by_order[1]);
    assert_eq!(durable_integrals_by_order[0], durable_integrals_by_order[1]);
}

#[test]
fn corrupt_primary_or_first_host_copy_falls_back_to_intact_copy_for_path_resolution_and_member_collection()
 {
    use collective_host::encode_dag_node_object;
    use collective_object::{CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption};

    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;

    let leaf_enc = encode_dag_node_object(
        &DagNode::Leaf(vec![b'p'; 1024]),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        policy,
    )
    .expect("encode leaf");
    let branch_key = b"c0000".to_vec();
    let leaf_key = b"c0000".to_vec();
    let branch_enc = encode_dag_node_object(
        &DagNode::Branch(BTreeMap::from([(
            leaf_key.clone(),
            ObjectRef::public(leaf_enc.cid().clone()),
        )])),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        policy,
    )
    .expect("encode branch");
    let root_enc = encode_dag_node_object(
        &DagNode::Branch(BTreeMap::from([(
            branch_key.clone(),
            ObjectRef::public(branch_enc.cid().clone()),
        )])),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        policy,
    )
    .expect("encode root");

    let root_cid = root_enc.cid().clone();
    let branch_cid = branch_enc.cid().clone();
    let leaf_cid = leaf_enc.cid().clone();
    let root_raw: Arc<[u8]> = Arc::from(root_enc.raw_bytes());
    let branch_raw: Arc<[u8]> = Arc::from(branch_enc.raw_bytes());
    let leaf_raw: Arc<[u8]> = Arc::from(leaf_enc.raw_bytes());

    for (corrupt_idx, healthy_idx) in [(0u64, 1u64), (1u64, 0u64)] {
        let mut sim = Simulator::new(SimConfig::new(6220 + corrupt_idx));
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for idx in 0..2u64 {
            let ctx = sim
                .add_host_with_id(HostId::new(idx), SimHostConfig::new(1024 * 1024))
                .expect("add host");
            let s = ctx.store().clone();
            let objs = vec![
                (root_cid.clone(), Arc::clone(&root_raw)),
                (branch_cid.clone(), Arc::clone(&branch_raw)),
                (leaf_cid.clone(), Arc::clone(&leaf_raw)),
            ];
            sim.block_on(async move {
                for (c, r) in objs {
                    s.put_object(&c, r).await.unwrap();
                }
                s.flush().await.unwrap();
            })
            .unwrap();
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
        }

        assert!(stores[&HostId::new(corrupt_idx)].corrupt_stored_object(&branch_cid));
        let observer = Stage2Observer::new(stores.clone(), transports, false, 2, 1_000);

        // 1. Path resolution starting from the CORRUPT primary store must skip
        //    the corrupt local copy and fall back to the intact copy on the other host.
        let mut cache = BTreeMap::new();
        let (resolved_ref, resolved_path) = resolve_dag_leaf_path(
            &stores[&HostId::new(corrupt_idx)],
            Some(&observer),
            &ObjectRef::public(root_cid.clone()),
            &[branch_key.clone(), leaf_key.clone()],
            None,
            &mut cache,
        )
        .expect("path resolution must skip corrupt primary/earlier copy");
        assert_eq!(resolved_ref.cid(), &leaf_cid);
        assert_eq!(
            resolved_path,
            vec![root_cid.clone(), branch_cid.clone(), leaf_cid.clone()]
        );

        // 2. Also verify starting from the healthy primary store succeeds identically.
        let mut cache_healthy = BTreeMap::new();
        let (resolved_ref_h, resolved_path_h) = resolve_dag_leaf_path(
            &stores[&HostId::new(healthy_idx)],
            Some(&observer),
            &ObjectRef::public(root_cid.clone()),
            &[branch_key.clone(), leaf_key.clone()],
            None,
            &mut cache_healthy,
        )
        .expect("path resolution from healthy store succeeds");
        assert_eq!(resolved_ref_h.cid(), &leaf_cid);
        assert_eq!(resolved_path_h, resolved_path);

        // 3. Visible member collection via observer must skip corrupt copy on
        //    Host 0 or Host 1 and never truncate descendants beneath `branch_cid`.
        let members = collect_visible_member_cids_from_observer(&observer, &root_cid);
        assert_eq!(
            members,
            BTreeSet::from([root_cid.clone(), branch_cid.clone(), leaf_cid.clone()]),
            "corrupt interior copy on host {corrupt_idx} must not truncate member collection"
        );
    }
}

#[test]
fn edit_cost_runner_multi_level_dag_mixed_unconverged_uncommitted_and_noop_rejection() {
    let fast_profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "direct",
            "transport_mode": "direct",
            "default_link": { "preset": "institutional_fiber" }
        }"#,
    )
    .expect("fast profile");

    // 1. Multi-level generic DAG (depth 3, fan-out 2 -> 8 leaves):
    //    - edit 0 (single leaf in_place): changes leaf + 2 branches + root = 4 objects
    //    - edit 1 (single leaf prepend_insert): changes 4 objects
    //    - edit 2 (subtree_prefix [0, 0] -> 2 sibling leaves): changes 2 leaves + 2 branches + root = 5 objects
    //    Nearest-rank across 3 edits: p50 = 4, p95 = 5 (NOT summed to 13!).
    let multi_level = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "edit-cost-multi-level-dag",
            "windows": { "warmup_ms": 3000, "measurement_ms": 25000 },
            "hosts": { "count": 4, "storage_budget_bytes": 10485760 },
            "dag": {
                "depth": 3,
                "fan_out": 2,
                "leaf_bytes": 2048,
                "publish_mode": "public",
                "pin_published_roots": true,
                "publisher_hosts": [0]
            },
            "replication": {
                "k_target": 3,
                "reconcile_interval_ms": 800,
                "initial_jitter_max_ms": 100,
                "wake_jitter_max_ms": 50,
                "warmup_convergence_ms": 3000
            },
            "edits": [
                {
                    "at_ms": 4000,
                    "convergence_deadline_ms": 5000,
                    "editor_host": 0,
                    "leaf_index": 0,
                    "mutation": "in_place"
                },
                {
                    "at_ms": 10000,
                    "convergence_deadline_ms": 5000,
                    "editor_host": 0,
                    "leaf_index": 5,
                    "mutation": "prepend_insert",
                    "insert_bytes": 64
                },
                {
                    "at_ms": 16000,
                    "convergence_deadline_ms": 5000,
                    "editor_host": 0,
                    "subtree_prefix": [0, 0],
                    "mutation": "in_place"
                }
            ]
        }"#,
    )
    .expect("multi-level edit manifest");

    let res = run_single_seed(&multi_level, &fast_profile, 7100).expect("multi-level run");
    assert!(res.safety.all_passed());
    assert!(!res.opening_speed_scheduled);
    let ec = res.edit_cost.as_ref().expect("edit_cost active");
    assert!(ec.edit_converged);
    assert_eq!(ec.scheduled_edit_count, 3);
    assert_eq!(ec.committed_edit_count, 3);
    assert_eq!(ec.converged_edit_count, 3);
    assert_eq!(ec.shards_changed_per_edit_p50, Some(4));
    assert_eq!(ec.shards_changed_per_edit_p95, Some(5));
    assert!(ec.bytes_sent_per_edit_p50.is_some_and(|b| b > 0));
    assert!(ec.bytes_sent_per_edit_p95 >= ec.bytes_sent_per_edit_p50);
    assert!(ec.edit_propagation_time_p50_ns.is_some_and(|t| t > 0));
    assert!(ec.edit_propagation_time_p95_ns >= ec.edit_propagation_time_p50_ns);
    // Verify exact honest-host tx bytes include both control & payload tx.
    for rec in &ec.per_edit {
        assert!(rec.committed && rec.converged);
        assert_eq!(
            rec.bytes_sent_per_edit,
            Some(rec.observed_control_tx_bytes + rec.observed_payload_tx_bytes)
        );
        assert!(rec.observed_payload_tx_bytes > 0);
    }

    // 2. Mixed successful/failed edit seed: Edit 0 converges within generous
    //    deadline; Edit 1 commits locally on host 0 without announcing and
    //    with a 50ms deadline (shorter than reconcile_interval=2000ms),
    //    failing to converge while Edit 0 succeeded.
    let mixed_manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "edit-cost-mixed-converged-unconverged",
            "windows": { "warmup_ms": 2000, "measurement_ms": 12000 },
            "hosts": { "count": 3, "storage_budget_bytes": 10485760 },
            "dag": {
                "depth": 2,
                "fan_out": 2,
                "leaf_bytes": 2048,
                "publish_mode": "public",
                "publisher_hosts": [0]
            },
            "replication": {
                "k_target": 2,
                "reconcile_interval_ms": 2000,
                "initial_jitter_max_ms": 100,
                "wake_jitter_max_ms": 50,
                "warmup_convergence_ms": 2000
            },
            "edits": [
                {
                    "at_ms": 3000,
                    "convergence_deadline_ms": 4000,
                    "editor_host": 0,
                    "leaf_index": 0,
                    "mutation": "in_place",
                    "announce": true
                },
                {
                    "at_ms": 8000,
                    "convergence_deadline_ms": 1,
                    "editor_host": 0,
                    "leaf_index": 1,
                    "mutation": "in_place",
                    "announce": false
                }
            ]
        }"#,
    )
    .expect("mixed edit manifest");

    let mixed_res = run_single_seed(&mixed_manifest, &fast_profile, 7101).expect("mixed run");
    let mixed_ec = mixed_res.edit_cost.as_ref().expect("edit_cost active");
    assert!(!mixed_ec.edit_converged);
    assert_eq!(mixed_ec.committed_edit_count, 2);
    assert_eq!(mixed_ec.converged_edit_count, 1);
    assert_eq!(mixed_ec.shards_changed_per_edit_p50, Some(3));
    assert_eq!(mixed_ec.shards_changed_per_edit_p95, Some(3));
    assert_eq!(mixed_ec.bytes_sent_per_edit_p50, None);
    assert_eq!(mixed_ec.bytes_sent_per_edit_p95, None);
    assert_eq!(mixed_ec.edit_propagation_time_p50_ns, None);
    assert_eq!(mixed_ec.edit_propagation_time_p95_ns, None);
    assert!(mixed_ec.per_edit[0].converged);
    assert!(mixed_ec.per_edit[0].propagation_duration_ns.is_some());
    assert!(mixed_ec.per_edit[1].committed && !mixed_ec.per_edit[1].converged);
    assert_eq!(mixed_ec.per_edit[1].objects_changed, Some(3));
    assert_eq!(mixed_ec.per_edit[1].propagation_duration_ns, None);

    // 3. Uncommitted edit (remote-fetching edit cancelled at t_end):
    //    must NOT be rejected as a no-op; must set edit_converged=false and
    //    null out all Edit Cost percentiles without inventing zeros.
    let slow_profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "slow-direct",
            "transport_mode": "direct",
            "default_link": {
                "preset": "home_broadband",
                "base_rtt_ms": 1500
            }
        }"#,
    )
    .expect("slow profile");
    let uncommitted_manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1,
            "name": "edit-cost-uncommitted-at-tend",
            "windows": { "warmup_ms": 200, "measurement_ms": 1000, "read_timeout_ms": 1000 },
            "hosts": {
                "count": 3,
                "storage_budget_bytes": 1048576,
                "reader_initial_cache": "empty",
                "request_timeout_ms": 4000
            },
            "dag": { "depth": 1, "fan_out": 2, "leaf_bytes": 1024, "publisher_hosts": [0] },
            "replication": { "enabled": false, "k_target": 2 },
            "edits": [{
                "at_ms": 400,
                "convergence_deadline_ms": 500,
                "editor_host": 1,
                "leaf_index": 0,
                "allow_remote_fetch": true,
                "announce": false
            }]
        }"#,
    )
    .expect("uncommitted edit manifest");
    let uncomm_res = run_single_seed(&uncommitted_manifest, &slow_profile, 7102)
        .expect("uncommitted edit must succeed as convergence failure, not no-op error");
    let uncomm_ec = uncomm_res.edit_cost.as_ref().expect("edit_cost active");
    assert!(!uncomm_ec.edit_converged);
    assert_eq!(uncomm_ec.committed_edit_count, 0);
    assert_eq!(uncomm_ec.shards_changed_per_edit_p50, None);
    assert_eq!(uncomm_ec.bytes_sent_per_edit_p50, None);
    assert_eq!(uncomm_ec.edit_propagation_time_p50_ns, None);
    assert!(!uncomm_ec.per_edit[0].committed);
    assert_eq!(uncomm_ec.per_edit[0].objects_changed, None);

    // 4. Runner-boundary no-op rejection (both direct validator check and
    //    live run_single_seed_inner forcing identical leaf bytes).
    let same_cid = Cid::from_draft_sha256(b"same-root");
    let other_cid = Cid::from_draft_sha256(b"other-root");
    assert!(
        validate_committed_edit_not_noop(0, &same_cid, &same_cid, std::slice::from_ref(&other_cid))
            .is_err()
    );
    assert!(validate_committed_edit_not_noop(0, &same_cid, &other_cid, &[]).is_err());
    assert!(
        validate_committed_edit_not_noop(
            0,
            &same_cid,
            &other_cid,
            std::slice::from_ref(&other_cid),
        )
        .is_ok()
    );

    let noop_err = run_single_seed_inner(&mixed_manifest, &fast_profile, 7101, None, None, true)
        .expect_err("runner must reject committed no-op (R2 == R1) as invalid benchmark");
    assert!(
        noop_err.to_string().contains("no-op") && noop_err.to_string().contains("R2 == R1"),
        "unexpected no-op error: {noop_err}"
    );
}

#[test]
fn edit_window_excludes_overlapping_unrelated_remote_reads_when_concurrent_reads_allowed() {
    let slow_profile = LinkProfileConfig::parse_str(
        r#"{
            "schema_version": 1,
            "name": "slow-direct",
            "transport_mode": "direct",
            "default_link": {
                "preset": "home_broadband",
                "base_rtt_ms": 200
            }
        }"#,
    )
    .expect("valid slow direct profile");

    // Hosts 0 (publisher/editor) and 1 are replication volunteers; host 2 is
    // an isolated cold reader (`reader_initial_cache = "empty"`, not a
    // volunteer) that performs an unrelated remote read of leaf 1 right
    // inside host-0 -> host-1 edit[0] propagation of leaf 0.
    let build_manifest = |workload_json: &str| {
        ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version": 1,
                "name": "edit-concurrent-read-isolation",
                "windows": {{
                    "warmup_ms": 3000,
                    "measurement_ms": 15000,
                    "read_timeout_ms": 6000
                }},
                "hosts": {{
                    "count": 3,
                    "storage_budget_bytes": 10485760,
                    "reader_initial_cache": "empty",
                    "peer_order": "seeded_shuffle",
                    "request_timeout_ms": 3000,
                    "max_retries_per_peer": 1
                }},
                "dag": {{
                    "depth": 1,
                    "fan_out": 2,
                    "leaf_bytes": 16384,
                    "publish_mode": "public",
                    "pin_published_roots": true,
                    "publisher_hosts": [0]
                }},
                "replication": {{
                    "k_target": 2,
                    "reconcile_interval_ms": 2000,
                    "initial_jitter_max_ms": 100,
                    "wake_jitter_max_ms": 50,
                    "warmup_convergence_ms": 3000,
                    "volunteer_hosts": [0, 1]
                }},
                "edits": [{{
                    "at_ms": 5000,
                    "convergence_deadline_ms": 8000,
                    "editor_host": 0,
                    "leaf_index": 0,
                    "mutation": "in_place",
                    "pin_new_root": true,
                    "announce": true,
                    "allow_concurrent_reads": true
                }}]{workload_json}
            }}"#
        ))
        .expect("valid manifest")
    };

    let quiet_manifest = build_manifest("");
    let overlap_manifest = build_manifest(
        r#",
        "workload": {
            "requests": [{ "at_ms": 5050, "reader_host": 2, "leaf_index": 1 }]
        }"#,
    );

    let quiet = run_single_seed(&quiet_manifest, &slow_profile, 7701).expect("quiet run");
    let overlap = run_single_seed(&overlap_manifest, &slow_profile, 7701).expect("overlap run");

    assert!(quiet.safety.all_passed());
    assert!(overlap.safety.all_passed());

    // Confirm the overlapping remote read completed during the edit window
    // and transmitted > 16 KiB of real remote reader wire bytes on the community.
    assert_eq!(overlap.opening_speed.completed_remote_reads, 1);
    assert!(
        overlap.opening_speed.total_honest_read_wire_bytes > 16_384,
        "expected > 16 KiB remote read wire traffic, got {}",
        overlap.opening_speed.total_honest_read_wire_bytes
    );
    assert!(
        overlap.total_honest_tx_bytes > quiet.total_honest_tx_bytes + 16_384,
        "total honest tx must reflect the overlapping reader response (> 16 KiB)"
    );

    // Confirm edit converged and occurred strictly overlapping the read at 5050ms.
    let q_edit = &quiet.stage2.edits[0];
    let o_edit = &overlap.stage2.edits[0];
    assert!(q_edit.converged && o_edit.converged);
    let o_prop_end = o_edit.t_propagated_ns.expect("propagated timestamp");
    assert!(
        o_prop_end > 5_050_000_000,
        "edit propagation ({o_prop_end}ns) must overlap the 5050ms remote read"
    );

    // Edit-window byte accounting MUST exclude unrelated reader traffic
    // (both reader request tx and honest responder response tx) while
    // retaining normal control and edit payload traffic.
    let q_ec = quiet.edit_cost.as_ref().expect("quiet edit cost");
    let o_ec = overlap.edit_cost.as_ref().expect("overlap edit cost");
    assert!(o_edit.window_wire.control_tx_bytes > 0);
    assert!(o_edit.window_wire.payload_tx_bytes > 0);
    assert_eq!(
        o_ec.bytes_sent_per_edit_p50, q_ec.bytes_sent_per_edit_p50,
        "overlapping unrelated remote read must not contaminate bytes_sent_per_edit_p50"
    );
    assert_eq!(
        o_edit.bytes_sent_per_edit, q_edit.bytes_sent_per_edit,
        "overlapping unrelated remote read must not contaminate EditWindowTelemetry bytes_sent_per_edit"
    );
}
