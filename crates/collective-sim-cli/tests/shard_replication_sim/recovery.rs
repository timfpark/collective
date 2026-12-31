use std::collections::BTreeSet;

use collective_host::ShardIntakeCaps;
use collective_host::recovery::{
    FRAGMENTS, OP_GET_RECOVERY_FRAGMENT, OP_GET_RECOVERY_RECORD, RECORDS, RecoverySources,
};
use collective_object::encode_recovery_record;
use collective_sim::SimFaultAction;
use collective_storage::ShardVerificationFault;

use super::*;

fn exercise_archive(profile: NetworkProfile, reachability: ReachabilityMode) -> TraceFingerprint {
    let mut sim = Simulator::new(SimConfig::new(9801).with_default_network_profile(profile));
    let hosts: Vec<_> = (0..6)
        .map(|i| {
            wire_host(
                &mut sim,
                &format!("archive-{i}"),
                1 << 20,
                profile,
                reachability,
                vec![],
                None,
                None,
            )
        })
        .collect();
    let leaf = encode_obj(&[], &[0x42; 2048]);
    let root = encode_obj(&[leaf.cid().clone()], b"branch");
    let shard = build_cut(vec![root.cid().clone()], vec![], &[&root, &leaf]);
    seed_shard_on_host(&mut sim, &hosts[0].1, &[&root, &leaf], &shard);
    let participants = hosts.clone();
    let id = shard.shard_id().clone();
    let first = root.cid().clone();
    let (route, record) = sim
        .block_on(async move {
            let publisher = &participants[0].1;
            let (cid, record) = publisher.archive_shard(&first, &id, 2, 2).await.unwrap();
            let mut route = RecoverySources {
                shard_id: id,
                record_cid: cid,
                metadata_peers: vec![publisher.peer_id().clone()],
                fragment_peers: (0..4)
                    .map(|i| (i, vec![publisher.peer_id().clone()]))
                    .collect(),
            };
            for (pos, (_, host)) in participants[1..5].iter().enumerate() {
                let mut session = host.recovery(&route, ShardIntakeCaps::new());
                let stored = session.retain(&first, Some(pos)).await.unwrap();
                assert_eq!(stored.new_fragment_bytes, record.symbol_len() as u64);
                assert_eq!(
                    session.telemetry().fragment_wire_bytes,
                    stored.new_fragment_bytes
                );
                assert_eq!(session.interpolated_sources(), 0);
                assert!(host.store().list_object_cids().await.unwrap().is_empty());
                route
                    .fragment_peers
                    .insert(pos, vec![host.peer_id().clone()]);
            }
            route.metadata_peers = participants[1..5]
                .iter()
                .map(|(_, h)| h.peer_id().clone())
                .collect();
            (route, record)
        })
        .unwrap();
    sim.depart_host(hosts[0].0).unwrap();
    assert_eq!(
        count_durable_shard_replicas(&mut sim, &hosts, shard.shard_id()),
        0
    );
    let reader = Arc::clone(&hosts[5].1);
    let healthy = route.clone();
    let width = record.symbol_len() as u64;
    sim.block_on(async move {
        let mut read = reader.recovery(&healthy, ShardIntakeCaps::new());
        read.read_source(0).await.unwrap();
        assert_eq!(read.telemetry().fragment_wire_bytes, width);
        assert_eq!(read.interpolated_sources(), 0);
        assert!(
            !reader
                .peer_client()
                .has_shard(&healthy.metadata_peers[0], &healthy.shard_id)
                .await
                .unwrap()
                .is_durable_complete_replica()
        );
    })
    .unwrap();

    let damaged = sim.host_store(hosts[2].0).unwrap();
    damaged
        .set_budget(damaged.usage_snapshot().live_bytes())
        .unwrap();
    assert!(damaged.corrupt_metadata(&FRAGMENTS, record.fragment_cids()[1].as_canonical_bytes()));
    let fragment_host = Arc::clone(&hosts[2].1);
    let recovery = route.clone();
    let edition = root.cid().clone();
    sim.block_on(async move {
        let mut repair = fragment_host.recovery(&recovery, ShardIntakeCaps::new());
        let fix = repair.repair_fragment(&edition, 1).await.unwrap();
        assert_eq!(fix.reserved_delta_bytes, 0);
        assert_eq!(fix.repaired_fragment_bytes, width);
        assert_eq!(repair.telemetry().fragment_wire_bytes, 2 * width);
        assert_eq!(repair.telemetry().peer_faults, 0);
    })
    .unwrap();

    // Commit an incorrect width: the response matches its fragment CID.
    // Reject it as a faulty external record, not bad serving or a bad shard.
    let mut bad = encode_recovery_record(&record, FormatPolicy::AllowDraft).unwrap();
    let short = vec![1; record.symbol_len() - 1];
    let cid = Cid::from_draft_sha256(&short);
    let n = cid.as_canonical_bytes().len();
    let pos = bad.len() - n * record.fragment_cids().len();
    bad[pos..pos + n].copy_from_slice(cid.as_canonical_bytes());
    let mut wrong = route.clone();
    wrong.record_cid = Cid::from_draft_sha256(&bad);
    for (op, raw) in [
        (OP_GET_RECOVERY_RECORD, bad),
        (OP_GET_RECOVERY_FRAGMENT, short),
    ] {
        sim.inject_next_fault(
            Some(hosts[5].0),
            None,
            Some(op),
            SimFaultAction::ReturnBytes(raw.into()),
        );
    }
    let reader = Arc::clone(&hosts[5].1);
    sim.block_on(async move {
        let mut read = reader.recovery(&wrong, ShardIntakeCaps::new());
        assert_eq!(
            read.recover_shard().await.unwrap_err().fault_attribution(),
            ShardVerificationFault::Publisher
        );
        assert_eq!(read.telemetry().peer_faults, 0);
        assert!(!reader.is_shard_quarantined(&wrong.shard_id).await.unwrap());
        assert_eq!(
            reader.store().storage_usage().await.unwrap().live_bytes(),
            0
        );
    })
    .unwrap();

    for retries in [0, 1] {
        sim.inject_next_fault(
            Some(hosts[5].0),
            Some(hosts[1].0),
            Some(OP_GET_RECOVERY_FRAGMENT),
            SimFaultAction::bit_flip(0, 1),
        );
        let reader = Arc::clone(&hosts[5].1);
        let recovery = route.clone();
        sim.block_on(async move {
            let mut session = reader.recovery(
                &recovery,
                ShardIntakeCaps::new().with_max_total_retries(retries),
            );
            let result = session.recover_shard().await;
            assert_eq!(
                session.telemetry().penalized_peers,
                BTreeSet::from([recovery.metadata_peers[0].clone()])
            );
            if retries == 0 {
                assert!(result.is_err());
                assert!(reader.store().list_object_cids().await.unwrap().is_empty());
            } else {
                let outcome = result.unwrap();
                assert_eq!(outcome.telemetry.fragment_wire_bytes, 3 * width);
                assert_eq!(session.interpolated_sources(), 1);
                assert!(outcome.flushed);
            }
        })
        .unwrap();
    }
    assert_eq!(
        count_durable_shard_replicas(&mut sim, &hosts, shard.shard_id()),
        1
    );
    let replica = sim.host_store(hosts[5].0).unwrap();
    replica
        .set_budget(replica.usage_snapshot().live_bytes())
        .unwrap();
    assert!(replica.corrupt_stored_object(leaf.cid()));
    let reader = Arc::clone(&hosts[5].1);
    let archive = Arc::clone(&hosts[1].1);
    let edition = root.cid().clone();
    let retained = Cid::from_draft_sha256(b"second edition");
    sim.block_on(async move {
        let mut bounded = reader.recovery(
            &route,
            ShardIntakeCaps::new().with_max_total_wire_bytes(width),
        );
        assert!(bounded.recover_shard().await.is_err());
        assert!(
            !reader
                .is_shard_durably_retained(&route.shard_id)
                .await
                .unwrap()
        );
        let restored = reader
            .recovery(&route, ShardIntakeCaps::new())
            .recover_shard()
            .await
            .unwrap();
        assert_eq!(restored.reserved_delta_bytes, 0);
        assert_eq!(
            restored.repaired_corrupt_objects,
            BTreeSet::from([leaf.cid().clone()])
        );
        assert_eq!(
            reader
                .store()
                .get_object(leaf.cid())
                .await
                .unwrap()
                .as_ref(),
            leaf.raw_bytes()
        );

        archive
            .recovery(&route, ShardIntakeCaps::new())
            .retain(&retained, Some(0))
            .await
            .unwrap();
        let keep = archive
            .release_recovery(&[edition], &BTreeSet::new())
            .await
            .unwrap();
        assert!(keep.records.is_empty());
        assert!(
            archive
                .store()
                .is_metadata_durable(&RECORDS, route.record_cid.as_canonical_bytes())
                .await
                .unwrap()
        );
        let freed = archive
            .release_recovery(&[retained], &BTreeSet::new())
            .await
            .unwrap();
        assert_eq!(freed.fragments.len(), 1);
        assert_eq!(
            archive
                .store()
                .storage_usage()
                .await
                .unwrap()
                .durable_bytes(),
            0
        );
    })
    .unwrap();
    sim.trace_fingerprint()
}

#[test]
fn recovery_after_publisher_departure_replays_on_both_transports() {
    for (profile, mode) in [
        (direct_profile(), ReachabilityMode::PublicDirect),
        (tor_profile(), ReachabilityMode::TorEnabled),
    ] {
        assert_eq!(
            exercise_archive(profile, mode),
            exercise_archive(profile, mode)
        );
    }
}
