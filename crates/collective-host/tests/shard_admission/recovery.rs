use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::recovery::{
    FRAGMENTS, OP_GET_RECOVERY_FRAGMENT, OP_GET_RECOVERY_RECORD, RECORDS, RecoveryFailure,
    RecoverySources,
};
use collective_host::{
    Host, OP_GET_OBJECT, ReadHintContext, ReadPeerHints, ShardAdmissionError,
    ShardAdmissionOptions, ShardIntakeCaps,
};
use collective_object::{
    Cid, FormatPolicy, RECOVERY_DOMAIN_MAGIC, RecoveryInventory, RecoveryRecord, ShardBounds,
    ShardFormat, build_shard,
};
use collective_runtime::{BoxFuture, ManualClock};
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore, ShardVerificationFault};
use collective_transport::{Bytes, FaultAction, LoopbackPeerTransport, PeerId, TransportError};

use super::harness::{OakCedarFixture, block_on_ready, entry, make_host, peer};

struct Archive {
    dag: OakCedarFixture,
    source: Host,
    host: Host,
    store: Arc<MemoryLocalStore>,
    network: Arc<LoopbackPeerTransport>,
    route: RecoverySources,
    record: RecoveryRecord,
}

impl Archive {
    async fn new() -> Self {
        let dag = OakCedarFixture::build();
        let clock = Arc::new(ManualClock::new());
        let network = Arc::new(LoopbackPeerTransport::new(clock.clone()));
        let store = Arc::new(MemoryLocalStore::new(1 << 20));
        let host = make_host(
            "reader",
            vec![peer("source")],
            network.clone(),
            clock.clone(),
            store.clone(),
        );
        let source = make_host(
            "source",
            vec![],
            network.clone(),
            clock,
            Arc::new(MemoryLocalStore::new(1 << 20)),
        );
        network.register_peer(peer("source"), source.peer_handler());
        let id = dag.s2.shard_id();
        source
            .admit_shard(
                id,
                &dag.fetch_source("editor"),
                &ShardAdmissionOptions::new(),
            )
            .await
            .unwrap();
        let (record_cid, record) = source.archive_shard(dag.r1.cid(), id, 2, 2).await.unwrap();
        let route = RecoverySources {
            shard_id: id.clone(),
            record_cid,
            metadata_peers: vec![peer("source")],
            fragment_peers: (0..4).map(|i| (i, vec![peer("source")])).collect(),
        };
        Self {
            dag,
            source,
            host,
            store,
            network,
            route,
            record,
        }
    }
}

struct Hints(RecoverySources);

impl ReadPeerHints for Hints {
    fn preferred_peers<'a>(
        &'a self,
        _: &'a Cid,
        _: ReadHintContext<'a>,
    ) -> BoxFuture<'a, BTreeSet<PeerId>> {
        Box::pin(async { BTreeSet::from([peer("source")]) })
    }

    fn recovery_sources(&self, _: &Cid, _: &Cid, _: &BTreeSet<Cid>) -> Option<RecoverySources> {
        Some(self.0.clone())
    }
}

#[test]
fn traversal_prefers_a_full_provider_and_decodes_at_most_one_frame_for_the_cut() {
    block_on_ready(async {
        let a = Archive::new().await;
        let host = a.host.with_read_peer_hints(Arc::new(Hints(a.route)));
        host.fetch_object_bytes(a.dag.d.cid()).await.unwrap();
        assert_eq!(a.network.recorded_calls().len(), 1);
        assert_eq!(a.network.recorded_calls()[0].op, OP_GET_OBJECT);
        a.network.clear_recorded_calls();
        a.network.set_persistent_fault(
            None,
            Some(OP_GET_OBJECT),
            FaultAction::Fail(TransportError::NotFound),
        );
        let read = host
            .fetch_dag_subtree_bytes(a.dag.n2.cid(), None)
            .await
            .unwrap();
        assert!(read.complete);
        assert_eq!(read.visited_cids.len(), 3);
        let calls = a.network.recorded_calls();
        assert_eq!(
            calls
                .iter()
                .filter(|c| c.op == OP_GET_RECOVERY_FRAGMENT)
                .count(),
            2
        );
        assert_eq!(calls.iter().filter(|c| c.op == OP_GET_OBJECT).count(), 1);
    });
}

#[test]
fn capacity_decline_precedes_fragment_intake_and_a_local_quorum_never_dials() {
    block_on_ready(async {
        let a = Archive::new().await;
        let root = a.dag.r1.cid();
        a.store.set_budget(1).unwrap();
        let mut rejected = a.host.recovery(&a.route, ShardIntakeCaps::new());
        assert!(matches!(
            rejected.retain(root, Some(0)).await,
            Err(RecoveryFailure::Store(
                LocalStoreError::CapacityExceeded { .. }
            ))
        ));
        assert_eq!(rejected.telemetry().fragment_wire_bytes, 0);
        assert_eq!(a.host.active_shard_reserved_bytes(), 0);
        assert_eq!(a.store.usage_snapshot().live_bytes(), 0);
        a.store.set_budget(1 << 20).unwrap();
        for i in [1, 3] {
            a.host
                .recovery(&a.route, ShardIntakeCaps::new())
                .retain(root, Some(i))
                .await
                .unwrap();
        }
        a.network.clear_recorded_calls();
        let mut offline = a.host.recovery(
            &a.route,
            ShardIntakeCaps::new().with_max_total_wire_bytes(0),
        );
        let objects = offline.read_objects().await.unwrap();
        assert_eq!(objects[a.dag.l3.cid()], a.dag.l3.raw_bytes());
        assert_eq!(offline.interpolated_sources(), 1);
        assert!(a.network.recorded_calls().is_empty());
    });
}

#[test]
fn systematic_read_and_verified_parity_failover_charge_only_actual_wire() {
    block_on_ready(async {
        let mut a = Archive::new().await;
        let mut read = a.host.recovery(&a.route, ShardIntakeCaps::new());
        let symbol = read.read_source(0).await.unwrap();
        assert_eq!(read.interpolated_sources(), 0);
        assert_eq!(a.network.recorded_calls().len(), 2);
        assert_eq!(read.telemetry().fragment_wire_bytes, symbol.len() as u64);
        assert_eq!(a.store.usage_snapshot().live_bytes(), 0);
        let caps = ShardIntakeCaps::new()
            .with_max_total_wire_bytes(read.telemetry().wire_bytes_received - 1);
        let mut short = a.host.recovery(&a.route, caps);
        assert!(
            matches!(short.read_source(0).await, Err(RecoveryFailure::Admission(err))
            if matches!(*err, ShardAdmissionError::WireIntakeBudgetExceeded { .. }))
        );
        assert!(short.telemetry().penalized_peers.is_empty());

        a.route.fragment_peers.insert(0, vec![peer("liar")]);
        a.network.set_persistent_fault(
            Some(peer("liar")),
            Some(OP_GET_RECOVERY_FRAGMENT),
            FaultAction::ReturnBytes(Bytes::from_static(b"bad")),
        );
        let mut no_retry = a
            .host
            .recovery(&a.route, ShardIntakeCaps::new().with_max_total_retries(0));
        assert_eq!(
            no_retry
                .recover_shard()
                .await
                .unwrap_err()
                .fault_attribution(),
            ShardVerificationFault::Peer
        );
        assert_eq!(no_retry.telemetry().fragment_wire_bytes, 3);
        assert_eq!(a.store.usage_snapshot().live_bytes(), 0);

        let mut repair = a
            .host
            .recovery(&a.route, ShardIntakeCaps::new().with_max_total_retries(1));
        let outcome = repair.recover_shard().await.unwrap();
        assert_eq!(repair.interpolated_sources(), 1);
        assert_eq!(outcome.telemetry.total_retries, 1);
        assert_eq!(
            outcome.telemetry.penalized_peers,
            BTreeSet::from([peer("liar")])
        );
        assert_eq!(
            outcome.telemetry.fragment_wire_bytes,
            3 + 2 * symbol.len() as u64
        );
        assert_eq!(outcome.accepted_object_delta_bytes, 4400);
        assert!(
            a.host
                .is_shard_durably_retained(&a.route.shard_id)
                .await
                .unwrap()
        );

        a.store
            .set_budget(a.store.usage_snapshot().live_bytes())
            .unwrap();
        assert!(a.store.corrupt_stored_object(a.dag.l3.cid()));
        let repaired = a
            .host
            .recovery(&a.route, ShardIntakeCaps::new())
            .recover_shard()
            .await
            .unwrap();
        assert_eq!(repaired.reserved_delta_bytes, 0);
        assert_eq!(
            repaired.repaired_corrupt_objects,
            BTreeSet::from([a.dag.l3.cid().clone()])
        );
        assert!(
            a.host
                .is_shard_durably_retained(&a.route.shard_id)
                .await
                .unwrap()
        );
    });
}

#[test]
fn symbols_repair_at_capacity_and_survive_only_live_edition_shard_or_pin_references() {
    block_on_ready(async {
        let a = Archive::new().await;
        let root = a.dag.r1.cid();
        let other = Cid::from_draft_sha256(b"new edition");
        let id = &a.route.shard_id;
        let (changed, record) = a.source.archive_shard(&other, id, 3, 1).await.unwrap();
        assert_ne!(changed, a.route.record_cid);
        assert_eq!(record.shard_id(), id);
        let mut session = a.host.recovery(&a.route, ShardIntakeCaps::new());
        session.retain(root, Some(0)).await.unwrap();
        session.retain(&other, Some(3)).await.unwrap();
        assert!(!a.host.is_shard_durably_retained(id).await.unwrap());
        assert!(a.store.list_object_cids().await.unwrap().is_empty());
        assert!(
            a.host
                .release_recovery(std::slice::from_ref(root), &BTreeSet::new())
                .await
                .unwrap()
                .records
                .is_empty()
        );
        let budget = a.store.usage_snapshot().live_bytes();
        a.store.set_budget(budget).unwrap();
        let key = a.record.fragment_cids()[3].as_canonical_bytes();
        assert!(a.store.corrupt_metadata(&FRAGMENTS, key));
        let fix = session.repair_fragment(&other, 3).await.unwrap();
        assert_eq!(fix.reserved_delta_bytes, 0);
        assert_eq!(fix.repaired_fragment_bytes, a.record.symbol_len() as u64);
        assert_eq!(session.telemetry().peer_faults, 0);
        assert!(a.store.is_metadata_durable(&FRAGMENTS, key).await.unwrap());
        a.store
            .put_metadata(&FRAGMENTS, key, Arc::from([0]))
            .await
            .unwrap();
        let growth = session.retain(&other, Some(3)).await.unwrap();
        assert_eq!(
            growth.reserved_delta_bytes,
            a.record.symbol_len() as u64 - 1
        );
        assert_eq!(a.store.usage_snapshot().durable_bytes(), budget);

        a.store.set_budget(1 << 20).unwrap();
        session.recover_shard().await.unwrap();
        let kept = a
            .host
            .release_recovery(&[other], &BTreeSet::new())
            .await
            .unwrap();
        assert!(kept.records.is_empty());
        a.store.pin_object(a.dag.n2.cid()).await.unwrap();
        a.store.flush().await.unwrap();
        a.host.release_shard(id).await.unwrap();
        assert!(
            a.host
                .release_recovery(&[], &BTreeSet::new())
                .await
                .unwrap()
                .records
                .is_empty()
        );
        a.store.unpin_object(a.dag.n2.cid()).await.unwrap();
        a.store.flush().await.unwrap();
        let released = a
            .host
            .release_recovery(&[], &BTreeSet::new())
            .await
            .unwrap();
        assert_eq!(released.records, BTreeSet::from([a.route.record_cid]));
        assert_eq!(released.fragments.len(), 2);
        a.store.simulate_crash();
        for ns in [RECORDS, FRAGMENTS] {
            assert!(a.store.list_metadata_keys(&ns).await.unwrap().is_empty());
        }
    });
}

#[test]
fn intact_objects_at_wrong_manifest_lengths_quarantine_only_the_lying_inventory() {
    block_on_ready(async {
        let a = Archive::new().await;
        let dag = &a.dag;
        let draft = FormatPolicy::AllowDraft;
        // Preserve the total frame size and CIDs, but shift one byte from
        // one entry to another. Only a per-object length check detects this.
        let bad = build_shard(
            ShardFormat::DRAFT_V1,
            [
                entry(dag.n2.cid(), 400),
                entry(dag.d.cid(), 1001),
                entry(dag.l3.cid(), 2999),
            ],
            [dag.n2.cid().clone()],
            [],
            &ShardBounds::DRAFT_DEFAULT,
            draft,
        )
        .unwrap();
        let inventory = RecoveryInventory::verify(
            dag.s2.shard_id(),
            dag.s2.descriptor_bytes(),
            dag.s2.manifest().pages(),
            draft,
        )
        .unwrap();
        let encoded = inventory
            .encode(2, 2, |c| dag.objects.get(c).map(AsRef::as_ref), draft)
            .unwrap();
        let mut raw = encoded.record_bytes().to_vec();
        let at = RECOVERY_DOMAIN_MAGIC.len() + 3;
        let id = bad.shard_id().as_canonical_bytes();
        raw[at..at + id.len()].copy_from_slice(id);
        let route = RecoverySources {
            shard_id: bad.shard_id().clone(),
            record_cid: Cid::from_draft_sha256(&raw),
            fragment_peers: BTreeMap::from([(0, vec![peer("source")]), (2, vec![peer("source")])]),
            ..a.route.clone()
        };
        for (op, bytes) in [
            (OP_GET_RECOVERY_RECORD, raw),
            (
                collective_host::OP_GET_SHARD_DESCRIPTOR,
                bad.descriptor_bytes().to_vec(),
            ),
            (
                collective_host::OP_GET_MANIFEST_PAGE,
                bad.manifest().pages().values().next().unwrap().clone(),
            ),
            (
                OP_GET_RECOVERY_FRAGMENT,
                encoded.fragments().next().unwrap().to_vec(),
            ),
            (
                OP_GET_RECOVERY_FRAGMENT,
                encoded.fragments().nth(2).unwrap().to_vec(),
            ),
        ] {
            a.network
                .inject_next_fault(None, Some(op), FaultAction::ReturnBytes(bytes.into()));
        }
        let mut session = a.host.recovery(&route, ShardIntakeCaps::new());
        let err = session.recover_shard().await.unwrap_err();
        assert_eq!(err.fault_attribution(), ShardVerificationFault::Publisher);
        assert!(session.telemetry().penalized_peers.is_empty());
        assert!(a.host.is_shard_quarantined(bad.shard_id()).await.unwrap());
        assert!(
            !a.host
                .is_shard_quarantined(dag.s2.shard_id())
                .await
                .unwrap()
        );
        assert!(a.store.list_object_cids().await.unwrap().is_empty());
    });
}
