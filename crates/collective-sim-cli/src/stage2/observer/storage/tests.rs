use std::sync::Mutex;

use collective_host::{DagNode, HostCapabilities, ReplicationConfig};
use collective_object::{ObjectRef, WriteEncryption};
use collective_runtime::{
    ChaCha20Rng, ChaCha20RngSource, CryptoRngStream, DeterministicRng, DeterministicRngExt,
    InstantNs, RngSource, RngStream,
};
use collective_sim::{HostConfig, SimConfig, Simulator, TieBreakingMode};
use collective_storage::LocalStore;

use super::*;
use crate::config::LinkProfileConfig;
use crate::dag_workload::encode_fixture_node;
use crate::runner::{Experiment, run_single_seed, run_single_seed_inner};
use crate::scorecard::SeedHostingCost;
use crate::stage2::{LogicalLeafEntry, SamplingLocalStore};

#[test]
fn shared_child_is_current_and_retired_bytes_outlast_logical_grace_only_without_gc() {
    let profile = LinkProfileConfig::parse_str(
        r#"{"schema_version":1,"name":"direct","transport_mode":"direct",
            "default_link":{"preset":"ideal"}}"#,
    )
    .unwrap();
    const SECOND: u128 = 1_000_000_000;
    for mode in ["collect_unreferenced", "unpin_only"] {
        let manifest = ScenarioManifest::parse_str(&format!(
            r#"{{
                "schema_version":1,"name":"storage-retirement","tie_breaking":"chaos",
                "windows":{{"warmup_ms":1000,"measurement_ms":10000}},
                "hosts":{{"count":2,"storage_budget_bytes":65536}},
                "dag":{{"depth":1,"fan_out":2,"leaf_bytes":64}},
                "replication":{{"k_target":2,"volunteer_hosts":[0],
                    "reconcile_interval_ms":300,"initial_jitter_max_ms":100}},
                "edits":[{{"at_ms":2000,"convergence_deadline_ms":2000,"leaf_index":0,
                    "mutation":"prepend_insert","insert_bytes":8,"pin_new_root":true}}],
                "edition_retirements":[{{"at_ms":5000,"edition":0,"mode":"{mode}",
                    "grace_period_ms":2000}}]
            }}"#
        ))
        .unwrap();
        let mut report = Report::default();
        let run = run_single_seed_inner(
            &manifest,
            &profile,
            449,
            None,
            Some(Experiment::Storage(&mut report)),
            false,
        )
        .unwrap();
        assert_eq!(run, run_single_seed(&manifest, &profile, 449).unwrap());
        assert!(run.safety.all_passed() && run.total_honest_tx_bytes > 0);
        let score = run.hosting_cost.unwrap();
        let warmup = report.warmup.integrals();
        let measured = report.measurement.integrals();
        score
            .reconcile_storage_windows(&run.stage2.storage_timeline, warmup, measured)
            .unwrap();
        assert!(
            score
                .reconcile_storage_windows(
                    &run.stage2.storage_timeline,
                    warmup,
                    (2 * measured.0, 2 * measured.1),
                )
                .is_err()
        );

        // The 64 B unchanged child counts once. The old child leaves history
        // at 5 s, but still contributes to the logical corpus until 7 s.
        assert_eq!(warmup.1, 128 * SECOND);
        assert_eq!(measured.1, (128 + 200 * 5 + 136 * 4) * SECOND);
        let publisher = &report.measurement.hosts[&HostId(0)];
        assert_eq!(publisher.current, (128 + 136 * 9) * SECOND);
        assert_eq!(publisher.history, 64 * 3 * SECOND);
        assert!(publisher.metadata > 0 && publisher.framing > 0);
        assert_eq!(publisher.unknown, 0);
        assert_eq!(
            publisher.pinned,
            publisher.current + publisher.history + publisher.framing
        );
        assert_eq!(publisher.both, publisher.pinned);
        assert_eq!(publisher.volunteered, publisher.pinned);
        assert_eq!(report.measurement.hosts[&HostId(1)].volunteered, 0);
        let orphan_bytes = run.stage2.edition_retirements[0].total_remaining_orphaned_bytes;
        assert_eq!(orphan_bytes > 0, mode == "unpin_only");
        assert_eq!(
            report.measurement.aggregate.unreclaimed,
            u128::from(orphan_bytes) * 6 * SECOND
        );
    }
}

fn one_leaf(cid: &Cid) -> ActiveEdition {
    ActiveEdition {
        edition_index: 0,
        root_ref: ObjectRef::public(cid.clone()),
        envelope_cid: None,
        member_cids: BTreeSet::from([cid.clone()]),
        leaf_entries: vec![LogicalLeafEntry {
            cid: cid.clone(),
            leaf_position: 0,
            revision: 0,
            logical_bytes: 4,
            path_cids: vec![cid.clone()],
        }],
        leaf_payloads: vec![],
        leaf_paths: vec![],
        retired: false,
        in_u_corpus: true,
    }
}

#[test]
fn crash_discards_volatile_bytes_sleep_keeps_the_disk_and_departure_ends_the_charge() {
    let mut sim = Simulator::with_seed(449);
    let ctx = sim.add_host(HostConfig::new(65536)).unwrap();
    let id = ctx.host_id();
    let store = ctx.store().clone();
    let observer = Stage2Observer::new(
        BTreeMap::from([(id, store.clone())]),
        BTreeMap::new(),
        false,
        1,
        0,
    );
    let manifest = ScenarioManifest::parse_str(
        r#"{"schema_version":1,"name":"storage-crash",
            "windows":{"warmup_ns":10,"measurement_ns":30},
            "hosts":{"count":1,"storage_budget_bytes":65536},
            "dag":{"depth":0,"leaf_bytes":4},"replication":{"enabled":false}}"#,
    )
    .unwrap();
    observer.observe_storage(&manifest, &[]).unwrap();
    let encode =
        |data: &[u8]| encode_fixture_node(&DagNode::leaf(data), WriteEncryption::None).unwrap();
    let leaf = encode(b"data");
    let stray = encode(b"unknown");
    let pending = encode(b"not flushed");
    let cid = leaf.cid().clone();
    let raw_len = leaf.raw_bytes().len() as u128;
    let stray_len = stray.raw_bytes().len() as u128;
    let writer = store.clone();
    sim.block_on(async move {
        for object in [&leaf, &stray] {
            writer
                .put_object(object.cid(), object.raw_bytes().into())
                .await
                .unwrap();
        }
        writer.pin_object(leaf.cid()).await.unwrap();
        writer.flush().await.unwrap();
        writer
            .put_object(pending.cid(), pending.raw_bytes().into())
            .await
            .unwrap();
        writer.unpin_object(leaf.cid()).await.unwrap();
    })
    .unwrap();
    let usage = store.usage_snapshot();
    assert!(usage.has_unflushed_changes);
    observer.register_initial_edition(one_leaf(&cid), 0);
    observer.snapshot_at_warm(10);
    sim.crash_and_restart_host(id).unwrap();
    assert!(!store.usage_snapshot().has_unflushed_changes);
    sim.sleep_host(id).unwrap();
    observer.on_host_slept(id, 12);
    sim.wake_host(id).unwrap();
    observer.on_host_woke(id, 23);
    assert!(store.corrupt_stored_object(&cid));
    observer.on_host_flushed(id, 25);
    sim.depart_host(id).unwrap();
    observer
        .begin_departure_wave(0, 30, 10, 1, &[id], true)
        .unwrap();
    let stage = observer
        .finish(10, 40, BTreeMap::new(), BTreeMap::new())
        .unwrap();
    let report = observer.take_storage_report().unwrap();
    SeedHostingCost::from_stage2(&stage)
        .unwrap()
        .reconcile_storage_windows(
            &stage.storage_timeline,
            report.warmup.integrals(),
            report.measurement.integrals(),
        )
        .unwrap();
    let bill = &report.measurement.hosts[&id];
    assert_eq!(
        report.warmup.aggregate.durable(),
        10 * u128::from(usage.durable_bytes())
    );
    assert_eq!(bill.durable(), 20 * u128::from(usage.durable_bytes()));
    assert_eq!(bill.pinned, 20 * raw_len);
    assert_eq!(bill.current, 15 * 4);
    assert_eq!(bill.unknown, 20 * stray_len + 5 * raw_len);
    assert_eq!(bill.unreclaimed, 0);
}

// Record actual protocol draws, not a fresh stream derived after the run.
type Draws = Arc<Mutex<Vec<Vec<u8>>>>;
struct RecordingSource(ChaCha20RngSource, Draws);
struct RecordingStream(ChaCha20Rng, Draws);

impl RngSource for RecordingSource {
    fn substream(&self, tag: &str) -> RngStream {
        RngStream::new(Box::new(RecordingStream(
            self.0.derive_chacha(tag),
            self.1.clone(),
        )))
    }

    fn crypto_stream(&self, tag: &str) -> CryptoRngStream {
        self.0.crypto_stream(tag)
    }

    fn scope(&self, tag: &str) -> Box<dyn RngSource> {
        Box::new(Self(self.0.derive_scope(tag), self.1.clone()))
    }
}

impl DeterministicRng for RecordingStream {
    fn next_u64(&mut self) -> u64 {
        u64::from_le_bytes(self.fill_array())
    }

    fn next_u32(&mut self) -> u32 {
        u32::from_le_bytes(self.fill_array())
    }

    fn fill_bytes(&mut self, dest: &mut [u8]) {
        self.0.fill_bytes(dest);
        self.1.lock().unwrap().push(dest.to_vec());
    }
}

#[test]
fn observing_flushes_preserves_replication_jitter_draws_and_ordered_events() {
    let replay = |observe| {
        let mut sim = Simulator::new(SimConfig::new(449).with_tie_breaking(TieBreakingMode::Chaos));
        let ctx = sim.add_host(HostConfig::new(65536)).unwrap();
        let observer = Stage2Observer::new(
            BTreeMap::from([(ctx.host_id(), ctx.store().clone())]),
            BTreeMap::new(),
            true,
            1,
            0,
        );
        let draws = Draws::default();
        let rng = RecordingSource(ctx.rng_source().as_ref().clone(), draws.clone());
        let store = SamplingLocalStore::new(
            ctx.host_id(),
            ctx.store().clone(),
            ctx.clock_arc(),
            observer.downgrade(),
        );
        let host = Arc::new(Host::new(
            collective_host::HostConfig::new(ctx.peer_id().clone())
                .with_replication(ReplicationConfig::new().with_k_target(1)),
            HostCapabilities::new(
                ctx.clock_arc(),
                Arc::new(rng),
                ctx.tasks().child_group(),
                ctx.transport_arc(),
                Arc::new(store),
            ),
        ));
        if observe {
            let manifest = ScenarioManifest::parse_str(
                r#"{"schema_version":1,"name":"storage-jitter","windows":{"measurement_ms":1000},
                    "hosts":{"count":1,"storage_budget_bytes":65536},"dag":{"depth":0,"leaf_bytes":4},
                    "replication":{"k_target":1}}"#,
            ).unwrap();
            observer
                .observe_storage(&manifest, std::slice::from_ref(&host))
                .unwrap();
        }
        host.start().unwrap();
        sim.run_until_stalled().unwrap();
        let leaf = encode_fixture_node(&DagNode::leaf(b"data"), WriteEncryption::None).unwrap();
        let cid = leaf.cid().clone();
        let writer = host.clone();
        sim.block_on(async move { writer.write_objects([leaf], &[]).await.unwrap() })
            .unwrap();
        assert!(host.volunteer_root(cid.clone()));
        observer.register_initial_edition(one_leaf(&cid), 0);
        observer.snapshot_at_warm(0);
        sim.run_until(InstantNs::from_nanos(1_000_000_000)).unwrap();
        observer
            .finish(0, 1_000_000_000, BTreeMap::new(), BTreeMap::new())
            .unwrap();
        if observe {
            let bill = observer
                .take_storage_report()
                .unwrap()
                .measurement
                .aggregate;
            assert!(bill.volunteered > 0);
            assert_eq!(bill.both, 0);
        }
        let draws = std::mem::take(&mut *draws.lock().unwrap());
        assert!(draws.len() >= 2); // startup and the new-root wake
        (draws, sim.trace_events())
    };
    assert_eq!(replay(true), replay(false));
}
