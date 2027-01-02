use collective_object::{
    CompressionCodec, EncodedObject, FormatPolicy, ObjectBounds, ObjectRef, WriteEncryption,
    encode_object,
};
use collective_sim::HostConfig;
use collective_storage::LocalStore;
use collective_transport::ReachabilityMode;

use super::*;
use crate::stage2::LogicalLeafEntry;

fn setup() -> (Simulator, BTreeMap<HostId, SimLocalStore>, Timeline) {
    let manifest = ScenarioManifest::parse_str(
        r#"{
            "schema_version": 1, "name": "replica-observation",
            "windows": {"warmup_ms": 1000, "measurement_ms": 10000},
            "hosts": {"count": 5, "storage_budget_bytes": 65536},
            "dag": {"depth": 1, "fan_out": 2, "leaf_bytes": 512, "publisher_hosts": [0]},
            "replication": {"k_target": 3, "volunteer_hosts": [3]}
        }"#,
    )
    .unwrap();
    let mut sim = Simulator::with_seed(1);
    let mut stores = BTreeMap::new();
    for n in 0..5 {
        let mut cfg = HostConfig::new(65536);
        if n == 2 {
            cfg = cfg.with_reachability(ReachabilityMode::NatRestricted);
        }
        let host = sim.add_host_with_id(HostId(n), cfg).unwrap();
        stores.insert(host.host_id(), host.store().clone());
    }
    let timeline = Timeline::new(&sim, &manifest).unwrap();
    (sim, stores, timeline)
}

fn encode(mut links: Vec<Cid>, data: &[u8]) -> EncodedObject {
    links.sort();
    encode_object(
        &links,
        data,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap()
}

fn edition(paths: Vec<Vec<Cid>>) -> ActiveEdition {
    ActiveEdition {
        edition_index: 0,
        root_ref: ObjectRef::public(paths[0][0].clone()),
        envelope_cid: None,
        member_cids: paths.iter().flatten().cloned().collect(),
        leaf_entries: paths
            .into_iter()
            .enumerate()
            .map(|(leaf_position, path_cids)| LogicalLeafEntry {
                cid: path_cids.last().unwrap().clone(),
                leaf_position,
                revision: 0,
                logical_bytes: 1,
                path_cids,
            })
            .collect(),
        leaf_paths: vec![],
        leaf_payloads: vec![],
        retired: false,
        in_u_corpus: true,
    }
}

#[test]
fn fixed_disk_timeline_rejects_aliases_and_never_counts_a_volatile_or_corrupt_copy() {
    let (mut sim, stores, _) = setup();
    let store = stores[&HostId(0)].clone();
    let mut timeline = DiskTimeline::default();
    let awake = BTreeSet::new();
    assert!(
        timeline
            .sample((0, 0), &[store.clone(), store.clone()], &awake)
            .is_err()
    );
    let object = encode(vec![], b"not flushed");
    let cid = object.cid().clone();
    let writer = store.clone();
    sim.block_on(async move {
        writer
            .put_object(object.cid(), object.raw_bytes().into())
            .await
            .unwrap();
    })
    .unwrap();
    let disks = std::slice::from_ref(&store);
    timeline.sample((0, 1), disks, &awake).unwrap();
    assert!(timeline.changes().is_empty());
    let writer = store.clone();
    sim.block_on(async move { writer.flush().await })
        .unwrap()
        .unwrap();
    timeline.sample((0, 2), disks, &awake).unwrap();
    assert!(timeline.changes()[&((0, 2), HostId(0), cid.clone())].is_some());
    assert!(store.corrupt_stored_object(&cid));
    assert!(timeline.sample((1, 0), disks, &awake).is_err());
}

#[test]
fn one_extra_kib_for_two_hours_is_not_two_extra_disks() {
    const HOUR: u64 = 3_600_000_000_000;
    let (mut sim, mut stores, mut timeline) = setup();
    let header = encode(vec![], &[]).raw_bytes().len();
    let leaf = encode(vec![], &vec![42; 1024 - header]);
    let ed = edition(vec![vec![leaf.cid().clone()]]);
    // Slot 4 is a second identity on disk 0, not another physical copy.
    stores.insert(HostId(4), stores[&HostId(0)].clone());
    timeline.report.sites.get_mut(&HostId(4)).unwrap().disk = HostId(0);
    let volunteer = stores[&HostId(3)].clone();
    let writers = stores.clone();
    sim.block_on(async move {
        for n in 0..4 {
            let store = &writers[&HostId(n)];
            store
                .put_object(leaf.cid(), leaf.raw_bytes().into())
                .await
                .unwrap();
            if n == 0 {
                store.pin_object(leaf.cid()).await.unwrap();
            }
            if n != 3 {
                store.flush().await.unwrap();
            }
        }
    })
    .unwrap();
    let observer = Stage2Observer::new(stores, BTreeMap::new(), false, 3, 0);
    observer.observe_replicas(timeline);
    observer.register_initial_edition(ed, 0);
    sim.block_on(async move { volunteer.flush().await.unwrap() })
        .unwrap();
    observer.on_host_flushed(HostId(3), HOUR);
    sim.sleep_host(HostId(3)).unwrap();
    observer.on_host_slept(HostId(3), 2 * HOUR);
    sim.wake_host(HostId(3)).unwrap();
    observer.on_host_woke(HostId(3), 5 * HOUR / 2);
    sim.depart_host(HostId(3)).unwrap();
    observer
        .begin_departure_wave(0, 3 * HOUR, HOUR, 3, &[HostId(3)], false)
        .unwrap();
    observer
        .finish(0, 4 * HOUR, BTreeMap::new(), BTreeMap::new())
        .unwrap();
    let report = observer.take_replica_report().unwrap();
    let initial = &report.samples[&0];
    assert_eq!(initial.actual[&3], 1024); // no credit for the volatile write
    assert_eq!(initial.reachable[&2], 1024); // outbound-only holder
    assert_eq!(initial.pinned_bytes, 1024);
    assert_eq!(report.samples[&HOUR].domains[&2], 1024);
    assert_eq!(report.samples[&(2 * HOUR)].actual[&4], 1024);
    assert_eq!(report.samples[&(2 * HOUR)].reachable[&2], 1024);
    assert_eq!(report.samples[&(5 * HOUR / 2)].reachable[&3], 1024);
    assert_eq!(report.samples[&(3 * HOUR)].actual[&3], 1024);
    let summary = report.window(0, 4 * HOUR, 3);
    let window = summary.as_object().unwrap();
    let actual = window["actual"].as_object().unwrap();
    assert_eq!(actual["surplus_byte_hours"].as_f64(), Some(2048.0));
    assert_eq!(actual["peak_copies_per_cid"].as_u64(), Some(4));
    assert_eq!(
        window["voluntary_surplus_byte_hours"].as_f64(),
        Some(2048.0)
    );
    assert_eq!(window["other_surplus_byte_hours"].as_f64(), Some(0.0));
    let bins = actual["data_byte_ns"].as_object().unwrap();
    assert_eq!(bins["target"].as_u64(), Some(2048 * HOUR));
    assert_eq!(bins["above_target"], bins["target"]);
}

#[test]
fn a_split_diamond_can_survive_without_a_complete_holder_but_not_a_corrupt_parent() {
    let (mut sim, stores, timeline) = setup();
    let leaf = encode(vec![], b"shared");
    let left = encode(vec![leaf.cid().clone()], b"left");
    let right = encode(vec![leaf.cid().clone()], b"right");
    let root = encode(vec![left.cid().clone(), right.cid().clone()], b"root");
    let ed = edition(vec![
        vec![root.cid().clone(), left.cid().clone(), leaf.cid().clone()],
        vec![root.cid().clone(), right.cid().clone(), leaf.cid().clone()],
    ]);
    let size: u64 = [&leaf, &left, &right, &root]
        .iter()
        .map(|o| o.raw_bytes().len() as u64)
        .sum();
    let lost = left.cid().clone();
    let lost_bytes = left.raw_bytes().len() as u64;
    stores[&HostId(3)].set_budget(0).unwrap();
    stores[&HostId(4)].set_budget(0).unwrap();
    let writers = stores.clone();
    sim.block_on(async move {
        for (n, objects) in [
            (0, vec![&root, &left, &right, &leaf]),
            (1, vec![&root, &right, &leaf]),
            (2, vec![&left]),
        ] {
            let store = &writers[&HostId(n)];
            for object in objects {
                store
                    .put_object(object.cid(), object.raw_bytes().into())
                    .await
                    .unwrap();
            }
            if n == 0 {
                store.pin_object(root.cid()).await.unwrap();
            }
            store.flush().await.unwrap();
        }
    })
    .unwrap();
    let observer = Stage2Observer::new(stores.clone(), BTreeMap::new(), false, 3, 0);
    observer.observe_replicas(timeline);
    observer.register_initial_edition(ed, 0);
    sim.depart_host(HostId(0)).unwrap();
    observer
        .begin_departure_wave(0, 1, 3, 3, &[HostId(0)], true)
        .unwrap();
    assert!(stores[&HostId(2)].corrupt_stored_object(&lost));
    observer.snapshot_at_warm(2);
    observer.mark_edition_retired(0, 4);
    let report = observer.take_replica_report().unwrap();
    assert_eq!(report.samples[&0].pinned_bytes, size);
    let split = &report.samples[&1];
    assert_eq!(split.feasible_k, 2);
    assert_eq!(split.required_cids, 4);
    assert_eq!(split.actual[&1], size);
    assert_eq!(split.durable.complete_root_copies, 0);
    assert_eq!(split.durable.roots_in_union, 1);
    assert_eq!(split.durable.paths_in_union, 2);
    assert_eq!(split.accessible.paths_in_union, 1);
    let damaged = &report.samples[&2];
    assert_eq!(damaged.durable.paths_in_union, 1);
    assert_eq!(damaged.durable.roots_in_union, 0);
    assert_eq!(damaged.actual[&0], lost_bytes);
    assert_eq!(damaged.actual[&1], size - lost_bytes);
    assert_eq!(report.samples[&4].required_bytes, 0);
    let summary = report.window(1, 4, 3);
    let actual = summary.as_object().unwrap()["actual"].as_object().unwrap();
    assert_eq!(
        actual["deficit_byte_ns"].as_u64(),
        Some(6 * size + 2 * lost_bytes)
    );
}

#[test]
fn evidence_is_distinct_recent_and_bounded_independently_of_storage() {
    let (_, _, mut timeline) = setup();
    let leaf = encode(vec![], b"test");
    let peer = HostId(0).to_peer_id();
    for at in [1, 2] {
        timeline
            .verified_get(at, &peer, leaf.cid().clone())
            .unwrap();
    }
    assert_eq!(timeline.report.recent_evidence(0, 10), 0);
    assert_eq!(timeline.report.recent_evidence(2, 10), 1);
    assert_eq!(timeline.report.recent_evidence(11, 10), 1);
    assert_eq!(timeline.report.recent_evidence(12, 10), 0);
    let observer = Stage2Observer::new(BTreeMap::new(), BTreeMap::new(), false, 3, 0);
    observer.observe_replicas(timeline);
    for at in 3..=MAX_DIAGNOSTICS as u64 + 1 {
        observer.verified_get(at, &peer, leaf.cid().clone());
    }
    assert!(observer.take_replica_report().is_err());
}
