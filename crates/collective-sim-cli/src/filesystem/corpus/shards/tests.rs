use collective_host::OP_GET_MANIFEST_PAGE;
use collective_sim::{HostId, SimFaultAction};
use collective_storage::LocalStore;

use super::*;

fn setup() -> (Cluster, Publication) {
    let fixture = ready(inputs::build(Factor::InlineCutoff)).unwrap();
    let [publication, _] = fixture.arms;
    let first = &publication.snapshots[0];
    let (cluster, window) = Cluster::start(
        1000,
        &HostConfig::new(copies::BUDGET),
        fixture.steps.len() - 1,
        first.root.cid(),
        &first.objects,
    )
    .unwrap();
    assert!(window.elapsed_ns.is_some());
    (cluster, publication)
}

#[test]
fn indexes_without_manifests_do_not_converge_or_seed_the_next_edit() {
    let (mut cluster, publication) = setup();
    cluster.sim.set_persistent_fault(
        None,
        None,
        Some(OP_GET_MANIFEST_PAGE),
        SimFaultAction::SilentDrop,
    );
    let before = cluster.sim.network_telemetry().total_tx_bytes();
    let edit = &publication.snapshots[1];
    let window = cluster.edit(1, edit.root.cid(), &edit.objects).unwrap();
    let sent = cluster.sim.network_telemetry().total_tx_bytes() - before;
    let row = window.observations.as_object().unwrap();
    assert_eq!(window.elapsed_ns, None);
    assert_eq!(window.bytes_to_target, None);
    assert_eq!(row["time_to_target_ns"], Json::Null);
    assert_eq!(row["bytes_to_target"], Json::Null);
    assert_eq!(row["min_index_copies"], Json::uint(3));
    assert_eq!(row["min_shard_copies"], Json::uint(1));
    let observed = row["observed"].as_object().unwrap();
    assert_eq!(observed["tx_bytes"], Json::uint(sent));
    assert!(observed["manifest_tx_bytes"].as_u64().unwrap() > 0);
    assert!(observed["failed_requests"].as_u64().unwrap() > 1);
    let next = &publication.snapshots[2];
    assert!(cluster.edit(2, next.root.cid(), &next.objects).is_err());
}

#[test]
fn a_lost_pin_or_corrupt_old_copy_invalidates_the_trial() {
    let (mut cluster, publication) = setup();
    let old = publication.snapshots[0].root.cid().clone();
    let store = cluster.sim.host_store(HostId::new(0)).unwrap();
    cluster
        .sim
        .block_on(async move {
            store.unpin_object(&old).await.unwrap();
            store.flush().await.unwrap();
        })
        .unwrap();
    assert!(cluster.storage().is_err());

    let (mut cluster, publication) = setup();
    let old = publication.snapshots[0].root.cid();
    let volunteer = cluster
        .sim
        .host_ids()
        .into_iter()
        .skip(1)
        .find_map(|id| {
            let store = cluster.sim.host_store(id).unwrap();
            store.contains_durable_object(old).then_some(store)
        })
        .unwrap();
    assert!(volunteer.corrupt_stored_object(old));
    let edit = &publication.snapshots[1];
    assert!(cluster.edit(1, edit.root.cid(), &edit.objects).is_err());
}
