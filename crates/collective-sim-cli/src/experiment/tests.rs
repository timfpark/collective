use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::{
    DagNode, Host, HostCapabilities, HostConfig, OP_GET_OBJECT, PeerOrder, encode_dag_node_object,
};
use collective_object::{
    Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectRef, WriteEncryption,
};
use collective_runtime::Semaphore;
use collective_sim::{HostConfig as SimHostConfig, HostId, NetworkProfile, SimConfig, Simulator};
use collective_storage::shard_index::ShardIndex;
use collective_storage::{LocalStore, PartitionConfig, partition_dag};

use super::transfer::Node;
use super::wire::{GET_INDEX, peer};
use super::{Arm, Trial};

#[test]
fn a_cold_read_hands_off_at_the_boundary_without_copying_ancestors() {
    fn encode(node: DagNode) -> (Cid, Vec<u8>) {
        encode_dag_node_object(
            &node,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .unwrap()
        .into_parts()
    }
    let payload = vec![71; 4096];
    let (leaf, leaf_bytes) = encode(DagNode::leaf(payload.clone()));
    let (branch, branch_bytes) = encode(DagNode::branch([(
        b"leaf",
        ObjectRef::public(leaf.clone()),
    )]));
    let (root, root_bytes) = encode(DagNode::branch([(
        b"branch",
        ObjectRef::public(branch.clone()),
    )]));
    let size = (leaf_bytes.len() + branch_bytes.len()) as u64;
    let root_size = root_bytes.len() as u64;
    let objects = BTreeMap::from([
        (root.clone(), root_bytes),
        (branch.clone(), branch_bytes),
        (leaf.clone(), leaf_bytes),
    ]);
    let arm = Arm {
        cuts: PartitionConfig::new(1, size, size),
        ..Arm::control(size)
    };
    let trial = Trial::new(arm);
    let index = Arc::new(ShardIndex::new(
        partition_dag(&root, &objects, arm.cuts).unwrap(),
        arm.index,
        arm.hint,
    ));
    assert_eq!(index.partition().cuts().len(), 2);
    let mut sim = Simulator::new(
        SimConfig::new(97).with_default_network_profile(NetworkProfile::institutional_fiber()),
    );
    let mut nodes = Vec::new();
    for i in 0..3 {
        let ctx = sim
            .add_host_with_id(HostId::new(i), SimHostConfig::new(1 << 20))
            .unwrap();
        let host = Host::new(
            HostConfig::new(ctx.peer_id().clone())
                .with_known_peers([peer(0), peer(1)])
                .with_peer_order(PeerOrder::Configured),
            HostCapabilities::new(
                ctx.clock_arc(),
                ctx.rng_source_arc(),
                ctx.tasks().child_group(),
                ctx.transport_arc(),
                ctx.store_arc(),
            ),
        );
        let (host, handler) = trial.wire_host(host, ctx.store(), ctx.transport_arc());
        assert!(ctx.register_handler(handler));
        host.start().unwrap();
        nodes.push(Node {
            host: Arc::new(host),
            store: ctx.store().clone(),
            transport: ctx.transport().clone(),
            gate: Semaphore::new(1),
        });
    }
    let nodes = Arc::new(nodes);
    let providers = Arc::clone(&nodes);
    let citation = root.clone();
    let route = Arc::clone(&index);
    let catalog = Arc::clone(&trial.catalog);
    sim.block_on(async move {
        providers[0].copy_index(&route, None).await.unwrap();
        for cut in route.partition().cuts() {
            let i = usize::from(!cut.owned.contains(&citation));
            let node = &providers[i];
            for cid in &cut.owned {
                node.store
                    .put_object(cid, Arc::from(objects[cid].as_slice()))
                    .await
                    .unwrap();
            }
            node.store.flush().await.unwrap();
            node.copy_cut(cut, false, None).await.unwrap();
            trial
                .catalog
                .lock()
                .unwrap()
                .holders
                .insert(cut.shard.shard_id().clone(), BTreeSet::from([i]));
        }
        let mut catalog = trial.catalog.lock().unwrap();
        catalog.indexes.insert(citation, BTreeSet::from([0]));
        catalog.editions.push(route);
    })
    .unwrap();
    assert_eq!(
        nodes[0].store.durable_object_cids(),
        BTreeSet::from([root.clone()])
    );
    assert_eq!(
        nodes[1].store.durable_object_cids(),
        BTreeSet::from([branch.clone(), leaf.clone()])
    );
    let reader = Arc::clone(&nodes[2].host);
    let start = ObjectRef::public(root.clone());
    let read = sim
        .block_on(async move {
            reader
                .resolve_dag_node_path(&start, &["branch", "leaf"])
                .await
        })
        .unwrap()
        .unwrap();
    assert_eq!(read.path_cids, [root, branch, leaf]);
    assert_eq!(read.value, DagNode::leaf(payload));
    assert_eq!(read.telemetry.remote_fetches, 3);
    let stats = |i| sim.host_network_telemetry(HostId::new(i)).unwrap();
    assert_eq!(
        stats(0).operation_telemetry(&OP_GET_OBJECT).tx_bytes,
        root_size
    );
    assert_eq!(stats(1).operation_telemetry(&OP_GET_OBJECT).tx_bytes, size);
    // One verified directory lookup, then three object reads without a
    // speculative request to the wrong side of the boundary.
    assert_eq!(stats(2).requests_sent, 4);
    assert_eq!(catalog.lock().unwrap().read_metadata_round_trips, 1);
    assert_eq!(
        stats(2).operation_telemetry(&GET_INDEX).rx_bytes,
        index.index_blocks().next().unwrap().bytes().len() as u64
    );
}
