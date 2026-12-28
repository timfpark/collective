use std::path::Path;

use collective_host::{DagNode, Host, HostCapabilities, ShardIntakeCaps};
use collective_object::{
    ObjectBounds, ObjectRef, SerializationCodec, WriteEncryption, decode_payload_codec_header,
    verify_and_decode_envelope,
};
use collective_runtime::Semaphore;
use collective_sim::{HostConfig as SimHostConfig, HostId, SimConfig, Simulator};
use collective_storage::shard_index::{HintKind, IndexLayout, ShardIndex};
use collective_storage::{PartitionConfig, partition_dag};

use super::*;
use crate::config::LoadedLinkProfile;
use crate::dag_workload::encode_fixture_node;
use crate::recovery::Boundary;
use crate::runner::workload_host_config;
use crate::stage2::ActiveEdition;

fn nodes(sim: &mut Simulator, profile: &LoadedLinkProfile) -> Vec<Node> {
    let (link, mode) = profile
        .config
        .resolve_cohort(Some("broadband"), None)
        .unwrap();
    (0..8)
        .map(|i| {
            let ctx = sim
                .add_host_with_id(
                    HostId::new(i),
                    SimHostConfig::new(1 << 20)
                        .with_network_profile(link)
                        .with_reachability(mode),
                )
                .unwrap();
            let host = Host::new(
                workload_host_config(ctx.peer_id().clone()),
                HostCapabilities::new(
                    ctx.clock_arc(),
                    ctx.rng_source_arc(),
                    ctx.tasks().child_group(),
                    ctx.transport_arc(),
                    ctx.store_arc(),
                ),
            );
            assert!(ctx.register_handler(host.peer_handler()));
            Node {
                host: Arc::new(host),
                store: ctx.store().clone(),
                transport: ctx.transport().clone(),
                gate: Semaphore::new(1),
            }
        })
        .collect()
}

async fn seed_boundaries(nodes: &[Node]) -> State {
    let (root, bytes) = encode_fixture_node(&DagNode::leaf(b"edition"), WriteEncryption::None)
        .unwrap()
        .into_parts();
    let cuts = PartitionConfig::new(1024, 32768, 4194304);
    let index = ShardIndex::new(
        partition_dag(&root, &BTreeMap::from([(root.clone(), bytes)]), cuts).unwrap(),
        IndexLayout::Flat,
        HintKind::None,
    );
    let edition = ActiveEdition {
        edition_index: 0,
        root_ref: ObjectRef::public(root.clone()),
        envelope_cid: None,
        leaf_entries: vec![],
        leaf_paths: vec![],
        leaf_payloads: vec![],
        member_cids: BTreeSet::from([root.clone()]),
        retired: false,
        in_u_corpus: true,
    };
    let publisher = &nodes[0].host;
    let boundary = Boundary::build(publisher, &edition, &index, cuts).unwrap();
    boundary.seed(publisher).await.unwrap();
    let mut state = State::default();
    let full = BTreeSet::from([0]);
    for cut in &boundary.cuts {
        for cid in &cut.owned {
            let raw = nodes[0].store.get_durable_object(cid).unwrap();
            let env = verify_and_decode_envelope(
                cid,
                &raw,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
            .unwrap();
            let (header, _) = decode_payload_codec_header(env.payload_section()).unwrap();
            assert_eq!(
                header.serialization(),
                SerializationCodec::DRAFT_NAMESPACED_V1
            );
        }
        nodes[0].copy_cut(cut, false, None).await.unwrap();
        let id = cut.shard.shard_id();
        let (cid, record) = publisher.archive_shard(&root, id, 3, 2).await.unwrap();
        let mut stripe = Stripe::new(cid, record);
        stripe.metadata.insert(0);
        for (i, target) in stripe.plan(&[1, 2, 3, 4, 5], &full, 3) {
            stripe
                .transfer(target, &full, &state.sleeping)
                .execute(&nodes[i], &root)
                .await
                .unwrap();
            stripe.finish(i, target, true);
        }
        state.stripes.insert(id.clone(), stripe);
    }
    state.boundaries.insert(0, boundary.cuts);
    state
}

#[test]
fn boundary_bootstrap_distinguishes_last_quorum_from_last_copy() {
    for name in ["direct", "tor"] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../../scenarios/profiles/{name}.json"));
        let profile = LoadedLinkProfile::from_path(&path).unwrap();
        for seed in 10000..=10019 {
            let mut sim = Simulator::new(SimConfig::new(seed));
            let nodes = Arc::new(nodes(&mut sim, &profile));
            let hosts = Arc::clone(&nodes);
            let mut state = sim
                .block_on(async move { seed_boundaries(&hosts).await })
                .unwrap();
            let cuts = state.boundaries[&0].clone();
            let mut holders = cuts
                .iter()
                .map(|c| (c.shard.shard_id().clone(), BTreeSet::from([0])))
                .collect::<BTreeMap<_, _>>();
            let audit = |state: &State, holders: &_| {
                Snapshot::take(&nodes, cuts.iter(), holders, state).unwrap()
            };
            let initial = audit(&state, &holders);
            assert_eq!(initial.one_full, 2);
            assert_eq!(initial.failure_margins, BTreeMap::from([(2, 2)]));

            // Five positions do not buy two spare disks if only one
            // inventory provider is known for the policy chain.
            let policy = cuts[0].shard.shard_id();
            state.stripes.get_mut(policy).unwrap().metadata = BTreeSet::from([3]);
            let limited = audit(&state, &holders);
            assert_eq!(limited.failure_margins, BTreeMap::from([(0, 1), (2, 1)]));

            // Two cold readers, both with the expected CIDs and provider hints.
            let reader = Arc::clone(&nodes[6].host);
            let source = nodes[0].host.peer_id().clone();
            let ids: Vec<_> = cuts.iter().flat_map(|c| c.owned.iter().cloned()).collect();
            let start = sim.now().as_nanos();
            let full = sim
                .block_on(async move {
                    let mut objects = BTreeMap::new();
                    for cid in ids {
                        let raw = reader
                            .peer_client()
                            .get_object(&source, &cid)
                            .await
                            .unwrap();
                        objects.insert(cid, raw.to_vec());
                    }
                    objects
                })
                .unwrap();
            let full_ns = sim.now().as_nanos() - start;
            assert_eq!(full.len(), 4);

            // Lose the full provider and two systematic positions.
            for i in 0..=2 {
                sim.depart_host(HostId::new(i)).unwrap();
                state.departed(i as usize);
            }
            for set in holders.values_mut() {
                set.clear();
            }
            let last = audit(&state, &holders);
            assert_eq!(last.boundary_full, 0);
            assert_eq!(last.boundary_no_full, 2);
            assert_eq!(last.boundary_archive_only, 2);
            assert_eq!(last.failure_margins, BTreeMap::from([(0, 2)]));
            let routes: Vec<_> = cuts
                .iter()
                .map(|cut| state.stripes[cut.shard.shard_id()].sources(&state.sleeping))
                .collect();
            let reader = Arc::clone(&nodes[7].host);
            let start = sim.now().as_nanos();
            let recovered = sim
                .block_on(async move {
                    let mut objects = BTreeMap::new();
                    for route in routes {
                        let mut session = reader.recovery(&route, ShardIntakeCaps::new());
                        objects.extend(session.read_objects().await.unwrap());
                        assert_eq!(session.interpolated_sources(), 2);
                    }
                    objects
                })
                .unwrap();
            let coded_ns = sim.now().as_nanos() - start;
            assert_eq!(full, recovered);
            let wire = |i| {
                let t = sim.host_network_telemetry(HostId::new(i)).unwrap();
                t.tx_bytes + t.rx_bytes
            };
            println!(
                "bootstrap {name} {seed} {full_ns} {} {coded_ns} {}",
                wire(6),
                wire(7)
            );

            state.sleeping.insert(3);
            let short = audit(&state, &holders);
            assert!(short.failure_margins.is_empty());
            assert_eq!(short.boundary_archive_only, 0);
        }
    }
}
