//! Offline edits and commits, explicit publication, and retirement suppression (ADR 0013, #75).

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_host::{
    CommitOptions, CommitParentRef, DagNodeEdit, EditOptions, GetObjectRequest, Host,
    HostCapabilities, HostConfig, OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_LIST_ROOTS, ObjectEncryption,
    PeerOrder, PublishAccessEnvelope, PublishError, PublishOptions, ReplicationConfig,
    ReplicationError, RetireError, RetireMode, RetireOptions, encode_get_object_request,
};
use collective_object::{
    Cid, CompressionCodec, EnvelopeVersion, ObjectKey, canonical_links_from_refs,
};
use collective_runtime::{
    ChaCha20RngSource, Clock, DurationNs, ManualClock, TaskGroup, TaskSpawner,
};
use collective_storage::{CompletenessStatus, LocalStore, LocalStoreError, MemoryLocalStore};
use collective_transport::{
    EndpointDescriptor, LoopbackPeerTransport, PeerId, PeerTransport, PeerTransportBackend,
    ReachabilityMode, RoutingPolicy, TransportError, TransportKind, TransportRouter,
};

use crate::harness::{
    FaultInjectStore, GatedOpTransport, RecordingTransport, TestCluster, TestSpawner,
    block_on_ready, build_and_publish_dag_node_tree, publish_test_dag,
};

#[test]
fn offline_edits_and_commits_stay_undiscoverable_until_explicit_publication_wrapped_and_unwrapped()
{
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let wire = Arc::new(RecordingTransport::new(Arc::clone(&loopback)));

    // -----------------------------------------------------------------------
    // Part A: Unwrapped data-root edits & public commits with full table (1/1)
    // -----------------------------------------------------------------------
    let editor_id = PeerId::from_static(b"pub-editor-unwrapped");
    let peer_id = PeerId::from_static(b"peer-unwrapped");

    let editor_mem = Arc::new(MemoryLocalStore::unlimited());
    let editor_store = Arc::new(FaultInjectStore::new(Arc::clone(&editor_mem)));
    let editor = Host::new(
        HostConfig::new(editor_id.clone())
            .with_known_peers([peer_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true)
                    .with_auto_track_published_roots(true)
                    .with_max_tracked_roots(1),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2100)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&editor_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(editor_id.clone(), editor.peer_handler());

    let peer_store = Arc::new(MemoryLocalStore::unlimited());
    let peer = Host::new(
        HostConfig::new(peer_id.clone())
            .with_known_peers([editor_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2101)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&peer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(peer_id.clone(), peer.peer_handler());

    // Build initial tree R1 locally (untracked via write_objects? Use publish_dag
    // with auto_track disabled? Here max_tracked_roots = 1, so we write R1 then
    // commit C1 and explicitly publish ONLY C1 to fill the 1/1 tracked table).
    let r1_tree = build_and_publish_dag_node_tree(
        &editor,
        ObjectEncryption::Public,
        &PublishOptions::new().with_pin_roots(true),
    );
    // Switch tracking from R1 to public commit C1 so C1 occupies the 1/1 slot.
    let c1 = block_on_ready(editor.commit_edition(
        Vec::new(),
        r1_tree.root_ref.clone(),
        "initial",
        &CommitOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    // Before untrack + publish_dag, C1 is NOT tracked even though it is pinned & flushed.
    assert_eq!(editor.tracked_roots(), vec![r1_tree.root_ref.cid().clone()]);
    assert!(editor.untrack_root(r1_tree.root_ref.cid()));
    block_on_ready(editor.publish_dag(
        [],
        c1.commit_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert_eq!(editor.tracked_roots(), vec![c1.commit_ref.cid().clone()]);

    // Peer replicates C1 -> R1 completely.
    let init_rep = block_on_ready(peer.reconcile_once()).unwrap();
    assert_eq!(init_rep.roots_discovered, 1);
    assert_eq!(
        block_on_ready(peer.root_completeness(c1.commit_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // Save local edit R2 and local commit C2 while editor's tracking table is FULL (1/1).
    wire.clear_calls();
    let r2_edit = block_on_ready(editor.edit_dag_node(
        &r1_tree.root_ref,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"leaf-a0-v2"),
        &EditOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    let c2 = block_on_ready(editor.commit_edition(
        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
        r2_edit.root_ref.clone(),
        "v2",
        &CommitOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    // Local edit + local commit issued ZERO peer calls, succeeded despite full
    // tracking table, pinned & flushed locally, and remain undiscoverable.
    assert!(wire.calls().is_empty());
    assert!(editor_mem.contains_durable_object(r2_edit.root_ref.cid()));
    assert!(editor_mem.contains_durable_object(c2.commit_ref.cid()));
    assert!(block_on_ready(editor_mem.is_pinned(r2_edit.root_ref.cid())).unwrap());
    assert!(block_on_ready(editor_mem.is_pinned(c2.commit_ref.cid())).unwrap());
    assert_eq!(editor.tracked_roots(), vec![c1.commit_ref.cid().clone()]);

    assert_eq!(
        block_on_ready(peer.peer_client().list_roots(&editor_id)).unwrap(),
        vec![c1.commit_ref.cid().clone()]
    );
    let pre_pub_editor_rep = block_on_ready(editor.reconcile_once()).unwrap();
    assert_eq!(pre_pub_editor_rep.roots_discovered, 0);
    let pre_pub_peer_rep = block_on_ready(peer.reconcile_once()).unwrap();
    assert_eq!(pre_pub_peer_rep.roots_discovered, 0);
    assert!(!peer_store.contains_durable_object(r2_edit.root_ref.cid()));
    assert!(!peer_store.contains_durable_object(c2.commit_ref.cid()));

    // Explicit publication while tracking table is full surfaces TrackedRootsFull
    // without advertising C2.
    assert_eq!(
        block_on_ready(editor.publish_dag(
            [],
            c2.commit_ref.clone(),
            &PublishOptions::new().with_pin_roots(true),
        )),
        Err(PublishError::TrackedRootsFull {
            root_cid: c2.commit_ref.cid().clone(),
            limit: 1,
        })
    );
    assert_eq!(
        block_on_ready(editor.announce_root(c2.commit_ref.cid())),
        Err(ReplicationError::TrackedRootsFull {
            root_cid: c2.commit_ref.cid().clone(),
            limit: 1,
        })
    );
    assert_eq!(
        block_on_ready(peer.peer_client().list_roots(&editor_id)).unwrap(),
        vec![c1.commit_ref.cid().clone()]
    );

    // Free the slot, then verify flush failure surfaces cleanly WITHOUT advertising C2.
    assert!(editor.untrack_root(c1.commit_ref.cid()));
    editor_store.fail_next_flush(LocalStoreError::Io("injected publish flush failure".into()));
    assert!(matches!(
        block_on_ready(editor.publish_dag(
            [],
            c2.commit_ref.clone(),
            &PublishOptions::new().with_pin_roots(true),
        )),
        Err(PublishError::LocalStore(LocalStoreError::Io(_)))
    ));
    assert!(editor.tracked_roots().is_empty());
    assert!(
        block_on_ready(peer.peer_client().list_roots(&editor_id))
            .unwrap()
            .is_empty()
    );

    // Explicit publication after flush advertises ONLY C2 (not R2 separately),
    // and peer pulls ONLY the missing delta (C2 + 3 changed DAG objects).
    block_on_ready(editor.publish_dag(
        [],
        c2.commit_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert_eq!(
        block_on_ready(peer.peer_client().list_roots(&editor_id)).unwrap(),
        vec![c2.commit_ref.cid().clone()]
    );

    wire.clear_calls();
    let pub_rep = block_on_ready(peer.reconcile_once()).unwrap();
    assert_eq!(pub_rep.roots_discovered, 1);
    assert_eq!(pub_rep.total_objects_pulled, 4); // C2 + R2 + branch-a' + slot-0'
    assert_eq!(
        block_on_ready(peer.root_completeness(c2.commit_ref.cid())).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    let fetched_cids: BTreeSet<Cid> = wire
        .calls()
        .into_iter()
        .filter(|c| c.op == OP_GET_OBJECT)
        .map(|c| {
            collective_host::decode_get_object_request(&c.payload)
                .unwrap()
                .into_cid()
        })
        .collect();
    let mut expected_delta: BTreeSet<Cid> = r2_edit
        .diff
        .exact_new_cids()
        .unwrap()
        .iter()
        .cloned()
        .collect();
    expected_delta.insert(c2.commit_ref.cid().clone());
    assert_eq!(fetched_cids, expected_delta);
    assert!(!fetched_cids.contains(r1_tree.branch_b.cid()));
    assert!(!fetched_cids.contains(r1_tree.a_slot_1.cid()));
    assert!(!fetched_cids.contains(r1_tree.b_slot_0.cid()));

    // Remote-assisted edit preparation (allow_remote_fetch = true) still fetches
    // missing ancestors from peers, yet keeps the newly saved edit undiscoverable.
    let shard_id = PeerId::from_static(b"shard-remote-editor");
    let shard_store = Arc::new(MemoryLocalStore::unlimited());
    let shard_host = Host::new(
        HostConfig::new(shard_id.clone())
            .with_known_peers([editor_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_auto_track_published_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2102)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&shard_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(shard_id.clone(), shard_host.peer_handler());

    wire.clear_calls();
    let remote_edit = block_on_ready(
        shard_host.edit_dag_node(
            &r2_edit.root_ref,
            DagNodeEdit::set_leaf(["branch-b", "slot-0"], b"leaf-b0-remote-v3"),
            &EditOptions::new()
                .with_allow_remote_fetch(true)
                .with_pin_roots(true),
        ),
    )
    .unwrap();
    assert!(remote_edit.read_telemetry.remote_fetches > 0);
    assert!(shard_store.contains_durable_object(remote_edit.root_ref.cid()));
    assert!(shard_host.tracked_roots().is_empty());
    assert!(
        block_on_ready(peer.peer_client().list_roots(&shard_id))
            .unwrap()
            .is_empty()
    );
    // Explicitly publishing the commitless bare data root makes only R3 discoverable.
    block_on_ready(shard_host.publish_dag(
        [],
        remote_edit.root_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert_eq!(
        block_on_ready(peer.peer_client().list_roots(&shard_id)).unwrap(),
        vec![remote_edit.root_ref.cid().clone()]
    );

    // -----------------------------------------------------------------------
    // Part B: Wrapped (keyed + AccessEnvelope) edit & commit + capacity/flush failures
    // -----------------------------------------------------------------------
    let alice_key = ObjectKey::from_array([0x51; 32]);
    let w_editor_id = PeerId::from_static(b"pub-editor-wrapped");
    let w_peer_id = PeerId::from_static(b"peer-wrapped");

    let w_editor_mem = Arc::new(MemoryLocalStore::unlimited());
    let w_editor_store = Arc::new(FaultInjectStore::new(Arc::clone(&w_editor_mem)));
    let w_editor = Host::new(
        HostConfig::new(w_editor_id.clone())
            .with_known_peers([w_peer_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true)
                    .with_auto_track_published_roots(true)
                    .with_max_tracked_roots(1),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2110)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&w_editor_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(w_editor_id.clone(), w_editor.peer_handler());

    let w_peer_store = Arc::new(MemoryLocalStore::unlimited());
    let w_peer = Host::new(
        HostConfig::new(w_peer_id.clone())
            .with_known_peers([w_editor_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2111)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&wire) as Arc<dyn PeerTransport>,
            Arc::clone(&w_peer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(w_peer_id, w_peer.peer_handler());

    // Initial keyed tree wrapped in E1 (fills 1/1 tracked_roots slot).
    let w_r1 = build_and_publish_dag_node_tree(
        &w_editor,
        ObjectEncryption::Keyed,
        &PublishOptions::new()
            .with_pin_roots(true)
            .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                alice_key.clone()
            ])),
    );
    let e1_cid = w_r1.envelope_cid.clone().unwrap();
    assert_eq!(w_editor.tracked_roots(), vec![e1_cid.clone()]);
    let w_init = block_on_ready(w_peer.reconcile_once()).unwrap();
    assert_eq!(w_init.roots_discovered, 1);
    assert_eq!(
        block_on_ready(w_peer.root_completeness(&e1_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // Save local keyed edit R2 (with local E2_edit) and local keyed commit C2
    // (and local wrapped commit C2_w) while tracking table is FULL (1/1).
    wire.clear_calls();
    let w_r2 = block_on_ready(
        w_editor.edit_dag_node(
            &w_r1.root_ref,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"keyed-a0-v2"),
            &EditOptions::new()
                .with_pin_roots(true)
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                    alice_key.clone()
                ])),
        ),
    )
    .unwrap();
    let w_c2 = block_on_ready(w_editor.commit_edition(
        Vec::new(),
        w_r2.root_ref.clone(),
        "keyed v2",
        &CommitOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    let w_c2_wrapped = block_on_ready(
        w_editor.commit_edition(
            Vec::new(),
            w_r2.root_ref.clone(),
            "keyed v2 wrapped",
            &CommitOptions::new()
                .with_pin_roots(true)
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                    alice_key.clone()
                ])),
        ),
    )
    .unwrap();
    assert!(wire.calls().is_empty());
    assert_eq!(w_editor.tracked_roots(), vec![e1_cid.clone()]);
    assert_eq!(
        block_on_ready(w_peer.peer_client().list_roots(&w_editor_id)).unwrap(),
        vec![e1_cid.clone()]
    );
    assert_eq!(
        block_on_ready(w_peer.reconcile_once())
            .unwrap()
            .roots_discovered,
        0
    );

    // Wrapped publication failures: TrackedRootsFull, CapacityExceeded, and flush Io.
    let e2_edit_env = w_r2.access_envelope.as_ref().unwrap();
    let e2_commit_env = w_c2_wrapped.access_envelope.as_ref().unwrap();
    assert!(matches!(
        block_on_ready(w_editor.publish_access_envelope(&e2_edit_env.envelope, true)),
        Err(PublishError::TrackedRootsFull { limit: 1, .. })
    ));
    assert!(matches!(
        block_on_ready(
            w_editor.publish_dag(
                [],
                w_c2.commit_ref.clone(),
                &PublishOptions::new()
                    .with_pin_roots(true)
                    .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                        alice_key.clone()
                    ])),
            )
        ),
        Err(PublishError::TrackedRootsFull { limit: 1, .. })
    ));

    // Free E1's slot; test LocalStore CapacityExceeded on writing a new wrapped envelope.
    assert!(w_editor.untrack_root(&e1_cid));
    let usage_before = w_editor_mem.usage_snapshot();
    w_editor_mem
        .set_budget(usage_before.durable_bytes())
        .unwrap();
    assert!(matches!(
        block_on_ready(
            w_editor.publish_dag(
                [],
                w_c2.commit_ref.clone(),
                &PublishOptions::new()
                    .with_pin_roots(true)
                    .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                        alice_key.clone()
                    ])),
            )
        ),
        Err(PublishError::LocalStore(
            LocalStoreError::CapacityExceeded { .. }
        ))
    ));
    assert!(w_editor.tracked_roots().is_empty());
    assert!(
        block_on_ready(w_peer.peer_client().list_roots(&w_editor_id))
            .unwrap()
            .is_empty()
    );

    // Restore budget; test flush failure on publish_access_envelope and wrapped publish_dag.
    w_editor_mem
        .set_budget(usage_before.durable_bytes() + 1024 * 1024)
        .unwrap();
    w_editor_store.fail_next_flush(LocalStoreError::Io("wrapped env flush failed".into()));
    assert!(matches!(
        block_on_ready(w_editor.publish_access_envelope(&e2_commit_env.envelope, true)),
        Err(PublishError::LocalStore(LocalStoreError::Io(_)))
    ));
    assert!(w_editor.tracked_roots().is_empty());

    // Explicit wrapped publication after flush advertises ONLY the outer AccessEnvelope E2,
    // never the inner commit or data root, and peer pulls only the missing delta.
    let published_wrapped = block_on_ready(
        w_editor.publish_dag(
            [],
            w_c2.commit_ref.clone(),
            &PublishOptions::new()
                .with_pin_roots(true)
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    let e2_cid = published_wrapped.access_envelope.unwrap().cid;
    assert_eq!(w_editor.tracked_roots(), vec![e2_cid.clone()]);
    assert_eq!(
        block_on_ready(w_peer.peer_client().list_roots(&w_editor_id)).unwrap(),
        vec![e2_cid.clone()]
    );

    wire.clear_calls();
    let w_rep = block_on_ready(w_peer.reconcile_once()).unwrap();
    assert_eq!(w_rep.roots_discovered, 1);
    assert_eq!(w_rep.total_objects_pulled, 5); // E2 + C2 + R2 + branch-a' + slot-0'
    assert_eq!(
        block_on_ready(w_peer.root_completeness(&e2_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );
    let w_fetched: BTreeSet<Cid> = wire
        .calls()
        .into_iter()
        .filter(|c| c.op == OP_GET_OBJECT)
        .map(|c| {
            collective_host::decode_get_object_request(&c.payload)
                .unwrap()
                .into_cid()
        })
        .collect();
    assert!(w_fetched.contains(&e2_cid));
    assert!(w_fetched.contains(w_c2.commit_ref.cid()));
    assert!(!w_fetched.contains(w_r1.branch_b.cid()));
    assert!(!w_fetched.contains(w_r1.a_slot_1.cid()));
    assert!(!w_fetched.contains(w_r1.b_slot_0.cid()));
}

#[test]
fn deliberate_retirement_suppresses_peer_lists_and_announcements_frees_slots_and_supports_opt_in() {
    let mut cluster = TestCluster::new();
    let keeper_id = PeerId::from_static(b"keeper-peer");
    let retirer_id = PeerId::from_static(b"retirer-peer");

    let (_, keeper, _keeper_store) = cluster.add_host(
        HostConfig::new(keeper_id.clone())
            .with_known_peers([retirer_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true),
            ),
        2200,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let (_, retirer, retirer_store) = cluster.add_host(
        HostConfig::new(retirer_id.clone())
            .with_known_peers([keeper_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true)
                    .with_max_tracked_roots(2),
            ),
        2201,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Publish R1 and R2 on keeper; replicate both onto retirer (filling 2/2 slots).
    let r1 = publish_test_dag(&keeper, ObjectEncryption::Public, None);
    let r1_cid = r1.root_ref.cid().clone();
    let (r2_enc, r2_ref) = keeper
        .encode_object(
            &[],
            b"independent-edition-r2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r2_cid = r2_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [r2_enc],
        r2_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    assert_eq!(
        block_on_ready(retirer.reconcile_once())
            .unwrap()
            .roots_discovered,
        2
    );
    // Pin R1 and R2 on retirer and volunteer R1 so we also test unvolunteering.
    block_on_ready(retirer_store.pin_object(&r1_cid)).unwrap();
    block_on_ready(retirer_store.pin_object(&r2_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    assert!(retirer.volunteer_root(r1_cid.clone()));
    assert_eq!(retirer.tracked_roots().len(), 2);
    assert_eq!(retirer.volunteered_roots(), vec![r1_cid.clone()]);

    // 1. Mere unpinning (Host::unpin_root) is distinct from deliberate retirement:
    //    removes pin while keeping tracking, volunteering, and empty retired_roots.
    let mere_unpin = block_on_ready(retirer.unpin_root(&r1_cid)).unwrap();
    assert_eq!(mere_unpin.unpinned_roots, vec![r1_cid.clone()]);
    assert!(mere_unpin.untracked_roots.is_empty());
    assert!(retirer.tracked_roots().contains(&r1_cid));
    assert!(retirer.volunteered_roots().contains(&r1_cid));
    assert!(retirer.retired_roots().is_empty());

    // 2. Explicit keep-tracking request (with_untrack_roots(false)) is preserved.
    block_on_ready(retirer_store.pin_object(&r1_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    let keep_track = block_on_ready(retirer.retire_root(
        &r1_cid,
        &RetireOptions::unpin_only().with_untrack_roots(false),
    ))
    .unwrap();
    assert_eq!(keep_track.unpinned_roots, vec![r1_cid.clone()]);
    assert!(keep_track.untracked_roots.is_empty());
    assert!(retirer.tracked_roots().contains(&r1_cid));
    assert!(retirer.volunteered_roots().contains(&r1_cid));
    assert!(retirer.retired_roots().is_empty());

    // 3. Deliberate local retirement clears tracking & volunteering, releases slot,
    //    reclaims unreferenced objects, and suppresses re-admission.
    block_on_ready(retirer_store.pin_object(&r1_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    let retired =
        block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced()))
            .unwrap();
    assert_eq!(retired.unpinned_roots, vec![r1_cid.clone()]);
    assert_eq!(retired.untracked_roots, vec![r1_cid.clone()]);
    assert_eq!(retired.deleted_cids.len(), r1.all_cids.len());
    assert_eq!(retirer.tracked_roots(), vec![r2_cid.clone()]);
    assert!(retirer.volunteered_roots().is_empty());
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);
    assert_eq!(
        block_on_ready(keeper.peer_client().list_roots(&retirer_id)).unwrap(),
        vec![r2_cid.clone()]
    );

    // Keeper publishes R3 while continuing to list & announce R1 across 3 passes.
    let (r3_enc, r3_ref) = keeper
        .encode_object(
            &[],
            b"new-edition-r3-uses-freed-slot",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r3_cid = r3_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [r3_enc],
        r3_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert!(keeper.tracked_roots().contains(&r1_cid));
    assert!(keeper.tracked_roots().contains(&r3_cid));

    for pass in 0..3 {
        // Inbound announcement for retired R1 is rejected (accepted = false).
        assert!(
            !block_on_ready(keeper.peer_client().announce_root(&retirer_id, &r1_cid)).unwrap(),
            "pass {pass}: retired R1 announcement must be rejected"
        );
        let rep = block_on_ready(retirer.reconcile_once()).unwrap();
        if pass == 0 {
            // Freed slot is reused to discover and replicate R3!
            assert_eq!(rep.roots_discovered, 1);
            assert_eq!(rep.total_objects_pulled, 1);
        } else {
            assert_eq!(rep.roots_discovered, 0);
            assert_eq!(rep.total_objects_pulled, 0);
        }
        assert!(!retirer.tracked_roots().contains(&r1_cid));
        assert!(retirer.tracked_roots().contains(&r2_cid));
        assert!(retirer.tracked_roots().contains(&r3_cid));
        assert!(
            !block_on_ready(keeper.peer_client().list_roots(&retirer_id))
                .unwrap()
                .contains(&r1_cid)
        );
        for cid in &r1.all_cids {
            assert!(!retirer_store.contains_durable_object(cid));
        }
        assert_eq!(
            block_on_ready(retirer.root_completeness(&r3_cid)).unwrap(),
            CompletenessStatus::CompleteCopy
        );
    }

    // 4. Failed opt-in while table is full (2/2) does NOT clear suppression!
    assert!(!retirer.track_root(r1_cid.clone()));
    assert!(!retirer.volunteer_root(r1_cid.clone()));
    assert_eq!(
        block_on_ready(retirer.announce_root(&r1_cid)),
        Err(ReplicationError::TrackedRootsFull {
            root_cid: r1_cid.clone(),
            limit: 2,
        })
    );
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);

    // Untracking R3 frees a slot: R1 STILL stays suppressed from peer lists,
    // while plain-untracked R3 is re-discovered normally.
    assert!(retirer.untrack_root(&r3_cid));
    let rediscover = block_on_ready(retirer.reconcile_once()).unwrap();
    assert_eq!(rediscover.roots_discovered, 1);
    assert!(retirer.tracked_roots().contains(&r3_cid));
    assert!(!retirer.tracked_roots().contains(&r1_cid));
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);

    // 5. Explicit local opt-in via track_root lifts suppression and replicates R1 again!
    assert!(retirer.untrack_root(&r3_cid));
    assert!(retirer.track_root(r1_cid.clone()));
    assert!(retirer.retired_roots().is_empty());
    assert!(retirer.tracked_roots().contains(&r1_cid));
    let opt_in_rep = block_on_ready(retirer.reconcile_once()).unwrap();
    assert_eq!(opt_in_rep.total_objects_pulled as usize, r1.all_cids.len());
    assert_eq!(
        block_on_ready(retirer.root_completeness(&r1_cid)).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // 6. Explicit opt-in also works via volunteer_root, announce_root, and publish_dag.
    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);
    assert!(retirer.volunteer_root(r1_cid.clone()));
    assert!(retirer.retired_roots().is_empty());
    assert!(retirer.volunteered_roots().contains(&r1_cid));

    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);
    block_on_ready(retirer.announce_root(&r1_cid)).unwrap();
    assert!(retirer.retired_roots().is_empty());
    assert!(retirer.tracked_roots().contains(&r1_cid));

    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);
    let (r1_repub_enc, r1_repub_ref) = retirer
        .encode_object(
            &[],
            b"independent-repub",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let repub_cid = r1_repub_ref.cid().clone();
    block_on_ready(retirer.publish_dag(
        [r1_repub_enc.clone()],
        r1_repub_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    block_on_ready(retirer.retire_root(&repub_cid, &RetireOptions::collect_unreferenced()))
        .unwrap();
    assert!(retirer.retired_roots().contains(&repub_cid));
    block_on_ready(retirer.publish_dag(
        [r1_repub_enc],
        r1_repub_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert!(!retirer.retired_roots().contains(&repub_cid));
    assert!(retirer.tracked_roots().contains(&repub_cid));
}

#[test]
fn stale_reconciliation_work_aborts_cleanly_on_concurrent_retirement() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let keeper_id = PeerId::from_static(b"keeper-stale");
    let keeper2_id = PeerId::from_static(b"keeper2-stale");
    let retirer_id = PeerId::from_static(b"retirer-stale");

    let keeper_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper = Host::new(
        HostConfig::new(keeper_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2300)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper_id.clone(), keeper.peer_handler());

    let keeper2_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper2 = Host::new(
        HostConfig::new(keeper2_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2301)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper2_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper2_id.clone(), keeper2.peer_handler());

    let retirer_store = Arc::new(MemoryLocalStore::unlimited());
    let retirer = Host::new(
        HostConfig::new(retirer_id.clone())
            .with_known_peers([keeper_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2302)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&retirer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(retirer_id, retirer.peer_handler());

    // Build two roots on keeper: R1 (2 children: leaf_a, leaf_b) and R2 (1 leaf).
    let (la_enc, la_ref) = keeper
        .encode_object(
            &[],
            b"stale-leaf-a",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (lb_enc, lb_ref) = keeper
        .encode_object(
            &[],
            b"stale-leaf-b",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_links = canonical_links_from_refs([&la_ref, &lb_ref]);
    let (r1_enc, r1_ref) = keeper
        .encode_object(
            &r1_links,
            b"stale-root-r1",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_cid = r1_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [la_enc.clone(), lb_enc.clone(), r1_enc.clone()],
        r1_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    let (r2_enc, r2_ref) = keeper
        .encode_object(
            &[],
            b"surviving-root-r2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r2_cid = r2_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [r2_enc],
        r2_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // 1. Stale OP_LIST_ROOTS response race: retire R1 while OP_LIST_ROOTS is in flight.
    let list_gate = gated_transport.gate_next_op(OP_LIST_ROOTS);
    let mut pass1 = pin!(retirer.reconcile_once());
    assert!(pass1.as_mut().poll(&mut cx).is_pending());
    assert!(list_gate.is_entered());

    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(retirer.retired_roots(), vec![r1_cid.clone()]);

    list_gate.release_ok();
    let rep1 = match pass1.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass1 Ok, got {other:?}"),
    };
    assert_eq!(rep1.roots_discovered, 1); // only R2, NOT retired R1
    assert_eq!(retirer.tracked_roots(), vec![r2_cid.clone()]);
    assert!(!retirer_store.contains_durable_object(&r1_cid));
    assert!(retirer_store.contains_durable_object(&r2_cid));

    // 2. Stale OP_GET_OBJECT race mid-BFS after a volatile write to R1:
    //    Opt back into R1, start reconcile_once (pulls R1 volatile, then suspends on
    //    OP_GET_OBJECT for first child), retire R1 mid-flight, then release gate.
    assert!(retirer.track_root(r1_cid.clone()));
    // Let the first OP_GET_OBJECT (for R1 itself) succeed and gate the second (first leaf).
    let gate_r1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let gate_leaf = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass2 = pin!(retirer.reconcile_once());
    assert!(pass2.as_mut().poll(&mut cx).is_pending());
    assert!(gate_r1.is_entered());
    gate_r1.release_ok();
    assert!(pass2.as_mut().poll(&mut cx).is_pending());
    assert!(gate_leaf.is_entered());
    // R1 is currently volatile in retirer_store (not yet flushed).
    assert!(block_on_ready(retirer_store.contains_object(&r1_cid)).unwrap());
    assert!(!retirer_store.contains_durable_object(&r1_cid));

    // Deliberately retire R1 while OP_GET_OBJECT(leaf) is still in flight!
    block_on_ready(retirer.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert!(!block_on_ready(retirer_store.contains_object(&r1_cid)).unwrap());
    assert!(!retirer.tracked_roots().contains(&r1_cid));

    gate_leaf.release_ok();
    let rep2 = match pass2.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass2 Ok, got {other:?}"),
    };
    assert_eq!(rep2.flushes_completed, 0);
    assert!(!block_on_ready(retirer_store.contains_object(&r1_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(la_ref.cid())).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(lb_ref.cid())).unwrap());
    assert!(retirer_store.contains_durable_object(&r2_cid));

    // 3. Stale InspectLinksOnly BFS where R1_three itself is NOT in LocalStore
    //    (present_count == 2 >= k_target, complete_copy_count == 1 < k_target)
    //    and the pass already wrote volatile child_a BEFORE suspending on child_b:
    //    retire_root(&R1_three) cannot walk R1_three -> child_a, so the stale pass
    //    must clean up its own uncommitted volatile child_a without flushing and
    //    without touching durable pinned shared_leaf!
    let (lc_enc, lc_ref) = keeper
        .encode_object(
            &[],
            b"stale-leaf-c-second-under-replicated",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_three_links = canonical_links_from_refs([&la_ref, &lb_ref, &lc_ref]);
    let (r1_three_enc, r1_three_ref) = keeper
        .encode_object(
            &r1_three_links,
            b"stale-root-r1-three",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_three_cid = r1_three_ref.cid().clone();
    block_on_ready(keeper.publish_dag(
        [la_enc, lb_enc.clone(), lc_enc, r1_three_enc.clone()],
        r1_three_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    block_on_ready(keeper2_store.put_object(&r1_three_cid, Arc::from(r1_three_enc.raw_bytes())))
        .unwrap();
    block_on_ready(keeper2_store.put_object(lb_ref.cid(), Arc::from(lb_enc.raw_bytes()))).unwrap();
    block_on_ready(keeper2_store.flush()).unwrap();
    // Pin and flush lb_ref on retirer as a durable shared descendant of another root.
    block_on_ready(retirer_store.put_object(lb_ref.cid(), Arc::from(lb_enc.raw_bytes()))).unwrap();
    block_on_ready(retirer_store.pin_object(lb_ref.cid())).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();

    retirer.set_known_peers([keeper_id, keeper2_id]);
    assert!(retirer.track_root(r1_three_cid.clone()));

    // First OP_GET_OBJECT is R1_three (InspectLinksOnly in memory); second pulls
    // the first missing child into volatile storage; third pulls the second missing
    // child and suspends so we can retire R1_three mid-flight!
    let gate_inspect_r1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let gate_first_child = gated_transport.gate_next_op(OP_GET_OBJECT);
    let gate_second_child = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass3 = pin!(retirer.reconcile_once());
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    assert!(gate_inspect_r1.is_entered());
    gate_inspect_r1.release_ok();
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    assert!(gate_first_child.is_entered());
    gate_first_child.release_ok();
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    assert!(gate_second_child.is_entered());

    // Confirm R1_three is NOT in retirer_store while one child IS volatile!
    assert!(!block_on_ready(retirer_store.contains_object(&r1_three_cid)).unwrap());
    let la_volatile = block_on_ready(retirer_store.contains_object(la_ref.cid())).unwrap();
    let lc_volatile = block_on_ready(retirer_store.contains_object(lc_ref.cid())).unwrap();
    assert!(la_volatile ^ lc_volatile);

    // Retire R1_three while OP_GET_OBJECT for the second child is in flight.
    block_on_ready(retirer.retire_root(&r1_three_cid, &RetireOptions::collect_unreferenced()))
        .unwrap();

    gate_second_child.release_ok();
    let rep3 = match pass3.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass3 Ok, got {other:?}"),
    };
    assert_eq!(rep3.flushes_completed, 0);
    assert!(!block_on_ready(retirer_store.contains_object(&r1_three_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(la_ref.cid())).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(lc_ref.cid())).unwrap());
    assert_eq!(
        retirer.protocol_state_diagnostics().unflushed_objects_count,
        0
    );
    // Durable pinned shared descendant lb_ref and surviving root R2 remain untouched.
    assert!(retirer_store.contains_durable_object(lb_ref.cid()));
    assert!(block_on_ready(retirer_store.is_pinned(lb_ref.cid())).unwrap());
    assert!(retirer_store.contains_durable_object(&r2_cid));
}

#[test]
fn retirement_suppression_is_bounded_and_accounted_in_protocol_state_diagnostics() {
    let mut cluster = TestCluster::new();
    let host_id = PeerId::from_static(b"bounded-retirer");
    let keeper_id = PeerId::from_static(b"bounded-keeper");

    let (_, keeper, keeper_store) = cluster.add_host(
        HostConfig::new(keeper_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        2399,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let (_, host, host_store) = cluster.add_host(
        HostConfig::new(host_id.clone())
            .with_known_peers([keeper_id.clone()])
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(true)
                    .with_accept_announced_roots(true)
                    .with_max_tracked_roots(4)
                    .with_max_retired_roots(2),
            ),
        2400,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert_eq!(host.max_retired_roots(), 2);

    let d0 = host.protocol_state_diagnostics();
    assert_eq!(d0.retired_roots_count, 0);
    assert_eq!(d0.tracked_roots_count, 0);
    assert_eq!(d0.state_bytes, keeper_id.as_bytes().len() as u64);

    let mut roots = Vec::new();
    for i in 0..3 {
        let (enc, obj_ref) = host
            .encode_object(
                &[],
                format!("bounded-retire-root-{i}").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let cid = obj_ref.cid().clone();
        // Publish on both host and keeper so keeper continues advertising/announcing them.
        block_on_ready(host.publish_dag(
            [enc.clone()],
            obj_ref.clone(),
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        block_on_ready(keeper.publish_dag(
            [enc],
            obj_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        roots.push(cid);
    }
    assert!(keeper_store.contains_durable_object(&roots[0]));

    // Retire R0 and R1: fills the 2-entry local suppression budget.
    block_on_ready(host.retire_root(&roots[0], &RetireOptions::collect_unreferenced())).unwrap();
    block_on_ready(host.retire_root(&roots[1], &RetireOptions::collect_unreferenced())).unwrap();
    let mut expected_01 = vec![roots[0].clone(), roots[1].clone()];
    expected_01.sort();
    assert_eq!(host.retired_roots(), expected_01);

    let d_two = host.protocol_state_diagnostics();
    assert_eq!(d_two.tracked_roots_count, 1); // only roots[2]
    assert_eq!(d_two.retired_roots_count, 2);
    assert_eq!(
        d_two.index_entries,
        d_two.known_peers_count
            + d_two.tracked_roots_count
            + d_two.retired_roots_count
            + d_two.unflushed_objects_count
    );
    // Exact canonical protocol-state bytes:
    // - known peers: PeerId bytes
    // - tracked root: Cid bytes + 1-byte volunteer flag + 8-byte u64 generation
    // - retired roots: Cid bytes each (no silent eviction order key)
    let expected_peer_bytes = keeper_id.as_bytes().len() as u64;
    let expected_retired_bytes: u64 = expected_01
        .iter()
        .map(|cid| cid.as_canonical_bytes().len() as u64)
        .sum();
    let expected_tracked_bytes: u64 = roots[2].as_canonical_bytes().len() as u64 + 1 + 8;
    assert_eq!(
        d_two.state_bytes,
        expected_peer_bytes + expected_retired_bytes + expected_tracked_bytes
    );

    // Idempotent re-retire of already-suppressed roots[0] succeeds even when full.
    let re_ret =
        block_on_ready(host.retire_root(&roots[0], &RetireOptions::collect_unreferenced()))
            .unwrap();
    assert!(re_ret.untracked_roots.is_empty());
    assert_eq!(host.retired_roots(), expected_01);

    // Retiring a third distinct root when suppression budget is full fails atomically
    // with RetireError::RetiredRootsFull without modifying storage, pins, tracking,
    // volunteering, or evicting existing suppression entries!
    assert!(host.volunteer_root(roots[2].clone()));
    let usage_before = host_store.usage_snapshot();
    let full_err =
        block_on_ready(host.retire_root(&roots[2], &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert_eq!(
        full_err,
        RetireError::RetiredRootsFull {
            required_additional: 1,
            current: 2,
            limit: 2,
        }
    );
    assert_eq!(host.retired_roots(), expected_01);
    assert_eq!(host.tracked_roots(), vec![roots[2].clone()]);
    assert_eq!(host.volunteered_roots(), vec![roots[2].clone()]);
    assert!(host_store.contains_durable_object(&roots[2]));
    assert!(block_on_ready(host_store.is_pinned(&roots[2])).unwrap());
    assert_eq!(host_store.usage_snapshot(), usage_before);

    // Existing suppressed roots[0] and roots[1] STILL reject peer OP_LIST_ROOTS
    // discovery and inbound OP_ANNOUNCE_ROOT until explicit local opt-in!
    for suppressed in &expected_01 {
        assert!(!block_on_ready(keeper.peer_client().announce_root(&host_id, suppressed)).unwrap());
    }
    let rep = block_on_ready(host.reconcile_once()).unwrap();
    assert_eq!(rep.roots_discovered, 0);
    assert_eq!(host.tracked_roots(), vec![roots[2].clone()]);
    assert!(!host_store.contains_durable_object(&roots[0]));
    assert!(!host_store.contains_durable_object(&roots[1]));

    // Explicit opt-in on roots[0] removes it from retired_roots, updates exact diagnostics,
    // and frees one suppression slot so retiring roots[2] now succeeds!
    assert!(host.track_root(roots[0].clone()));
    assert_eq!(host.retired_roots(), vec![roots[1].clone()]);
    let d_after_opt_in = host.protocol_state_diagnostics();
    assert_eq!(d_after_opt_in.tracked_roots_count, 2);
    assert_eq!(d_after_opt_in.retired_roots_count, 1);
    assert_eq!(
        d_after_opt_in.state_bytes,
        expected_peer_bytes
            + (roots[0].as_canonical_bytes().len() as u64 + 1 + 8)
            + (roots[2].as_canonical_bytes().len() as u64 + 1 + 8)
            + (roots[1].as_canonical_bytes().len() as u64)
    );
    block_on_ready(host.retire_root(&roots[2], &RetireOptions::collect_unreferenced())).unwrap();
    let mut expected_12 = vec![roots[1].clone(), roots[2].clone()];
    expected_12.sort();
    assert_eq!(host.retired_roots(), expected_12);

    // Oversized deduplicated batch fails preflight atomically before mutating storage.
    let (_, batch_host, batch_store) = cluster.add_host(
        HostConfig::new(PeerId::from_static(b"batch-cap-retirer")).with_replication(
            ReplicationConfig::new()
                .with_max_tracked_roots(4)
                .with_max_retired_roots(2),
        ),
        2401,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let mut batch_roots = Vec::new();
    for i in 0..3 {
        let (enc, obj_ref) = batch_host
            .encode_object(
                &[],
                format!("oversized-batch-root-{i}").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let cid = obj_ref.cid().clone();
        block_on_ready(batch_host.publish_dag(
            [enc],
            obj_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        batch_roots.push(cid);
    }
    let batch_usage_before = batch_store.usage_snapshot();
    let batch_err = block_on_ready(batch_host.retire_roots(
        &[
            batch_roots[0].clone(),
            batch_roots[1].clone(),
            batch_roots[2].clone(),
            batch_roots[0].clone(), // duplicate should be deduplicated before counting
        ],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap_err();
    assert_eq!(
        batch_err,
        RetireError::RetiredRootsFull {
            required_additional: 3,
            current: 0,
            limit: 2,
        }
    );
    assert!(batch_host.retired_roots().is_empty());
    assert_eq!(batch_host.tracked_roots().len(), 3);
    assert_eq!(batch_store.usage_snapshot(), batch_usage_before);
    for cid in &batch_roots {
        assert!(block_on_ready(batch_store.is_pinned(cid)).unwrap());
    }

    // Zero suppression budget (max_retired_roots = 0) rejects deliberate retirement
    // without modifying storage or tracking, while mere unpinning (untrack_roots = false)
    // still succeeds cleanly.
    let (_, zero_host, zero_store) = cluster.add_host(
        HostConfig::new(PeerId::from_static(b"zero-budget-retirer"))
            .with_replication(ReplicationConfig::new().with_max_retired_roots(0)),
        2402,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert_eq!(zero_host.max_retired_roots(), 0);
    let (z_enc, z_ref) = zero_host
        .encode_object(
            &[],
            b"zero-cap",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let z_cid = z_ref.cid().clone();
    block_on_ready(zero_host.publish_dag(
        [z_enc],
        z_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    let zero_err =
        block_on_ready(zero_host.retire_root(&z_cid, &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert_eq!(
        zero_err,
        RetireError::RetiredRootsFull {
            required_additional: 1,
            current: 0,
            limit: 0,
        }
    );
    assert_eq!(zero_host.tracked_roots(), vec![z_cid.clone()]);
    assert!(zero_host.retired_roots().is_empty());
    assert!(block_on_ready(zero_store.is_pinned(&z_cid)).unwrap());
    assert!(zero_store.contains_durable_object(&z_cid));

    let unpin_ok = block_on_ready(zero_host.unpin_root(&z_cid)).unwrap();
    assert_eq!(unpin_ok.unpinned_roots, vec![z_cid.clone()]);
    assert!(unpin_ok.untracked_roots.is_empty());
    assert_eq!(zero_host.tracked_roots(), vec![z_cid]);
    assert!(zero_host.retired_roots().is_empty());
}

#[test]
fn retirement_modes_preserve_shared_and_pinned_state_and_roll_back_tracking_on_failure() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));

    let run_mode_and_rollback_check = |mode: RetireMode, seed: u64, peer_name: &'static [u8]| {
        let host_id = PeerId::from_static(peer_name);
        let mem = Arc::new(MemoryLocalStore::unlimited());
        let fault_store = Arc::new(FaultInjectStore::new(Arc::clone(&mem)));
        let host = Host::new(
            HostConfig::new(host_id.clone()).with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_auto_track_published_roots(true),
            ),
            HostCapabilities::new(
                Arc::clone(&clock) as Arc<dyn Clock>,
                Arc::new(ChaCha20RngSource::new(seed)),
                TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
                Arc::clone(&loopback) as Arc<dyn PeerTransport>,
                Arc::clone(&fault_store) as Arc<dyn LocalStore>,
            ),
        );
        loopback.register_peer(host_id.clone(), host.peer_handler());

        // Publish R1, edit to R2 (sharing branch-b, a/slot-1, b/slot-0), publish R2,
        // and separately pin a/slot-0-like leaf? Pin R1's a_slot_0 separately so we
        // verify explicit pin preservation in addition to R2's shared descendants!
        let r1 = build_and_publish_dag_node_tree(
            &host,
            ObjectEncryption::Public,
            &PublishOptions::new().with_pin_roots(true),
        );
        let r1_cid = r1.root_ref.cid().clone();
        assert!(host.volunteer_root(r1_cid.clone()));

        let r2 = block_on_ready(host.edit_dag_node(
            &r1.root_ref,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"leaf-a0-v2-mode-test"),
            &EditOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        let r2_cid = r2.root_ref.cid().clone();
        block_on_ready(host.publish_dag(
            [],
            r2.root_ref.clone(),
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();

        // Also pin R1's old a_slot_0 explicitly so only R1 and branch_a are orphans!
        block_on_ready(mem.pin_object(r1.a_slot_0.cid())).unwrap();
        block_on_ready(mem.flush()).unwrap();

        let pre_tracked = host.tracked_roots();
        let pre_volunteered = host.volunteered_roots();
        let pre_usage = mem.usage_snapshot();
        assert!(pre_tracked.contains(&r1_cid));
        assert!(pre_tracked.contains(&r2_cid));
        assert_eq!(pre_volunteered, vec![r1_cid.clone()]);

        // 1. Flush failure rolls back storage AND preserves tracking, volunteering,
        //    suppression, and wire advertisement untouched!
        fault_store.fail_next_flush(LocalStoreError::Io("injected retire flush failure".into()));
        let flush_err =
            block_on_ready(host.retire_root(&r1_cid, &RetireOptions::new().with_mode(mode)))
                .unwrap_err();
        assert!(matches!(
            flush_err,
            RetireError::LocalStore(LocalStoreError::Io(_))
        ));
        assert_eq!(host.tracked_roots(), pre_tracked);
        assert_eq!(host.volunteered_roots(), pre_volunteered);
        assert!(host.retired_roots().is_empty());
        assert!(block_on_ready(mem.is_pinned(&r1_cid)).unwrap());
        assert_eq!(mem.usage_snapshot(), pre_usage);

        // 2. Under CollectUnreferenced, incomplete retained reachability (unavailable
        //    retained root or unknown envelope version) also fails closed without
        //    altering tracking, volunteering, pins, or suppression.
        if mode == RetireMode::CollectUnreferenced {
            let missing_retained = Cid::from_draft_sha256(b"unavailable-retained-root");
            let missing_err = block_on_ready(
                host.retire_root(
                    &r1_cid,
                    &RetireOptions::collect_unreferenced()
                        .with_retained_roots([missing_retained.clone()]),
                ),
            )
            .unwrap_err();
            assert_eq!(
                missing_err,
                RetireError::UnavailableRetainedObject {
                    at: missing_retained,
                }
            );
            assert_eq!(host.tracked_roots(), pre_tracked);
            assert_eq!(host.volunteered_roots(), pre_volunteered);
            assert!(host.retired_roots().is_empty());
            assert!(block_on_ready(mem.is_pinned(&r1_cid)).unwrap());

            let mut future_raw = vec![0x82, 0x00];
            future_raw.extend_from_slice(b"future-retained");
            let future_cid = Cid::from_draft_sha256(&future_raw);
            block_on_ready(mem.put_object(&future_cid, Arc::from(future_raw))).unwrap();
            block_on_ready(mem.pin_object(&future_cid)).unwrap();
            block_on_ready(mem.flush()).unwrap();

            let unk_err =
                block_on_ready(host.retire_root(&r1_cid, &RetireOptions::collect_unreferenced()))
                    .unwrap_err();
            assert_eq!(
                unk_err,
                RetireError::UnknownRetainedChildren {
                    at: future_cid.clone(),
                    version: EnvelopeVersion::from_u8(0x82),
                }
            );
            assert_eq!(host.tracked_roots(), pre_tracked);
            assert_eq!(host.volunteered_roots(), pre_volunteered);
            assert!(host.retired_roots().is_empty());
            assert!(block_on_ready(mem.is_pinned(&r1_cid)).unwrap());

            // Clean up future_cid pin before testing successful retirement.
            block_on_ready(mem.unpin_object(&future_cid)).unwrap();
            block_on_ready(mem.delete_object(&future_cid)).unwrap();
            block_on_ready(mem.flush()).unwrap();
        }

        // 3. Successful deliberate retirement clears tracking/volunteering, suppresses R1,
        //    preserves R2, shared descendants, and separately pinned a_slot_0, and
        //    differs strictly on orphan reclamation between modes.
        let outcome =
            block_on_ready(host.retire_root(&r1_cid, &RetireOptions::new().with_mode(mode)))
                .unwrap();
        assert_eq!(outcome.unpinned_roots, vec![r1_cid.clone()]);
        assert_eq!(outcome.untracked_roots, vec![r1_cid.clone()]);
        assert_eq!(host.tracked_roots(), vec![r2_cid.clone()]);
        assert!(host.volunteered_roots().is_empty());
        assert_eq!(host.retired_roots(), vec![r1_cid.clone()]);

        let mut expected_orphans = vec![r1_cid.clone(), r1.branch_a.cid().clone()];
        expected_orphans.sort();
        let mut expected_shared = vec![
            r1.a_slot_0.cid().clone(), // separately pinned
            r1.a_slot_1.cid().clone(),
            r1.branch_b.cid().clone(),
            r1.b_slot_0.cid().clone(),
        ];
        expected_shared.sort();
        assert_eq!(outcome.shared_retained_cids, expected_shared);

        // Shared descendants, R2, and separately pinned leaf are preserved in BOTH modes.
        assert_eq!(
            block_on_ready(host.root_completeness(&r2_cid)).unwrap(),
            CompletenessStatus::CompleteCopy
        );
        assert!(block_on_ready(mem.is_pinned(r1.a_slot_0.cid())).unwrap());
        for shared_cid in &expected_shared {
            assert!(mem.contains_durable_object(shared_cid));
        }

        match mode {
            RetireMode::UnpinOnly => {
                assert!(outcome.deleted_cids.is_empty());
                assert_eq!(outcome.reclaimed_bytes, 0);
                assert_eq!(outcome.remaining_orphaned_cids, expected_orphans);
                assert!(outcome.remaining_orphaned_bytes > 0);
                for orphan in &expected_orphans {
                    assert!(mem.contains_durable_object(orphan));
                }
            }
            RetireMode::CollectUnreferenced => {
                assert_eq!(outcome.deleted_cids, expected_orphans);
                assert!(outcome.reclaimed_bytes > 0);
                assert!(outcome.remaining_orphaned_cids.is_empty());
                assert_eq!(outcome.remaining_orphaned_bytes, 0);
                for orphan in &expected_orphans {
                    assert!(!mem.contains_durable_object(orphan));
                }
            }
        }
    };

    run_mode_and_rollback_check(RetireMode::UnpinOnly, 2500, b"mode-unpin-only");
    run_mode_and_rollback_check(RetireMode::CollectUnreferenced, 2501, b"mode-collect-gc");
}

#[test]
fn stale_pass_coordination_preserves_retained_reachable_volatile_children_and_unpin_only_orphans() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let keeper1_id = PeerId::from_static(b"coord-keeper-1");
    let keeper2_id = PeerId::from_static(b"coord-keeper-2");
    let retirer_id = PeerId::from_static(b"coord-retirer");

    let keeper1_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper1 = Host::new(
        HostConfig::new(keeper1_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2600)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper1_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper1_id.clone(), keeper1.peer_handler());

    let keeper2_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper2 = Host::new(
        HostConfig::new(keeper2_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2601)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper2_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper2_id.clone(), keeper2.peer_handler());

    let retirer_store = Arc::new(MemoryLocalStore::unlimited());
    let retirer = Host::new(
        HostConfig::new(retirer_id.clone())
            .with_known_peers([keeper1_id.clone(), keeper2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false)
                    .with_accept_announced_roots(true),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2602)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&retirer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(retirer_id, retirer.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Helper: construct two leaves sorted so child_first < child_second in canonical CID order
    // (guaranteeing InspectLinksOnly BFS fetches child_first before suspending on child_second).
    let make_ordered_pair = |tag_a: &[u8], tag_b: &[u8]| {
        let (e1, r1) = keeper1
            .encode_object(&[], tag_a, CompressionCodec::NONE, ObjectEncryption::Public)
            .unwrap();
        let (e2, r2) = keeper1
            .encode_object(&[], tag_b, CompressionCodec::NONE, ObjectEncryption::Public)
            .unwrap();
        if r1.cid() < r2.cid() {
            (e1, r1, e2, r2)
        } else {
            (e2, r2, e1, r1)
        }
    };

    // 1. InspectLinksOnly race where the volatile first child is NOT directly pinned,
    //    but IS reachable through a surviving pinned root P!
    let (shared_enc, shared_ref, other_enc, other_ref) =
        make_ordered_pair(b"pinned-reach-child-a", b"pinned-reach-child-b");
    let shared_cid = shared_ref.cid().clone();
    let other_cid = other_ref.cid().clone();

    let (r_pinned_case_enc, r_pinned_case_ref) = keeper1
        .encode_object(
            &canonical_links_from_refs([&shared_ref, &other_ref]),
            b"retired-root-pinned-shared",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r_pinned_case_cid = r_pinned_case_ref.cid().clone();
    block_on_ready(keeper1.publish_dag(
        [
            shared_enc.clone(),
            other_enc.clone(),
            r_pinned_case_enc.clone(),
        ],
        r_pinned_case_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    // Place only the root on keeper2 so present_count == 2 >= k_target while
    // complete_copy_count == 1 < k_target -> InspectLinksOnly!
    block_on_ready(
        keeper2_store.put_object(&r_pinned_case_cid, Arc::from(r_pinned_case_enc.raw_bytes())),
    )
    .unwrap();
    block_on_ready(keeper2_store.flush()).unwrap();

    // Surviving pinned root P on retirer points to shared_cid (shared_cid itself is
    // NOT directly pinned and NOT yet in retirer_store before the pass!).
    let (p_enc, p_ref) = retirer
        .encode_object(
            std::slice::from_ref(&shared_cid),
            b"surviving-pinned-root-p",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let p_cid = p_ref.cid().clone();
    block_on_ready(retirer_store.put_object(&p_cid, Arc::from(p_enc.raw_bytes()))).unwrap();
    block_on_ready(retirer_store.pin_object(&p_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    assert!(!block_on_ready(retirer_store.contains_object(&shared_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.is_pinned(&shared_cid)).unwrap());

    assert!(retirer.track_root(r_pinned_case_cid.clone()));
    let g_root = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_first = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_second = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass_pinned = pin!(retirer.reconcile_once());
    assert!(pass_pinned.as_mut().poll(&mut cx).is_pending());
    assert!(g_root.is_entered());
    g_root.release_ok();
    assert!(pass_pinned.as_mut().poll(&mut cx).is_pending());
    assert!(g_first.is_entered());
    g_first.release_ok();
    assert!(pass_pinned.as_mut().poll(&mut cx).is_pending());
    assert!(g_second.is_entered());

    // shared_cid is now volatile (unpinned) in retirer_store while r_pinned_case_cid is absent.
    assert!(!block_on_ready(retirer_store.contains_object(&r_pinned_case_cid)).unwrap());
    assert!(block_on_ready(retirer_store.contains_object(&shared_cid)).unwrap());
    assert!(!retirer_store.contains_durable_object(&shared_cid));

    // Retire r_pinned_case_cid under CollectUnreferenced: verifies surviving pinned root P
    // reaches shared_cid, skips flushing because nothing was unpinned or deleted, and
    // coordinates stale-write disposition so the resuming pass preserves shared_cid!
    let ret_pinned = block_on_ready(
        retirer.retire_root(&r_pinned_case_cid, &RetireOptions::collect_unreferenced()),
    )
    .unwrap();
    assert_eq!(ret_pinned.shared_retained_cids, vec![shared_cid.clone()]);
    assert!(ret_pinned.deleted_cids.is_empty());

    g_second.release_ok();
    let rep_pinned = match pass_pinned.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass_pinned Ok, got {other:?}"),
    };
    assert_eq!(rep_pinned.flushes_completed, 0);
    assert!(block_on_ready(retirer_store.contains_object(&shared_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(&other_cid)).unwrap());

    // Clean up P pin and flush before next subcase so it doesn't interfere.
    block_on_ready(retirer_store.unpin_object(&p_cid)).unwrap();
    block_on_ready(retirer_store.delete_object(&p_cid)).unwrap();
    block_on_ready(retirer_store.delete_object(&shared_cid)).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();

    // 2. InspectLinksOnly race where the volatile first child is reachable ONLY via an
    //    explicit unpinned options.retained_roots entry U!
    let (exp_shared_enc, exp_shared_ref, exp_other_enc, exp_other_ref) =
        make_ordered_pair(b"explicit-retained-child-a", b"explicit-retained-child-b");
    let exp_shared_cid = exp_shared_ref.cid().clone();
    let exp_other_cid = exp_other_ref.cid().clone();
    let (r_explicit_enc, r_explicit_ref) = keeper1
        .encode_object(
            &canonical_links_from_refs([&exp_shared_ref, &exp_other_ref]),
            b"retired-root-explicit-retained",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r_explicit_cid = r_explicit_ref.cid().clone();
    block_on_ready(keeper1.publish_dag(
        [exp_shared_enc, exp_other_enc, r_explicit_enc.clone()],
        r_explicit_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    block_on_ready(
        keeper2_store.put_object(&r_explicit_cid, Arc::from(r_explicit_enc.raw_bytes())),
    )
    .unwrap();
    block_on_ready(keeper2_store.flush()).unwrap();

    // Unpinned retained root U on retirer pointing to exp_shared_cid.
    let (u_enc, u_ref) = retirer
        .encode_object(
            std::slice::from_ref(&exp_shared_cid),
            b"explicit-unpinned-retained-u",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let u_cid = u_ref.cid().clone();
    block_on_ready(retirer_store.put_object(&u_cid, Arc::from(u_enc.raw_bytes()))).unwrap();
    block_on_ready(retirer_store.flush()).unwrap();
    assert!(!block_on_ready(retirer_store.is_pinned(&u_cid)).unwrap());

    assert!(retirer.track_root(r_explicit_cid.clone()));
    let g_root = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_first = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_second = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass_explicit = pin!(retirer.reconcile_once());
    assert!(pass_explicit.as_mut().poll(&mut cx).is_pending());
    g_root.release_ok();
    assert!(pass_explicit.as_mut().poll(&mut cx).is_pending());
    g_first.release_ok();
    assert!(pass_explicit.as_mut().poll(&mut cx).is_pending());
    assert!(g_second.is_entered());
    assert!(block_on_ready(retirer_store.contains_object(&exp_shared_cid)).unwrap());

    let ret_explicit = block_on_ready(retirer.retire_root(
        &r_explicit_cid,
        &RetireOptions::collect_unreferenced().with_retained_roots([u_cid.clone()]),
    ))
    .unwrap();
    assert_eq!(
        ret_explicit.shared_retained_cids,
        vec![exp_shared_cid.clone()]
    );
    assert!(ret_explicit.deleted_cids.is_empty());

    g_second.release_ok();
    let rep_explicit = match pass_explicit.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass_explicit Ok, got {other:?}"),
    };
    assert_eq!(rep_explicit.flushes_completed, 0);
    assert!(block_on_ready(retirer_store.contains_object(&exp_shared_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(&exp_other_cid)).unwrap());

    // 3. RetireMode::UnpinOnly during a gated reconciliation pass: objects reported
    //    as remaining_orphaned_cids must NOT be deleted when the stale pass resumes!
    let (uo_a_enc, uo_a_ref, uo_b_enc, uo_b_ref) =
        make_ordered_pair(b"unpin-only-child-a", b"unpin-only-child-b");
    let uo_a_cid = uo_a_ref.cid().clone();
    let uo_b_cid = uo_b_ref.cid().clone();
    let (r_uo_enc, r_uo_ref) = keeper1
        .encode_object(
            &canonical_links_from_refs([&uo_a_ref, &uo_b_ref]),
            b"retired-root-unpin-only",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r_uo_cid = r_uo_ref.cid().clone();
    block_on_ready(keeper1.publish_dag(
        [uo_a_enc, uo_b_enc, r_uo_enc.clone()],
        r_uo_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    block_on_ready(keeper2_store.put_object(&r_uo_cid, Arc::from(r_uo_enc.raw_bytes()))).unwrap();
    block_on_ready(keeper2_store.flush()).unwrap();

    assert!(retirer.track_root(r_uo_cid.clone()));
    let g_root = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_first = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g_second = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass_uo = pin!(retirer.reconcile_once());
    assert!(pass_uo.as_mut().poll(&mut cx).is_pending());
    g_root.release_ok();
    assert!(pass_uo.as_mut().poll(&mut cx).is_pending());
    g_first.release_ok();
    assert!(pass_uo.as_mut().poll(&mut cx).is_pending());
    assert!(g_second.is_entered());
    assert!(block_on_ready(retirer_store.contains_object(&uo_a_cid)).unwrap());

    let ret_uo =
        block_on_ready(retirer.retire_root(&r_uo_cid, &RetireOptions::unpin_only())).unwrap();
    assert!(ret_uo.deleted_cids.is_empty());
    assert_eq!(ret_uo.remaining_orphaned_cids, vec![uo_a_cid.clone()]);
    assert!(ret_uo.remaining_orphaned_bytes > 0);

    g_second.release_ok();
    let rep_uo = match pass_uo.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(r)) => r,
        other => panic!("expected pass_uo Ok, got {other:?}"),
    };
    assert_eq!(rep_uo.flushes_completed, 0);
    // Volatile orphan reported by UnpinOnly MUST remain intact after stale pass finishes!
    assert!(block_on_ready(retirer_store.contains_object(&uo_a_cid)).unwrap());
    assert!(!block_on_ready(retirer_store.contains_object(&uo_b_cid)).unwrap());
}

#[test]
fn stale_cleanup_fails_closed_and_propagates_storage_errors() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let keeper_id = PeerId::from_static(b"fault-cleanup-keeper");
    let worker_id = PeerId::from_static(b"fault-cleanup-worker");

    let keeper_store = Arc::new(MemoryLocalStore::unlimited());
    let keeper = Host::new(
        HostConfig::new(keeper_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2700)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&keeper_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(keeper_id.clone(), keeper.peer_handler());

    let mem_store = Arc::new(MemoryLocalStore::unlimited());
    let fault_store = Arc::new(FaultInjectStore::new(Arc::clone(&mem_store)));
    let worker = Host::new(
        HostConfig::new(worker_id.clone())
            .with_known_peers([keeper_id])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2701)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&fault_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(worker_id, worker.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    let make_root_with_two_leaves = |label: &str| {
        let (la_enc, la_ref) = keeper
            .encode_object(
                &[],
                format!("{label}-leaf-a").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let (lb_enc, lb_ref) = keeper
            .encode_object(
                &[],
                format!("{label}-leaf-b").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let (r_enc, r_ref) = keeper
            .encode_object(
                &canonical_links_from_refs([&la_ref, &lb_ref]),
                format!("{label}-root").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let r_cid = r_ref.cid().clone();
        block_on_ready(keeper.publish_dag(
            [la_enc, lb_enc, r_enc],
            r_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        r_cid
    };

    // 1. Durability lookup failure on a previously volatile object made durable by a
    //    concurrent publication BEFORE stale cleanup resumes: must fail closed (never
    //    delete the now-durable unpinned object!) and propagate ReplicationError::LocalStore.
    let r1_cid = make_root_with_two_leaves("durable-io");
    assert!(worker.track_root(r1_cid.clone()));
    let g1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g2 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass1 = pin!(worker.reconcile_once());
    assert!(pass1.as_mut().poll(&mut cx).is_pending());
    g1.release_ok();
    assert!(pass1.as_mut().poll(&mut cx).is_pending());
    assert!(g2.is_entered());
    assert!(block_on_ready(mem_store.contains_object(&r1_cid)).unwrap());
    assert!(!mem_store.contains_durable_object(&r1_cid));

    // Concurrent publication flushes LocalStore, making r1_cid durable (not directly pinned).
    let (q_enc, q_ref) = worker
        .encode_object(
            &[],
            b"concurrent-publish-flushing-store",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(worker.publish_dag([q_enc], q_ref, &PublishOptions::new().with_pin_roots(true)))
        .unwrap();
    assert!(mem_store.contains_durable_object(&r1_cid));
    assert!(!block_on_ready(mem_store.is_pinned(&r1_cid)).unwrap());

    // Invalidate r1_cid and inject is_object_durable I/O error before releasing gate.
    assert!(worker.untrack_root(&r1_cid));
    fault_store
        .fail_next_is_object_durable(LocalStoreError::Io("injected durable check io".into()));
    g2.release_ok();
    let err1 = match pass1.as_mut().poll(&mut cx) {
        Poll::Ready(Err(e)) => e,
        other => panic!("expected LocalStore error on durability lookup, got {other:?}"),
    };
    assert!(matches!(
        err1,
        ReplicationError::LocalStore(LocalStoreError::Io(_))
    ));
    // Now-durable unpinned r1_cid MUST still exist (failed closed)!
    assert!(mem_store.contains_durable_object(&r1_cid));
    assert_eq!(worker.replication_stats().passes_failed, 1);
    assert_eq!(worker.replication_stats().local_store_errors, 1);
    assert_eq!(worker.last_replication_error(), Some(err1));

    // 2. Pin-check I/O failure during stale volatile cleanup: fails closed and propagates error.
    let r2_cid = make_root_with_two_leaves("pin-io");
    assert!(worker.track_root(r2_cid.clone()));
    let g1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g2 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass2 = pin!(worker.reconcile_once());
    assert!(pass2.as_mut().poll(&mut cx).is_pending());
    g1.release_ok();
    assert!(pass2.as_mut().poll(&mut cx).is_pending());
    assert!(g2.is_entered());
    assert!(block_on_ready(mem_store.contains_object(&r2_cid)).unwrap());
    assert!(!mem_store.contains_durable_object(&r2_cid));

    assert!(worker.untrack_root(&r2_cid));
    fault_store.fail_next_is_pinned(LocalStoreError::Io("injected pin check io".into()));
    g2.release_ok();
    let err2 = match pass2.as_mut().poll(&mut cx) {
        Poll::Ready(Err(e)) => e,
        other => panic!("expected LocalStore error on pin lookup, got {other:?}"),
    };
    assert!(matches!(
        err2,
        ReplicationError::LocalStore(LocalStoreError::Io(_))
    ));
    assert!(block_on_ready(mem_store.contains_object(&r2_cid)).unwrap());
    assert_eq!(worker.replication_stats().passes_failed, 2);
    assert_eq!(worker.replication_stats().local_store_errors, 2);
    assert_eq!(worker.last_replication_error(), Some(err2));

    // 3. Deletion I/O failure during stale volatile cleanup: propagates error & updates stats.
    let r3_cid = make_root_with_two_leaves("delete-io");
    assert!(worker.track_root(r3_cid.clone()));
    let g1 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let g2 = gated_transport.gate_next_op(OP_GET_OBJECT);
    let mut pass3 = pin!(worker.reconcile_once());
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    g1.release_ok();
    assert!(pass3.as_mut().poll(&mut cx).is_pending());
    assert!(g2.is_entered());
    assert!(block_on_ready(mem_store.contains_object(&r3_cid)).unwrap());

    assert!(worker.untrack_root(&r3_cid));
    fault_store.fail_next_delete(LocalStoreError::Io("injected delete io".into()));
    g2.release_ok();
    let err3 = match pass3.as_mut().poll(&mut cx) {
        Poll::Ready(Err(e)) => e,
        other => panic!("expected LocalStore error on delete, got {other:?}"),
    };
    assert!(matches!(
        err3,
        ReplicationError::LocalStore(LocalStoreError::Io(_))
    ));
    assert_eq!(worker.replication_stats().passes_failed, 3);
    assert_eq!(worker.replication_stats().local_store_errors, 3);
    assert_eq!(worker.last_replication_error(), Some(err3));
}

#[test]
fn outbound_announce_root_stops_immediately_when_root_is_retired_mid_broadcast() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let pub_id = PeerId::from_static(b"ann-publisher");
    let peer1_id = PeerId::from_static(b"ann-peer-1");
    let peer2_id = PeerId::from_static(b"ann-peer-2");

    let peer1 = Host::new(
        HostConfig::new(peer1_id.clone())
            .with_replication(ReplicationConfig::new().with_accept_announced_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2800)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(peer1_id.clone(), peer1.peer_handler());

    let peer2 = Host::new(
        HostConfig::new(peer2_id.clone())
            .with_replication(ReplicationConfig::new().with_accept_announced_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2801)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(peer2_id.clone(), peer2.peer_handler());

    let publisher = Host::new(
        HostConfig::new(pub_id.clone())
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(ReplicationConfig::new().with_auto_track_published_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2802)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(pub_id, publisher.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Case 1: Retire R1 while OP_ANNOUNCE_ROOT to peer1 is pending, then release gate.
    let (r1_enc, r1_ref) = publisher
        .encode_object(
            &[],
            b"announce-race-root-1",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r1_cid = r1_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [r1_enc],
        r1_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    gated_transport.clear_recorded_calls();
    let ann_gate = gated_transport.gate_next_op(OP_ANNOUNCE_ROOT);
    let mut ann_fut = pin!(publisher.announce_root(&r1_cid));
    assert!(ann_fut.as_mut().poll(&mut cx).is_pending());
    assert!(ann_gate.is_entered());

    // Deliberately retire R1 while peer1's announcement is still pending.
    block_on_ready(publisher.retire_root(&r1_cid, &RetireOptions::collect_unreferenced())).unwrap();
    assert!(!publisher.tracked_roots().contains(&r1_cid));

    ann_gate.release_ok();
    let outcome = match ann_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected announce_root Ok after mid-broadcast retire, got {other:?}"),
    };
    assert_eq!(outcome.peers_contacted, 1);
    assert_eq!(outcome.peers_accepted + outcome.peers_failed, 1);
    let calls = gated_transport.recorded_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, peer1_id);
    assert_eq!(calls[0].1, OP_ANNOUNCE_ROOT);
    // Peer 2 must NEVER receive an announcement for the retired root!
    assert!(!peer2.tracked_roots().contains(&r1_cid));

    // Case 2: Retire R2 while OP_ANNOUNCE_ROOT to peer1 is pending and poll BEFORE
    //         gate release — broadcast aborts promptly without contacting peer2!
    let (r2_enc, r2_ref) = publisher
        .encode_object(
            &[],
            b"announce-race-root-2",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r2_cid = r2_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [r2_enc],
        r2_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    gated_transport.clear_recorded_calls();
    let ann_gate2 = gated_transport.gate_next_op(OP_ANNOUNCE_ROOT);
    let mut ann_fut2 = pin!(publisher.announce_root(&r2_cid));
    assert!(ann_fut2.as_mut().poll(&mut cx).is_pending());
    assert!(ann_gate2.is_entered());

    block_on_ready(publisher.retire_root(&r2_cid, &RetireOptions::collect_unreferenced())).unwrap();
    let outcome2 = match ann_fut2.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected prompt announce_root stop on retirement, got {other:?}"),
    };
    assert_eq!(outcome2.peers_contacted, 1);
    assert_eq!(outcome2.peers_failed, 1);
    assert_eq!(gated_transport.recorded_calls().len(), 1);
    assert!(!peer2.tracked_roots().contains(&r2_cid));

    // Case 3: Gate delivery BEFORE dispatch to peer1, retire R3 while pending,
    //         then release the gate — root cancellation wins the biased select
    //         so neither peer1 nor peer2 receives the retired announcement.
    let (r3_enc, r3_ref) = publisher
        .encode_object(
            &[],
            b"announce-race-root-3",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let r3_cid = r3_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [r3_enc],
        r3_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    gated_transport.clear_recorded_calls();
    let ann_gate3 = gated_transport.gate_next_op_before_dispatch(OP_ANNOUNCE_ROOT);
    let mut ann_fut3 = pin!(publisher.announce_root(&r3_cid));
    assert!(ann_fut3.as_mut().poll(&mut cx).is_pending());
    assert!(ann_gate3.is_entered());
    assert!(!peer1.tracked_roots().contains(&r3_cid));

    block_on_ready(publisher.retire_root(&r3_cid, &RetireOptions::collect_unreferenced())).unwrap();
    ann_gate3.release_ok();
    let outcome3 = match ann_fut3.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected root-cancelled announce_root Ok, got {other:?}"),
    };
    assert_eq!(outcome3.peers_contacted, 1);
    assert_eq!(outcome3.peers_accepted, 0);
    assert_eq!(outcome3.peers_failed, 1);
    assert_eq!(gated_transport.recorded_calls().len(), 1);
    assert!(!peer1.tracked_roots().contains(&r3_cid));
    assert!(!peer2.tracked_roots().contains(&r3_cid));
}

#[test]
fn outbound_announce_root_does_not_fallback_to_second_router_endpoint_after_retire() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let direct_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));
    let tor_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let router = Arc::new(TransportRouter::new(
        RoutingPolicy::dual_prefer_direct(),
        ReachabilityMode::TorEnabled,
        Arc::clone(&clock) as Arc<dyn Clock>,
    ));
    router
        .register_backend(Arc::new(PeerTransportBackend::new(
            TransportKind::DirectTcp,
            Arc::clone(&direct_transport) as Arc<dyn PeerTransport>,
        )))
        .unwrap();
    router
        .register_backend(Arc::new(PeerTransportBackend::new(
            TransportKind::Tor,
            Arc::clone(&tor_transport) as Arc<dyn PeerTransport>,
        )))
        .unwrap();

    let pub_id = PeerId::from_static(b"ann-router-publisher");
    let peer1_id = PeerId::from_static(b"ann-router-peer-1");
    let peer2_id = PeerId::from_static(b"ann-router-peer-2");

    for peer_id in [&peer1_id, &peer2_id] {
        router.set_peer_endpoints(
            peer_id.clone(),
            vec![
                EndpointDescriptor::new(TransportKind::DirectTcp, peer_id.as_bytes().to_vec()),
                EndpointDescriptor::new(TransportKind::Tor, peer_id.as_bytes().to_vec()),
            ],
        );
    }

    let peer1 = Host::new(
        HostConfig::new(peer1_id.clone())
            .with_replication(ReplicationConfig::new().with_accept_announced_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2810)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(peer1_id.clone(), peer1.peer_handler());

    let peer2 = Host::new(
        HostConfig::new(peer2_id.clone())
            .with_replication(ReplicationConfig::new().with_accept_announced_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2811)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(peer2_id.clone(), peer2.peer_handler());

    let publisher = Host::new(
        HostConfig::new(pub_id.clone())
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_replication(ReplicationConfig::new().with_auto_track_published_roots(true)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2812)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&router) as Arc<dyn PeerTransport>,
            Arc::new(MemoryLocalStore::unlimited()),
        ),
    );
    loopback.register_peer(pub_id, publisher.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Control: when not retired, an Unreachable first endpoint falls back to
    // the second endpoint via TransportRouter and delivers the announcement.
    let (ctrl_enc, ctrl_ref) = publisher
        .encode_object(
            &[],
            b"announce-router-control-root",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let ctrl_cid = ctrl_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [ctrl_enc],
        ctrl_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    direct_transport.clear_recorded_calls();
    tor_transport.clear_recorded_calls();
    let ctrl_gate =
        direct_transport.gate_next_op_failing(OP_ANNOUNCE_ROOT, TransportError::Unreachable);
    let mut ctrl_fut = pin!(publisher.announce_root(&ctrl_cid));
    assert!(ctrl_fut.as_mut().poll(&mut cx).is_pending());
    assert!(ctrl_gate.is_entered());
    assert!(tor_transport.recorded_calls().is_empty());

    ctrl_gate.release_ok();
    let ctrl_outcome = match ctrl_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected control announce_root Ok, got {other:?}"),
    };
    assert_eq!(ctrl_outcome.peers_contacted, 2);
    assert_eq!(ctrl_outcome.peers_accepted, 2);
    assert_eq!(ctrl_outcome.peers_failed, 0);
    assert_eq!(tor_transport.recorded_calls().len(), 1);
    assert_eq!(tor_transport.recorded_calls()[0].0, peer1_id);
    assert!(peer1.tracked_roots().contains(&ctrl_cid));
    assert!(peer2.tracked_roots().contains(&ctrl_cid));

    // Regression: gate the first endpoint to return Unreachable, retire the
    // root while pending, then release the gate before polling again.
    // root_cancel must win the biased select so TransportRouter never polls
    // the Unreachable result or dispatches to the Tor fallback endpoint.
    let (ret_enc, ret_ref) = publisher
        .encode_object(
            &[],
            b"announce-router-retired-root",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let ret_cid = ret_ref.cid().clone();
    block_on_ready(publisher.publish_dag(
        [ret_enc],
        ret_ref,
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();

    direct_transport.clear_recorded_calls();
    tor_transport.clear_recorded_calls();
    let ret_gate =
        direct_transport.gate_next_op_failing(OP_ANNOUNCE_ROOT, TransportError::Unreachable);
    let mut ret_fut = pin!(publisher.announce_root(&ret_cid));
    assert!(ret_fut.as_mut().poll(&mut cx).is_pending());
    assert!(ret_gate.is_entered());
    assert_eq!(direct_transport.recorded_calls().len(), 1);
    assert!(tor_transport.recorded_calls().is_empty());

    block_on_ready(publisher.retire_root(&ret_cid, &RetireOptions::collect_unreferenced()))
        .unwrap();
    assert!(!publisher.tracked_roots().contains(&ret_cid));

    ret_gate.release_ok();
    let ret_outcome = match ret_fut.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(o)) => o,
        other => panic!("expected retired announce_root Ok without fallback, got {other:?}"),
    };
    assert_eq!(ret_outcome.peers_contacted, 1);
    assert_eq!(ret_outcome.peers_accepted, 0);
    assert_eq!(ret_outcome.peers_failed, 1);
    assert_eq!(direct_transport.recorded_calls().len(), 1);
    assert!(
        tor_transport.recorded_calls().is_empty(),
        "TransportRouter must not fall back to second endpoint after root retirement"
    );
    assert!(!peer1.tracked_roots().contains(&ret_cid));
    assert!(!peer2.tracked_roots().contains(&ret_cid));
}

#[test]
fn retired_root_emits_no_retry_or_fallback_get_while_unrelated_roots_reconcile() {
    let clock = Arc::new(ManualClock::new());
    let spawner = Arc::new(TestSpawner::new());
    let loopback = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let gated_transport = Arc::new(GatedOpTransport::new(
        Arc::clone(&loopback) as Arc<dyn PeerTransport>
    ));

    let peer1_id = PeerId::from_static(b"fetch-peer-1");
    let peer2_id = PeerId::from_static(b"fetch-peer-2");
    let retirer_id = PeerId::from_static(b"fetch-retirer");

    let peer1_store = Arc::new(MemoryLocalStore::unlimited());
    let peer1 = Host::new(
        HostConfig::new(peer1_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2900)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&peer1_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(peer1_id.clone(), peer1.peer_handler());

    let peer2_store = Arc::new(MemoryLocalStore::unlimited());
    let peer2 = Host::new(
        HostConfig::new(peer2_id.clone())
            .with_replication(ReplicationConfig::new().with_k_target(2)),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2901)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&loopback) as Arc<dyn PeerTransport>,
            Arc::clone(&peer2_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(peer2_id.clone(), peer2.peer_handler());

    let retirer_store = Arc::new(MemoryLocalStore::unlimited());
    let retirer = Host::new(
        HostConfig::new(retirer_id.clone())
            .with_known_peers([peer1_id.clone(), peer2_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_max_retries_per_peer(2)
            .with_retry_backoff(DurationNs::ZERO, DurationNs::ZERO)
            .with_replication(
                ReplicationConfig::new()
                    .with_k_target(2)
                    .with_discover_roots_from_peers(false),
            ),
        HostCapabilities::new(
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(ChaCha20RngSource::new(2902)),
            TaskGroup::new(Arc::clone(&spawner) as Arc<dyn TaskSpawner>),
            Arc::clone(&gated_transport) as Arc<dyn PeerTransport>,
            Arc::clone(&retirer_store) as Arc<dyn LocalStore>,
        ),
    );
    loopback.register_peer(retirer_id, retirer.peer_handler());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    let mut run_failure_case = |label: &str, err: TransportError| {
        // Produce two roots where retired_cid < unrelated_cid in canonical CID order so
        // reconcile_once visits retired_cid first and unrelated_cid second!
        let (e1, r1) = peer1
            .encode_object(
                &[],
                format!("{label}-cand-1").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let (e2, r2) = peer1
            .encode_object(
                &[],
                format!("{label}-cand-2").as_bytes(),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let (ret_enc, ret_ref, unrel_enc, unrel_ref) = if r1.cid() < r2.cid() {
            (e1, r1, e2, r2)
        } else {
            (e2, r2, e1, r1)
        };
        let ret_cid = ret_ref.cid().clone();
        let unrel_cid = unrel_ref.cid().clone();

        // Publish ret_cid on peer1 (so present_count == 1 < k_target) and unrel_cid on peer2.
        block_on_ready(peer1.publish_dag(
            [ret_enc],
            ret_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();
        block_on_ready(peer2.publish_dag(
            [unrel_enc],
            unrel_ref,
            &PublishOptions::new().with_pin_roots(true),
        ))
        .unwrap();

        assert!(retirer.track_root(ret_cid.clone()));
        assert!(retirer.track_root(unrel_cid.clone()));
        gated_transport.clear_recorded_calls();

        // Gate the first OP_GET_OBJECT (for ret_cid on peer1) so it fails with `err` on release.
        let get_gate = gated_transport.gate_next_op_failing(OP_GET_OBJECT, err);
        let mut pass = pin!(retirer.reconcile_once());
        assert!(pass.as_mut().poll(&mut cx).is_pending());
        assert!(get_gate.is_entered());

        // Retire ret_cid while the first GET is pending.
        block_on_ready(retirer.retire_root(&ret_cid, &RetireOptions::collect_unreferenced()))
            .unwrap();

        // Release the failed GET and complete the pass.
        get_gate.release_ok();
        let rep = match pass.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(r)) => r,
            other => panic!("expected reconcile_once Ok for {label}, got {other:?}"),
        };

        // Count OP_GET_OBJECT calls targeting ret_cid vs unrel_cid.
        let ret_req_payload = encode_get_object_request(&GetObjectRequest::new(ret_cid.clone()));
        let unrel_req_payload =
            encode_get_object_request(&GetObjectRequest::new(unrel_cid.clone()));
        let get_calls_for_ret: Vec<_> = gated_transport
            .recorded_calls()
            .into_iter()
            .filter(|(_, op, payload)| *op == OP_GET_OBJECT && *payload == ret_req_payload)
            .collect();
        let get_calls_for_unrel: Vec<_> = gated_transport
            .recorded_calls()
            .into_iter()
            .filter(|(_, op, payload)| *op == OP_GET_OBJECT && *payload == unrel_req_payload)
            .collect();

        // Exactly ONE GET for ret_cid (the in-flight one before retirement): ZERO retries on
        // peer1 and ZERO fallback GETs to peer2!
        assert_eq!(get_calls_for_ret.len(), 1);
        assert_eq!(get_calls_for_ret[0].0, peer1_id);
        assert!(!block_on_ready(retirer_store.contains_object(&ret_cid)).unwrap());
        assert!(!retirer.tracked_roots().contains(&ret_cid));

        // Meanwhile, unrelated root unrel_cid STILL reconciled and flushed cleanly!
        assert_eq!(get_calls_for_unrel.len(), 1);
        assert!(retirer_store.contains_durable_object(&unrel_cid));
        assert!(
            rep.roots
                .iter()
                .any(|r| r.root_cid == unrel_cid && r.flushed)
        );
    };

    run_failure_case("timed-out-no-retry", TransportError::TimedOut);
    run_failure_case("not-found-no-fallback", TransportError::NotFound);
}
