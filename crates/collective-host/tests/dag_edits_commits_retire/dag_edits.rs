//! Offline and remote-assisted edits, structural sharing, key rotation, and
//! exact versus uncertain diffs on partial replicas (ADRs 0008 and 0010).

use std::collections::BTreeSet;
use std::sync::Arc;

use collective_host::{
    CachePolicy, DagNode, DagNodeEdit, DagNodeNavError, DagPathEdit, DraftAccessGrantResolver,
    EditDiff, EditError, EditOptions, EncodedNodeSpec, HostConfig, ObjectEncryption,
    PublishAccessEnvelope, PublishOptions, ReadError,
};
use collective_object::{
    Cid, CidVersion, CompressionCodec, EnvelopeVersion, HashAlgorithm, ObjectError, ObjectRef,
    canonical_links_from_refs,
};
use collective_storage::{CompletenessStatus, LocalStore, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{
    IndexedVecCodec, RecordingLocalStore, TestNet, block_on_ready, check_completeness,
    decode_indexed_vec, encode_indexed_vec, key_from_byte, publish_sample_dag_node_tree,
};

#[test]
fn offline_public_leaf_edit_reuses_unchanged_siblings_and_reports_exact_changed_set() {
    let net = TestNet::new();
    let remote_peer = PeerId::new("remote-peer");
    let remote_store = Arc::new(MemoryLocalStore::unlimited());
    let _remote = net.register_host(HostConfig::new(remote_peer.clone()), 1, remote_store);

    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("writer")).with_known_peers([remote_peer]),
        10,
        Arc::clone(&store),
    );

    let tree =
        publish_sample_dag_node_tree(&host, ObjectEncryption::Public, &PublishOptions::new());
    let r1 = tree.published.root_ref.clone();

    // Update leaf ["branch-a", "slot-0"] from "1890" -> "1891" offline.
    let outcome = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
        &EditOptions::new(),
    ))
    .unwrap();

    assert_ne!(outcome.root_ref.cid(), r1.cid());
    assert_eq!(outcome.previous_root_ref, r1);
    assert_eq!(outcome.read_telemetry.remote_fetches, 0);
    assert_eq!(outcome.read_telemetry.bytes_fetched, 0);
    assert_eq!(net.total_peer_calls(), 0);
    assert_eq!(outcome.exact_changed_objects(), Some(3));
    assert_eq!(outcome.exact_new_cids().unwrap().len(), 3);
    assert_eq!(outcome.objects_written, 3);
    assert_eq!(outcome.bytes_written, outcome.exact_new_bytes().unwrap());
    assert!(outcome.access_envelope.is_none());

    // Durable flush & root pin verified.
    let usage = store.usage_snapshot();
    assert_eq!(usage.volatile_bytes(), 0);
    assert!(!usage.has_unflushed_changes);
    assert!(block_on_ready(store.is_pinned(outcome.root_ref.cid())).unwrap());

    // Verify exact structural sharing of unchanged siblings.
    let r2_node = block_on_ready(host.read_dag_node(&outcome.root_ref))
        .unwrap()
        .node;
    let new_branch_a = r2_node.child("branch-a").unwrap().clone();
    let reused_branch_b = r2_node.child("branch-b").unwrap().clone();
    assert_ne!(new_branch_a.cid(), tree.branch_a.cid());
    assert_eq!(reused_branch_b, tree.branch_b);

    let new_branch_a_node = block_on_ready(host.read_dag_node(&new_branch_a))
        .unwrap()
        .node;
    let new_slot_0 = new_branch_a_node.child("slot-0").unwrap().clone();
    let reused_slot_1 = new_branch_a_node.child("slot-1").unwrap().clone();
    assert_ne!(new_slot_0.cid(), tree.a_slot_0.cid());
    assert_eq!(reused_slot_1, tree.a_slot_1);

    let mut expected_new_cids = vec![
        new_slot_0.cid().clone(),
        new_branch_a.cid().clone(),
        outcome.root_ref.cid().clone(),
    ];
    expected_new_cids.sort();
    assert_eq!(outcome.exact_new_cids(), Some(expected_new_cids.as_slice()));

    let expected_new_bytes: u64 = expected_new_cids
        .iter()
        .map(|cid| block_on_ready(store.object_size(cid)).unwrap())
        .sum();
    assert_eq!(outcome.exact_new_bytes(), Some(expected_new_bytes));

    // Both cited R1 ("1890") and corrected R2 ("1891") remain readable offline.
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path(&r1, &["branch-a", "slot-0"]))
            .unwrap()
            .value,
        DagNode::leaf(b"1890")
    );
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path(&outcome.root_ref, &["branch-a", "slot-0"]))
            .unwrap()
            .value,
        DagNode::leaf(b"1891")
    );
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path(&outcome.root_ref, &["branch-b", "slot-0"]))
            .unwrap()
            .value,
        DagNode::leaf(b"watershed")
    );

    // Content-addressed deduplication: editing branch-a/slot-0 to "watershed"
    // reuses existing branch-b/slot-0 CID already in Objects(R2), so
    // |Objects(R3) \ Objects(R2)| == 2 (only branch-a'' and R3).
    let dedup_outcome = block_on_ready(host.edit_dag_node(
        &outcome.root_ref,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"watershed"),
        &EditOptions::new(),
    ))
    .unwrap();
    assert_eq!(dedup_outcome.exact_changed_objects(), Some(2));
    assert!(
        !dedup_outcome
            .exact_new_cids()
            .unwrap()
            .contains(tree.b_slot_0.cid())
    );

    // Shard-local offline edit: a host retaining ONLY R1, branch-a, and
    // branch-a/slot-0 (missing branch-b, branch-b/slot-0, and branch-a/slot-1)
    // edits branch-a/slot-0 offline without ever fetching untouched siblings.
    // Without supplied R1 membership, the diff is reported as Uncertain rather
    // than claiming an exact cross-branch deduplicated diff.
    let shard_store = Arc::new(MemoryLocalStore::unlimited());
    let shard_host = net.host(
        HostConfig::new(PeerId::new("shard-writer")),
        11,
        Arc::clone(&shard_store),
    );
    for cid in [r1.cid(), tree.branch_a.cid(), tree.a_slot_0.cid()] {
        let obj = tree.objects_by_cid.get(cid).unwrap();
        block_on_ready(shard_store.put_object(cid, Arc::from(obj.raw_bytes()))).unwrap();
    }
    block_on_ready(shard_store.flush()).unwrap();

    let shard_edit = block_on_ready(shard_host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-shard"),
        &EditOptions::new(),
    ))
    .unwrap();
    assert_eq!(shard_edit.read_telemetry.remote_fetches, 0);
    assert!(!shard_edit.has_exact_diff());
    assert_eq!(shard_edit.diff.candidate_new_cids().len(), 3);
    assert!(shard_edit.diff.incomplete_at().is_some());
    let shard_r2 = block_on_ready(shard_host.read_dag_node(&shard_edit.root_ref))
        .unwrap()
        .node;
    assert_eq!(shard_r2.child("branch-b").unwrap(), &tree.branch_b);
    let shard_ba = block_on_ready(shard_host.read_dag_node(shard_r2.child("branch-a").unwrap()))
        .unwrap()
        .node;
    assert_eq!(shard_ba.child("slot-1").unwrap(), &tree.a_slot_1);
    assert_eq!(net.total_peer_calls(), 0);
}

#[test]
fn offline_keyed_edit_mints_fresh_keys_preserves_sibling_keys_and_rotates_access_envelope() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("private-writer")),
        20,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0xA1);
    let bob_key = key_from_byte(0xB2);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());
    let bob_resolver = DraftAccessGrantResolver::new(bob_key.clone());

    let tree = publish_sample_dag_node_tree(
        &host,
        ObjectEncryption::Keyed,
        &PublishOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
            bob_key,
        ])),
    );
    let r1 = tree.published.root_ref.clone();
    let e1 = tree.published.access_envelope.as_ref().unwrap().cid.clone();

    // Before revocation, both Alice and Bob open E1 offline.
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path_via_envelope(
            &e1,
            &bob_resolver,
            &["branch-a", "slot-0"],
        ))
        .unwrap()
        .value,
        DagNode::leaf(b"1890")
    );

    // Alice edits ["branch-a", "slot-0"] -> "1891" and issues E2 revoking Bob.
    let outcome = block_on_ready(
        host.edit_dag_node(
            &r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
            &EditOptions::new()
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();

    assert_ne!(outcome.root_ref.cid(), r1.cid());
    assert!(outcome.root_ref.is_keyed());
    assert_eq!(outcome.read_telemetry.remote_fetches, 0);
    assert_eq!(outcome.exact_changed_objects(), Some(3));
    assert_eq!(outcome.objects_written, 4); // 3 DAG objects + E2
    let e2 = outcome.access_envelope.as_ref().unwrap().cid.clone();
    let e2_size = block_on_ready(store.object_size(&e2)).unwrap();
    assert_eq!(
        outcome.bytes_written,
        outcome.exact_new_bytes().unwrap() + e2_size
    );
    assert!(block_on_ready(store.is_pinned(&e2)).unwrap());
    assert!(block_on_ready(store.is_pinned(outcome.root_ref.cid())).unwrap());

    // Inspect rewritten path keys vs reused sibling keys.
    let r2_node = block_on_ready(host.read_dag_node(&outcome.root_ref))
        .unwrap()
        .node;
    let new_ba = r2_node.child("branch-a").unwrap().clone();
    let reused_bb = r2_node.child("branch-b").unwrap().clone();
    let new_ba_node = block_on_ready(host.read_dag_node(&new_ba)).unwrap().node;
    let new_a0 = new_ba_node.child("slot-0").unwrap().clone();
    let reused_a1 = new_ba_node.child("slot-1").unwrap().clone();

    // Fresh random keys on changed path (forward revocation).
    assert_ne!(outcome.root_ref.key().unwrap(), r1.key().unwrap());
    assert_ne!(new_ba.key().unwrap(), tree.branch_a.key().unwrap());
    assert_ne!(new_a0.key().unwrap(), tree.a_slot_0.key().unwrap());

    // Lazy revocation: unchanged sibling ObjectRef::Keyed preserved verbatim
    // (identical CID AND identical ObjectKey).
    assert_eq!(reused_bb, tree.branch_b);
    assert_eq!(reused_a1, tree.a_slot_1);

    // Alice opens E2 and reads both updated and shared leaves offline.
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path_via_envelope(
            &e2,
            &alice_resolver,
            &["branch-a", "slot-0"],
        ))
        .unwrap()
        .value,
        DagNode::leaf(b"1891")
    );
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path_via_envelope(
            &e2,
            &alice_resolver,
            &["branch-a", "slot-1"],
        ))
        .unwrap()
        .value,
        DagNode::leaf(b"1894")
    );
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path_via_envelope(
            &e2,
            &alice_resolver,
            &["branch-b", "slot-0"],
        ))
        .unwrap()
        .value,
        DagNode::leaf(b"watershed")
    );

    // Revoked Bob cannot unwrap E2 or decrypt R2 / B1' / L1' with old keys.
    assert!(matches!(
        block_on_ready(host.resolve_access_envelope(&e2, &bob_resolver)),
        Err(ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        })
    ));
    for (old, new) in [
        (&r1, &outcome.root_ref),
        (&tree.branch_a, &new_ba),
        (&tree.a_slot_0, &new_a0),
    ] {
        let stale = ObjectRef::keyed(new.cid().clone(), old.key().unwrap().clone());
        assert!(matches!(
            block_on_ready(host.read_dag_node(&stale)),
            Err(ReadError::Object {
                source: ObjectError::DecryptionFailed,
                ..
            })
        ));
    }
    // Removing Bob from E2 cannot take away E1 or the unchanged sibling.
    for (slot, value) in [("slot-0", b"1890"), ("slot-1", b"1894")] {
        let old = block_on_ready(host.resolve_dag_node_path_via_envelope(
            &e1,
            &bob_resolver,
            &["branch-a", slot],
        ))
        .unwrap();
        assert_eq!(old.value, DagNode::leaf(value));
        assert_eq!(old.telemetry.remote_fetches, 0);
    }

    // ADR 0010 optional eager re-encryption of unchanged leaf under fresh key.
    let eager = block_on_ready(host.edit_dag_node(
        &outcome.root_ref,
        DagNodeEdit::set_leaf(["branch-b", "slot-0"], b"watershed"),
        &EditOptions::new().with_reencrypt_unchanged(true),
    ))
    .unwrap();
    assert_ne!(eager.root_ref.cid(), outcome.root_ref.cid());
    assert_eq!(eager.exact_changed_objects(), Some(3));
    let r3_node = block_on_ready(host.read_dag_node(&eager.root_ref))
        .unwrap()
        .node;
    let reencrypted_bb = r3_node.child("branch-b").unwrap();
    assert_ne!(reencrypted_bb.cid(), tree.branch_b.cid());
    assert_ne!(reencrypted_bb.key().unwrap(), tree.branch_b.key().unwrap());
    // Unchanged branch-a' from R2 stays reused verbatim!
    assert_eq!(r3_node.child("branch-a").unwrap(), &new_ba);
    assert_eq!(net.total_peer_calls(), 0);
}

#[test]
fn no_op_edits_and_invalid_edit_batches_are_rejected_without_mutating_store() {
    let net = TestNet::new();
    let pub_store = Arc::new(MemoryLocalStore::unlimited());
    let pub_host = net.host(
        HostConfig::new(PeerId::new("pub-noop")),
        30,
        Arc::clone(&pub_store),
    );
    let pub_tree =
        publish_sample_dag_node_tree(&pub_host, ObjectEncryption::Public, &PublishOptions::new());
    let pub_r1 = pub_tree.published.root_ref.clone();
    let pub_usage_before = pub_store.usage_snapshot();

    // Empty edit list -> NoOpEdit.
    assert!(
        block_on_ready(pub_host.edit_dag_nodes(&pub_r1, Vec::new(), &EditOptions::new()))
            .unwrap_err()
            .is_no_op()
    );

    // Identical SetLeaf in Public mode -> NoOpEdit.
    assert!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1890"),
            &EditOptions::new(),
        ))
        .unwrap_err()
        .is_no_op()
    );

    // Identical UpdateLeaf in Public mode -> NoOpEdit.
    assert!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::update_leaf(["branch-a", "slot-0"], |b| b.to_vec()),
            &EditOptions::new(),
        ))
        .unwrap_err()
        .is_no_op()
    );

    // ReplaceRef with identical ObjectRef -> NoOpEdit.
    assert!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::replace_ref(
                ["branch-a", "slot-0"],
                pub_tree.a_slot_0.clone(),
                Vec::new()
            ),
            &EditOptions::new(),
        ))
        .unwrap_err()
        .is_no_op()
    );

    // Conflicting paths: duplicate, ancestor/descendant prefix, and root + child.
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_nodes(
            &pub_r1,
            vec![
                DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"v1"),
                DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"v2"),
            ],
            &EditOptions::new(),
        )),
        Err(EditError::ConflictingPaths)
    ));
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_nodes(
            &pub_r1,
            vec![
                DagNodeEdit::set_leaf(["branch-a"], b"collapse"),
                DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"v2"),
            ],
            &EditOptions::new(),
        )),
        Err(EditError::ConflictingPaths)
    ));
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_nodes(
            &pub_r1,
            vec![
                DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"v2"),
                DagNodeEdit::set_leaf(["branch-a"], b"collapse"),
            ],
            &EditOptions::new(),
        )),
        Err(EditError::ConflictingPaths)
    ));

    // Cannot remove root at empty path.
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::remove::<&str, _>([]),
            &EditOptions::new(),
        )),
        Err(EditError::CannotRemoveRoot)
    ));

    // Missing intermediate path segment and missing remove target.
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::set_leaf(["no-such-branch", "slot-0"], b"x"),
            &EditOptions::new(),
        )),
        Err(EditError::MissingPathSegment { depth: 0, .. })
    ));
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::remove(["branch-a", "no-such-slot"]),
            &EditOptions::new(),
        )),
        Err(EditError::MissingPathSegment { depth: 1, .. })
    ));

    // Descending through a Leaf -> UnexpectedLeaf; UpdateLeaf on Branch -> UnexpectedBranch.
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0", "deeper"], b"x"),
            &EditOptions::new(),
        )),
        Err(EditError::Callback {
            depth: 2,
            error: DagNodeNavError::UnexpectedLeaf,
            ..
        })
    ));
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::update_leaf(["branch-a"], |b| b.to_vec()),
            &EditOptions::new(),
        )),
        Err(EditError::Callback {
            depth: 1,
            error: DagNodeNavError::UnexpectedBranch,
            ..
        })
    ));
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::update_leaf(["branch-a", "absent"], |b| b.to_vec()),
            &EditOptions::new(),
        )),
        Err(EditError::Callback {
            depth: 2,
            error: DagNodeNavError::MissingChild(key),
            ..
        }) if key == b"absent"
    ));

    // AccessEnvelope on Public root rejected cleanly.
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
            &EditOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients(
                [key_from_byte(0xAA)]
            )),
        )),
        Err(EditError::Object(ObjectError::MalformedEncoding { .. }))
    ));

    // LocalStore remained completely untouched across all rejections.
    assert_eq!(pub_store.usage_snapshot(), pub_usage_before);

    // Keyed mode also rejects logical no-op edits (default reencrypt_unchanged = false).
    let key_store = Arc::new(MemoryLocalStore::unlimited());
    let key_host = net.host(
        HostConfig::new(PeerId::new("key-noop")),
        31,
        Arc::clone(&key_store),
    );
    let key_tree =
        publish_sample_dag_node_tree(&key_host, ObjectEncryption::Keyed, &PublishOptions::new());
    let key_r1 = key_tree.published.root_ref.clone();
    let key_usage_before = key_store.usage_snapshot();

    assert!(
        block_on_ready(key_host.edit_dag_node(
            &key_r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1890"),
            &EditOptions::new(),
        ))
        .unwrap_err()
        .is_no_op()
    );
    assert!(
        block_on_ready(key_host.edit_dag_node(
            &key_r1,
            DagNodeEdit::update_leaf(["branch-a", "slot-0"], |b| b.to_vec()),
            &EditOptions::new(),
        ))
        .unwrap_err()
        .is_no_op()
    );
    assert!(
        block_on_ready(key_host.edit_dag_node(
            &key_r1,
            DagNodeEdit::replace_ref(
                ["branch-a", "slot-0"],
                key_tree.a_slot_0.clone(),
                Vec::new()
            ),
            &EditOptions::new(),
        ))
        .unwrap_err()
        .is_no_op()
    );
    assert_eq!(key_store.usage_snapshot(), key_usage_before);

    // Shutdown rejects edits immediately.
    pub_host.shutdown();
    assert!(matches!(
        block_on_ready(pub_host.edit_dag_node(
            &pub_r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"after-shutdown"),
            &EditOptions::new(),
        )),
        Err(EditError::ShutDown)
    ));
}

#[test]
fn multi_path_merged_edit_mixed_compression_and_custom_dag_edit_codec() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("multi-writer")),
        40,
        Arc::clone(&store),
    );
    let tree =
        publish_sample_dag_node_tree(&host, ObjectEncryption::Public, &PublishOptions::new());
    let r1 = tree.published.root_ref.clone();

    // Single merged edit:
    // - Update branch-a/slot-0 in place with DRAFT_V1 compression (ADR 0009 mixed format!)
    // - Insert brand-new branch-a/slot-2
    // - Remove branch-b/slot-0
    let outcome = block_on_ready(host.edit_dag_nodes(
        &r1,
        vec![
            DagNodeEdit::update_leaf_compressed(
                ["branch-a", "slot-0"],
                CompressionCodec::DRAFT_V1,
                |old| {
                    let mut v = old.to_vec();
                    v.extend_from_slice(b"----1891");
                    v
                },
            ),
            DagNodeEdit::set_leaf(["branch-a", "slot-2"], b"brand-new-entry"),
            DagNodeEdit::remove(["branch-b", "slot-0"]),
        ],
        &EditOptions::new(),
    ))
    .unwrap();

    // Exactly 5 new objects: slot-0', slot-2, branch-a' (written ONCE!), branch-b', R2.
    assert_eq!(outcome.exact_changed_objects(), Some(5));
    assert_eq!(outcome.objects_written, 5);

    assert_eq!(
        block_on_ready(host.resolve_dag_node_path(&outcome.root_ref, &["branch-a", "slot-0"]))
            .unwrap()
            .value,
        DagNode::leaf(b"1890----1891")
    );
    assert_eq!(
        block_on_ready(host.resolve_dag_node_path(&outcome.root_ref, &["branch-a", "slot-2"]))
            .unwrap()
            .value,
        DagNode::leaf(b"brand-new-entry")
    );
    // branch-a/slot-1 was reused verbatim with its original NONE compression.
    let r2_node = block_on_ready(host.read_dag_node(&outcome.root_ref))
        .unwrap()
        .node;
    let new_ba = block_on_ready(host.read_dag_node(r2_node.child("branch-a").unwrap()))
        .unwrap()
        .node;
    assert_eq!(new_ba.child("slot-1").unwrap(), &tree.a_slot_1);
    let new_bb = block_on_ready(host.read_dag_node(r2_node.child("branch-b").unwrap()))
        .unwrap()
        .node;
    assert!(new_bb.as_branch().unwrap().is_empty());

    // Custom schema-agnostic DagEditCodec<usize> (positional Vec<ObjectRef>).
    let (l0_obj, l0_ref) = host
        .encode_object(
            &[],
            b"raw-leaf-0",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (l1_obj, l1_ref) = host
        .encode_object(
            &[],
            b"raw-leaf-1",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let inner_refs = vec![l0_ref, l1_ref.clone()];
    let (inner_obj, inner_ref) = host
        .encode_object(
            &canonical_links_from_refs(inner_refs.iter()),
            &encode_indexed_vec(&inner_refs),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let root_refs = vec![inner_ref];
    let (root_obj, idx_r1) = host
        .encode_object(
            &canonical_links_from_refs(root_refs.iter()),
            &encode_indexed_vec(&root_refs),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(host.publish_dag(
        [l0_obj, l1_obj, inner_obj, root_obj],
        idx_r1.clone(),
        &PublishOptions::new(),
    ))
    .unwrap();

    let mut codec = IndexedVecCodec;
    let custom_edit = block_on_ready(host.edit_dag(
        &idx_r1,
        vec![DagPathEdit::put_spec(
            [0usize, 0usize],
            EncodedNodeSpec::new(Vec::new(), b"raw-leaf-0-updated".to_vec()),
        )],
        &mut codec,
        &EditOptions::new(),
    ))
    .unwrap();
    assert_eq!(custom_edit.exact_changed_objects(), Some(3));
    let updated_root_dec = block_on_ready(host.read_object(&custom_edit.root_ref)).unwrap();
    let updated_root_vec = decode_indexed_vec(&updated_root_dec.object).unwrap();
    let updated_inner_dec = block_on_ready(host.read_object(&updated_root_vec[0])).unwrap();
    let updated_inner_vec = decode_indexed_vec(&updated_inner_dec.object).unwrap();
    assert_eq!(updated_inner_vec[1], l1_ref);
    let updated_leaf_dec = block_on_ready(host.read_object(&updated_inner_vec[0])).unwrap();
    assert_eq!(updated_leaf_dec.entity_bytes(), b"raw-leaf-0-updated");
}

#[test]
fn remote_uncached_edit_diff_and_shard_replace_ref_descendants_are_preserved() {
    let net = TestNet::new();
    let origin_id = PeerId::new("origin-peer");
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let origin_host = net.register_host(
        HostConfig::new(origin_id.clone()),
        80,
        Arc::clone(&origin_store),
    );
    let tree = publish_sample_dag_node_tree(
        &origin_host,
        ObjectEncryption::Public,
        &PublishOptions::new(),
    );
    let r1 = tree.published.root_ref.clone();

    // A. Remote-assisted edit with CachePolicy::Disabled: R1 and branch-a are
    //    fetched remotely and never cached in LocalStore, yet changed_objects
    //    must still be exact (`3`: new leaf, new branch-a, R2) without
    //    falsely counting unchanged siblings `branch-b` or `slot-1`.
    let remote_editor_store = Arc::new(MemoryLocalStore::unlimited());
    let remote_editor = net.host(
        HostConfig::new(PeerId::new("remote-editor"))
            .with_known_peers([origin_id])
            .with_cache_policy(CachePolicy::Disabled),
        81,
        Arc::clone(&remote_editor_store),
    );

    let remote_edit = block_on_ready(
        remote_editor.edit_dag_node(
            &r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-remote"),
            &EditOptions::new()
                .with_allow_remote_fetch(true)
                .with_previous_root_members(origin_host.edition_members(r1.cid()).unwrap()),
        ),
    )
    .unwrap();
    assert_eq!(remote_edit.exact_changed_objects(), Some(3));
    let remote_new_cids = remote_edit.exact_new_cids().unwrap();
    assert_eq!(remote_new_cids.len(), 3);
    assert!(!remote_new_cids.contains(tree.branch_b.cid()));
    assert!(!remote_new_cids.contains(tree.a_slot_1.cid()));

    // Without supplied R1 membership, the same remote uncached edit reports
    // EditDiff::Uncertain rather than treating an incomplete R1 view as exact.
    let remote_edit_uncertain = block_on_ready(remote_editor.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1892-remote"),
        &EditOptions::new().with_allow_remote_fetch(true),
    ))
    .unwrap();
    assert!(!remote_edit_uncertain.has_exact_diff());
    assert_eq!(remote_edit_uncertain.diff.candidate_new_cids().len(), 3);
    assert!(
        !remote_edit_uncertain
            .diff
            .candidate_new_cids()
            .contains(tree.branch_b.cid())
    );
    assert!(
        !remote_edit_uncertain
            .diff
            .candidate_new_cids()
            .contains(tree.a_slot_1.cid())
    );

    // B. Shard host holds only R1 (branch-b and b_slot_0 are unretained, so
    //    branch-b is in r1_cids while b_slot_0 is absent locally). Promoting
    //    branch-b to root via ReplaceRef carrying [enc_branch_b, enc_b_slot_0]
    //    must persist BOTH objects so the new root is a CompleteCopy.
    let shard_store = Arc::new(MemoryLocalStore::unlimited());
    let shard_host = net.host(
        HostConfig::new(PeerId::new("shard-promoter")),
        82,
        Arc::clone(&shard_store),
    );
    let r1_obj = tree.objects_by_cid.get(r1.cid()).unwrap();
    block_on_ready(shard_store.put_object(r1.cid(), Arc::from(r1_obj.raw_bytes()))).unwrap();
    block_on_ready(shard_store.flush()).unwrap();

    let enc_branch_b = tree
        .objects_by_cid
        .get(tree.branch_b.cid())
        .unwrap()
        .clone();
    let enc_b_slot_0 = tree
        .objects_by_cid
        .get(tree.b_slot_0.cid())
        .unwrap()
        .clone();
    let promoted = block_on_ready(shard_host.edit_dag_node(
        &r1,
        DagNodeEdit::replace_ref(
            std::iter::empty::<&str>(),
            tree.branch_b.clone(),
            vec![enc_branch_b, enc_b_slot_0],
        ),
        &EditOptions::new(),
    ))
    .unwrap();
    assert_eq!(promoted.root_ref, tree.branch_b);
    assert_eq!(promoted.exact_changed_objects(), Some(0));
    assert_eq!(promoted.objects_written, 2);
    assert!(block_on_ready(shard_store.contains_object(tree.branch_b.cid())).unwrap());
    assert!(block_on_ready(shard_store.contains_object(tree.b_slot_0.cid())).unwrap());
    assert_eq!(
        check_completeness(&shard_store, promoted.root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
}

// Regression (PRRT_kwDOWeBLuM7IsTXV): Remote-assisted no-op edit stages
// remote cache candidates and leaves LocalStore untouched on rejection.
#[test]
fn remote_assisted_no_op_edit_leaves_local_store_untouched_with_caching_enabled() {
    let net = TestNet::new();
    let origin_id = PeerId::new("noop-origin");
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let origin_host = net.register_host(
        HostConfig::new(origin_id.clone()),
        100,
        Arc::clone(&origin_store),
    );
    let tree = publish_sample_dag_node_tree(
        &origin_host,
        ObjectEncryption::Public,
        &PublishOptions::new(),
    );
    let r1 = tree.published.root_ref.clone();

    for (seed, policy) in [
        (101u64, CachePolicy::Opportunistic),
        (102u64, CachePolicy::OpportunisticDurable),
    ] {
        let editor_store = Arc::new(MemoryLocalStore::unlimited());
        let editor = net.host(
            HostConfig::new(PeerId::new(format!("remote-noop-{seed}")))
                .with_known_peers([origin_id.clone()])
                .with_cache_policy(policy),
            seed,
            Arc::clone(&editor_store),
        );
        let usage_before = editor_store.usage_snapshot();

        // Identical SetLeaf (fetches R1 and branch-a remotely).
        let err_set = block_on_ready(editor.edit_dag_node(
            &r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1890"),
            &EditOptions::new().with_allow_remote_fetch(true),
        ))
        .unwrap_err();
        assert!(err_set.is_no_op());
        assert_eq!(editor_store.usage_snapshot(), usage_before);
        assert!(
            block_on_ready(editor_store.pinned_cids())
                .unwrap()
                .is_empty()
        );
        for cid in [r1.cid(), tree.branch_a.cid(), tree.a_slot_0.cid()] {
            assert!(!block_on_ready(editor_store.contains_object(cid)).unwrap());
        }

        // Identical UpdateLeaf / Transform (fetches R1, branch-a, and slot-0 remotely).
        let err_transform = block_on_ready(editor.edit_dag_node(
            &r1,
            DagNodeEdit::update_leaf(["branch-a", "slot-0"], |b| b.to_vec()),
            &EditOptions::new().with_allow_remote_fetch(true),
        ))
        .unwrap_err();
        assert!(err_transform.is_no_op());
        assert_eq!(editor_store.usage_snapshot(), usage_before);
        assert!(
            block_on_ready(editor_store.pinned_cids())
                .unwrap()
                .is_empty()
        );
        for cid in [r1.cid(), tree.branch_a.cid(), tree.a_slot_0.cid()] {
            assert!(!block_on_ready(editor_store.contains_object(cid)).unwrap());
        }

        // Non-no-op remote-assisted edit succeeds, writes & pins R2, caches
        // fetched ancestors, and flushes durably (0 volatile bytes).
        let ok = block_on_ready(
            editor.edit_dag_node(
                &r1,
                DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-cached"),
                &EditOptions::new()
                    .with_allow_remote_fetch(true)
                    .with_previous_root_members(origin_host.edition_members(r1.cid()).unwrap()),
            ),
        )
        .unwrap();
        assert_eq!(ok.exact_changed_objects(), Some(3));
        assert_eq!(editor_store.usage_snapshot().volatile_bytes(), 0);
        assert!(!editor_store.usage_snapshot().has_unflushed_changes);
        assert!(block_on_ready(editor_store.contains_object(r1.cid())).unwrap());
        assert!(block_on_ready(editor_store.contains_object(tree.branch_a.cid())).unwrap());
    }
}

// Regression (PRRT_kwDOWeBLuM7IsTXa): Mixed batch ReplaceRef with
// unchanged reference retains validated supporting objects.
#[test]
fn replace_ref_mixed_batch_retains_supporting_objects_for_unchanged_sibling() {
    let net = TestNet::new();
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let origin_host = net.host(
        HostConfig::new(PeerId::new("mixed-origin")),
        110,
        Arc::clone(&origin_store),
    );
    let tree = publish_sample_dag_node_tree(
        &origin_host,
        ObjectEncryption::Public,
        &PublishOptions::new(),
    );
    let r1 = tree.published.root_ref.clone();

    // Shard host holds R1, branch-a, a_slot_0, and a_slot_1 — missing branch-b
    // and b_slot_0.
    let shard_store = Arc::new(MemoryLocalStore::unlimited());
    let shard_host = net.host(
        HostConfig::new(PeerId::new("mixed-shard")),
        111,
        Arc::clone(&shard_store),
    );
    for cid in [
        r1.cid(),
        tree.branch_a.cid(),
        tree.a_slot_0.cid(),
        tree.a_slot_1.cid(),
    ] {
        let obj = tree.objects_by_cid.get(cid).unwrap();
        block_on_ready(shard_store.put_object(cid, Arc::from(obj.raw_bytes()))).unwrap();
    }
    block_on_ready(shard_store.flush()).unwrap();

    let enc_branch_b = tree
        .objects_by_cid
        .get(tree.branch_b.cid())
        .unwrap()
        .clone();
    let enc_b_slot_0 = tree
        .objects_by_cid
        .get(tree.b_slot_0.cid())
        .unwrap()
        .clone();

    // Solo identical-reference ReplaceRef supplying supporting objects is STILL
    // rejected as NoOpEdit before mutating LocalStore.
    let usage_before = shard_store.usage_snapshot();
    let noop_err = block_on_ready(shard_host.edit_dag_node(
        &r1,
        DagNodeEdit::replace_ref(
            ["branch-b"],
            tree.branch_b.clone(),
            vec![enc_branch_b.clone(), enc_b_slot_0.clone()],
        ),
        &EditOptions::new(),
    ))
    .unwrap_err();
    assert!(noop_err.is_no_op());
    assert_eq!(shard_store.usage_snapshot(), usage_before);
    assert!(!block_on_ready(shard_store.contains_object(tree.branch_b.cid())).unwrap());

    // Mixed batch: change branch-a/slot-0 while supplying missing branch-b +
    // b_slot_0 via identical-reference ReplaceRef -> resulting R2 is CompleteCopy!
    let outcome = block_on_ready(
        shard_host.edit_dag_nodes(
            &r1,
            vec![
                DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-mixed"),
                DagNodeEdit::replace_ref(
                    ["branch-b"],
                    tree.branch_b.clone(),
                    vec![enc_branch_b, enc_b_slot_0],
                ),
            ],
            &EditOptions::new()
                .with_previous_root_members(origin_host.edition_members(r1.cid()).unwrap()),
        ),
    )
    .unwrap();
    assert_eq!(outcome.exact_changed_objects(), Some(3));
    assert_eq!(outcome.objects_written, 5); // 3 new path objects + branch_b + b_slot_0
    assert!(block_on_ready(shard_store.contains_object(tree.branch_b.cid())).unwrap());
    assert!(block_on_ready(shard_store.contains_object(tree.b_slot_0.cid())).unwrap());
    assert_eq!(
        check_completeness(&shard_store, outcome.root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
}

// Regression (PRRT_kwDOWeBLuM7IsTW6): Path-local edit never reads
// untouched sibling branches or their descendants from LocalStore.
#[test]
fn leaf_edit_never_reads_untouched_sibling_subtrees_from_local_store() {
    let net = TestNet::new();

    // 1. Public tree: ordinary leaf edit AND cross-branch deduplicating edit.
    let pub_mem = Arc::new(MemoryLocalStore::unlimited());
    let pub_rec = Arc::new(RecordingLocalStore::new(Arc::clone(&pub_mem)));
    let pub_host = net.host(
        HostConfig::new(PeerId::new("rec-pub")),
        130,
        Arc::clone(&pub_rec),
    );
    let pub_tree =
        publish_sample_dag_node_tree(&pub_host, ObjectEncryption::Public, &PublishOptions::new());
    let pub_r1 = pub_tree.published.root_ref.clone();

    pub_rec.clear_reads();
    let edit1 = block_on_ready(pub_host.edit_dag_node(
        &pub_r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
        &EditOptions::new(),
    ))
    .unwrap();
    assert_eq!(edit1.exact_changed_objects(), Some(3));
    let reads1 = pub_rec.recorded_reads();
    assert_eq!(
        reads1,
        vec![pub_r1.cid().clone(), pub_tree.branch_a.cid().clone()]
    );
    assert!(!reads1.contains(pub_tree.branch_b.cid()));
    assert!(!reads1.contains(pub_tree.b_slot_0.cid()));
    assert!(!reads1.contains(pub_tree.a_slot_1.cid()));

    // Cross-branch deduplicating edit ("watershed") on R2 also never reads
    // untouched sibling branch-b, b_slot_0, or a_slot_1!
    pub_rec.clear_reads();
    let edit2 = block_on_ready(pub_host.edit_dag_node(
        &edit1.root_ref,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"watershed"),
        &EditOptions::new(),
    ))
    .unwrap();
    assert_eq!(edit2.exact_changed_objects(), Some(2));
    let reads2 = pub_rec.recorded_reads();
    assert_eq!(reads2.len(), 2); // Only R2 and branch-a'
    assert!(!reads2.contains(pub_tree.branch_b.cid()));
    assert!(!reads2.contains(pub_tree.b_slot_0.cid()));
    assert!(!reads2.contains(pub_tree.a_slot_1.cid()));

    // 2. Keyed tree: leaf edit never reads untouched sibling branch-b,
    //    b_slot_0, or a_slot_1.
    let key_mem = Arc::new(MemoryLocalStore::unlimited());
    let key_rec = Arc::new(RecordingLocalStore::new(Arc::clone(&key_mem)));
    let key_host = net.host(
        HostConfig::new(PeerId::new("rec-key")),
        131,
        Arc::clone(&key_rec),
    );
    let key_tree =
        publish_sample_dag_node_tree(&key_host, ObjectEncryption::Keyed, &PublishOptions::new());
    let key_r1 = key_tree.published.root_ref.clone();

    key_rec.clear_reads();
    let key_edit = block_on_ready(key_host.edit_dag_node(
        &key_r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-keyed"),
        &EditOptions::new(),
    ))
    .unwrap();
    assert_eq!(key_edit.exact_changed_objects(), Some(3));
    let key_reads = key_rec.recorded_reads();
    assert!(!key_reads.contains(key_tree.branch_b.cid()));
    assert!(!key_reads.contains(key_tree.b_slot_0.cid()));
    assert!(!key_reads.contains(key_tree.a_slot_1.cid()));
}

// Regression (PRRT_kwDOWeBLuM7IsTXC): Cross-branch shard deduplication
// handles typed uncertainty, require_exact_diff, and supplied membership.
#[test]
fn shard_cross_branch_deduplication_handles_uncertainty_and_supplied_membership() {
    let net = TestNet::new();
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let origin_host = net.host(
        HostConfig::new(PeerId::new("shard-dedup-origin")),
        140,
        Arc::clone(&origin_store),
    );
    let tree = publish_sample_dag_node_tree(
        &origin_host,
        ObjectEncryption::Public,
        &PublishOptions::new(),
    );
    let r1 = tree.published.root_ref.clone();
    let r1_members = origin_host.edition_members(r1.cid()).unwrap();
    assert_eq!(r1_members.len(), 6);

    // Shard host holds ONLY R1, branch-a, and a_slot_0 (missing branch-b,
    // b_slot_0 = "watershed", and a_slot_1).
    let shard_mem = Arc::new(MemoryLocalStore::unlimited());
    let shard_rec = Arc::new(RecordingLocalStore::new(Arc::clone(&shard_mem)));
    let shard_host = net.host(
        HostConfig::new(PeerId::new("shard-dedup-writer")),
        141,
        Arc::clone(&shard_rec),
    );
    for cid in [r1.cid(), tree.branch_a.cid(), tree.a_slot_0.cid()] {
        let obj = tree.objects_by_cid.get(cid).unwrap();
        block_on_ready(shard_mem.put_object(cid, Arc::from(obj.raw_bytes()))).unwrap();
    }
    block_on_ready(shard_mem.flush()).unwrap();

    // A. Without supplied membership and with require_exact_diff = true:
    //    rejects before writing or pinning!
    let usage_before = shard_mem.usage_snapshot();
    let err_exact = block_on_ready(shard_host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"watershed"),
        &EditOptions::new().with_require_exact_diff(true),
    ))
    .unwrap_err();
    assert!(matches!(
        err_exact,
        EditError::IncompletePreviousEdition { .. }
    ));
    assert_eq!(shard_mem.usage_snapshot(), usage_before);

    // B. With an inconsistent supplied membership set omitting R1: rejects
    //    before mutating LocalStore.
    let bad_members: BTreeSet<Cid> = [tree.branch_a.cid().clone()].into_iter().collect();
    let err_bad = block_on_ready(shard_host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"watershed"),
        &EditOptions::new().with_previous_root_members(bad_members),
    ))
    .unwrap_err();
    assert_eq!(
        err_bad,
        EditError::InvalidPreviousEditionMembers {
            missing_cid: r1.cid().clone(),
        }
    );
    assert_eq!(shard_mem.usage_snapshot(), usage_before);

    // C. Without supplied membership (default require_exact_diff = false):
    //    succeeds with typed EditDiff::Uncertain rather than a false Exact(3).
    let uncertain = block_on_ready(shard_host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-uncertain"),
        &EditOptions::new(),
    ))
    .unwrap();
    assert!(matches!(uncertain.diff, EditDiff::Uncertain { .. }));
    assert!(uncertain.exact_changed_objects().is_none());

    // D. With supplied complete R1 membership, changing branch-a/slot-0 to
    //    "watershed" (which already belongs to R1 beneath unavailable branch-b)
    //    returns EXACT diff of 2 objects (new_branch_a + R2) and exact
    //    new_bytes (excluding "watershed"), while still writing "watershed"
    //    locally (objects_written == 3) and never reading branch-b or b_slot_0!
    shard_rec.clear_reads();
    let exact = block_on_ready(shard_host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"watershed"),
        &EditOptions::new().with_previous_root_members(r1_members),
    ))
    .unwrap();
    assert!(exact.has_exact_diff());
    assert_eq!(exact.exact_changed_objects(), Some(2));
    let r2_node = block_on_ready(shard_host.read_dag_node(&exact.root_ref))
        .unwrap()
        .node;
    let new_ba = r2_node.child("branch-a").unwrap().cid().clone();
    let mut expected_cids = vec![new_ba.clone(), exact.root_ref.cid().clone()];
    expected_cids.sort();
    assert_eq!(exact.exact_new_cids(), Some(expected_cids.as_slice()));
    assert!(!expected_cids.contains(tree.b_slot_0.cid()));
    let expected_bytes = block_on_ready(shard_mem.object_size(&new_ba)).unwrap()
        + block_on_ready(shard_mem.object_size(exact.root_ref.cid())).unwrap();
    assert_eq!(exact.exact_new_bytes(), Some(expected_bytes));
    assert_eq!(exact.objects_written, 3);
    assert!(block_on_ready(shard_mem.contains_object(tree.b_slot_0.cid())).unwrap());
    let reads = shard_rec.recorded_reads();
    assert!(!reads.contains(tree.branch_b.cid()));
    assert!(!reads.contains(tree.b_slot_0.cid()));
}

// Regression (PRRT_kwDOWeBLuM7IsTXI): Newly introduced unavailable,
// unverifiable, or unknown-envelope subtrees fail closed before writing.
#[test]
fn edit_rejects_unavailable_or_unverifiable_newly_introduced_subtrees_before_writing() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("strict-new-subtree")),
        150,
        Arc::clone(&store),
    );
    let tree =
        publish_sample_dag_node_tree(&host, ObjectEncryption::Public, &PublishOptions::new());
    let r1 = tree.published.root_ref.clone();
    let baseline = store.usage_snapshot();
    let pins_before = block_on_ready(store.pinned_cids()).unwrap();

    // A. SetNode installing a new branch referencing an absent leaf.
    let absent_leaf_cid = Cid::from_draft_sha256(b"absent-newly-referenced-leaf");
    let branch_with_absent_leaf =
        DagNode::branch([("missing", ObjectRef::public(absent_leaf_cid.clone()))]);
    let err_leaf = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_node(["branch-a", "new-sub"], branch_with_absent_leaf),
        &EditOptions::new(),
    ))
    .unwrap_err();
    assert_eq!(
        err_leaf,
        EditError::UnavailableNewObject {
            cid: absent_leaf_cid.clone(),
        }
    );
    assert_eq!(store.usage_snapshot(), baseline);
    assert_eq!(block_on_ready(store.pinned_cids()).unwrap(), pins_before);

    // B. SetNode installing a new branch referencing an unavailable interior
    //    object.
    let absent_interior_cid = Cid::from_draft_sha256(b"absent-newly-referenced-interior");
    let branch_with_absent_interior =
        DagNode::branch([("sub", ObjectRef::public(absent_interior_cid.clone()))]);
    let err_interior = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_node(["branch-a", "new-sub"], branch_with_absent_interior),
        &EditOptions::new(),
    ))
    .unwrap_err();
    assert_eq!(
        err_interior,
        EditError::UnavailableNewObject {
            cid: absent_interior_cid,
        }
    );
    assert_eq!(store.usage_snapshot(), baseline);
    assert_eq!(block_on_ready(store.pinned_cids()).unwrap(), pins_before);

    // C. SetNode referencing a locally stored interior object whose own child
    //    leaf is absent (partial newly introduced subtree).
    let (enc_partial_interior, partial_interior_ref) = host
        .encode_dag_node(
            &DagNode::branch([("dangling", ObjectRef::public(absent_leaf_cid.clone()))]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(store.put_object(
        enc_partial_interior.cid(),
        Arc::from(enc_partial_interior.raw_bytes()),
    ))
    .unwrap();
    block_on_ready(store.flush()).unwrap();
    let baseline_with_partial = store.usage_snapshot();

    let err_deep = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_node(
            ["branch-a", "new-sub"],
            DagNode::branch([("inner", partial_interior_ref)]),
        ),
        &EditOptions::new(),
    ))
    .unwrap_err();
    assert_eq!(
        err_deep,
        EditError::UnavailableNewObject {
            cid: absent_leaf_cid,
        }
    );
    assert_eq!(store.usage_snapshot(), baseline_with_partial);
    assert_eq!(block_on_ready(store.pinned_cids()).unwrap(), pins_before);

    // D. SetNode referencing a newly introduced object with an unfamiliar
    //    envelope version -> fails closed before writing/pinning.
    let mut future_raw = vec![0x82, 0x00];
    future_raw.extend_from_slice(b"future-new-child");
    let future_cid = Cid::from_draft_sha256(&future_raw);
    block_on_ready(store.put_object(&future_cid, Arc::from(future_raw))).unwrap();
    block_on_ready(store.flush()).unwrap();
    let baseline_with_future = store.usage_snapshot();

    let err_future = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_node(
            ["branch-a", "new-sub"],
            DagNode::branch([("future", ObjectRef::public(future_cid))]),
        ),
        &EditOptions::new(),
    ))
    .unwrap_err();
    assert_eq!(
        err_future,
        EditError::Object(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(0x82),
        })
    );
    assert_eq!(store.usage_snapshot(), baseline_with_future);
    assert_eq!(block_on_ready(store.pinned_cids()).unwrap(), pins_before);

    // E. SetNode referencing an unverifiable newly introduced CID -> fails
    //    closed before writing/pinning.
    let unverifiable_cid = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x7F),
        &[0xBB; 32],
    )
    .unwrap();
    let err_unv = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_node(
            ["branch-a", "new-sub"],
            DagNode::branch([("unv", ObjectRef::public(unverifiable_cid))]),
        ),
        &EditOptions::new(),
    ))
    .unwrap_err();
    assert!(matches!(
        err_unv,
        EditError::Object(ObjectError::UnsupportedHashAlgorithm { .. })
    ));
    assert_eq!(store.usage_snapshot(), baseline_with_future);
    assert_eq!(block_on_ready(store.pinned_cids()).unwrap(), pins_before);
}

// Regression (PRRT_kwDOWeBLuM7Iszpg): Pending-object fallback discovery
// stays scoped to ReplaceRef roots and never reads unrelated subtrees.
#[test]
fn pending_object_fallback_never_reads_unrelated_unchanged_subtrees() {
    let net = TestNet::new();
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let origin_host = net.host(
        HostConfig::new(PeerId::new("fallback-scope-origin")),
        160,
        Arc::clone(&origin_store),
    );

    // Build R1 -> { A -> a_leaf, B -> { b_keep, X }, C -> { c_leaf } }.
    let (enc_a_leaf, ref_a_leaf) = origin_host
        .encode_dag_node(
            &DagNode::leaf(b"a-initial"),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_branch_a, ref_branch_a) = origin_host
        .encode_dag_node(
            &DagNode::branch([("slot", ref_a_leaf)]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    let (enc_b_keep, ref_b_keep) = origin_host
        .encode_dag_node(
            &DagNode::leaf(b"b-retained-sibling"),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_x, ref_x) = origin_host
        .encode_dag_node(
            &DagNode::leaf(b"x-missing-descendant"),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_branch_b, ref_branch_b) = origin_host
        .encode_dag_node(
            &DagNode::branch([("keep", ref_b_keep), ("x", ref_x)]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    let (enc_c_leaf, ref_c_leaf) = origin_host
        .encode_dag_node(
            &DagNode::leaf(b"c-unrelated-leaf"),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_branch_c, ref_branch_c) = origin_host
        .encode_dag_node(
            &DagNode::branch([("leaf", ref_c_leaf)]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    let (enc_r1, ref_r1) = origin_host
        .encode_dag_node(
            &DagNode::branch([
                ("a", ref_branch_a.clone()),
                ("b", ref_branch_b.clone()),
                ("c", ref_branch_c.clone()),
            ]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    let all_r1_members: BTreeSet<Cid> = [
        enc_r1.cid(),
        enc_branch_a.cid(),
        enc_a_leaf.cid(),
        enc_branch_b.cid(),
        enc_b_keep.cid(),
        enc_x.cid(),
        enc_branch_c.cid(),
        enc_c_leaf.cid(),
    ]
    .into_iter()
    .cloned()
    .collect();

    // Cold host holds R1, A, a_leaf, B, b_keep, C, c_leaf (unindexed),
    // missing ONLY X beneath B. Inject I/O failures on reading C or c_leaf to
    // prove unrelated subtrees are never touched even if unreadable.
    let cold_mem = Arc::new(MemoryLocalStore::unlimited());
    for obj in [
        &enc_r1,
        &enc_branch_a,
        &enc_a_leaf,
        &enc_branch_b,
        &enc_b_keep,
        &enc_branch_c,
        &enc_c_leaf,
    ] {
        block_on_ready(cold_mem.put_object(obj.cid(), Arc::from(obj.raw_bytes()))).unwrap();
    }
    block_on_ready(cold_mem.flush()).unwrap();

    let cold_rec = Arc::new(RecordingLocalStore::new(Arc::clone(&cold_mem)));
    cold_rec.fail_reads_for([enc_branch_c.cid().clone(), enc_c_leaf.cid().clone()]);
    let cold_host = net.host(
        HostConfig::new(PeerId::new("fallback-scope-cold")),
        161,
        Arc::clone(&cold_rec),
    );

    // A. Clean mixed batch: change A and supply ONLY missing descendant X
    //    beneath unindexed B. Verify X is persisted and R2 is CompleteCopy
    //    without reading C, c_leaf, or even B's retained sibling b_keep.
    cold_rec.clear_reads();
    let outcome = block_on_ready(cold_host.edit_dag_nodes(
        &ref_r1,
        vec![
            DagNodeEdit::set_leaf(["a", "slot"], b"a-updated"),
            DagNodeEdit::replace_ref(["b"], ref_branch_b.clone(), vec![enc_x.clone()]),
        ],
        &EditOptions::new().with_previous_root_members(all_r1_members.clone()),
    ))
    .unwrap();

    assert_eq!(outcome.exact_changed_objects(), Some(3));
    assert_eq!(outcome.objects_written, 4); // new_a_leaf + new_branch_a + R2 + X
    assert!(block_on_ready(cold_mem.contains_object(enc_x.cid())).unwrap());
    assert_eq!(
        check_completeness(&cold_mem, outcome.root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );

    let reads = cold_rec.recorded_reads();
    assert!(reads.contains(enc_r1.cid()));
    assert!(reads.contains(enc_branch_a.cid()));
    assert!(reads.contains(enc_branch_b.cid()));
    assert!(!reads.contains(enc_b_keep.cid()));
    assert!(!reads.contains(enc_branch_c.cid()));
    assert!(!reads.contains(enc_c_leaf.cid()));

    // B. Fresh cold host with an unreachable extraneous object included in
    //    ReplaceRef(["b"]): X is persisted, extraneous is dropped, and C /
    //    c_leaf are still never read (despite injected I/O errors on C).
    let cold_mem_b = Arc::new(MemoryLocalStore::unlimited());
    for obj in [
        &enc_r1,
        &enc_branch_a,
        &enc_a_leaf,
        &enc_branch_b,
        &enc_b_keep,
        &enc_branch_c,
        &enc_c_leaf,
    ] {
        block_on_ready(cold_mem_b.put_object(obj.cid(), Arc::from(obj.raw_bytes()))).unwrap();
    }
    block_on_ready(cold_mem_b.flush()).unwrap();
    let cold_rec_b = Arc::new(RecordingLocalStore::new(Arc::clone(&cold_mem_b)));
    cold_rec_b.fail_reads_for([enc_branch_c.cid().clone(), enc_c_leaf.cid().clone()]);
    let cold_host_b = net.host(
        HostConfig::new(PeerId::new("fallback-scope-cold-b")),
        162,
        Arc::clone(&cold_rec_b),
    );
    let (enc_extraneous, _ref_extraneous) = origin_host
        .encode_dag_node(
            &DagNode::leaf(b"unreachable-extraneous"),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();

    cold_rec_b.clear_reads();
    let outcome_b = block_on_ready(cold_host_b.edit_dag_nodes(
        &ref_r1,
        vec![
            DagNodeEdit::set_leaf(["a", "slot"], b"a-updated-b"),
            DagNodeEdit::replace_ref(
                ["b"],
                ref_branch_b,
                vec![enc_x.clone(), enc_extraneous.clone()],
            ),
        ],
        &EditOptions::new().with_previous_root_members(all_r1_members),
    ))
    .unwrap();
    assert_eq!(outcome_b.exact_changed_objects(), Some(3));
    assert_eq!(outcome_b.objects_written, 4);
    assert!(block_on_ready(cold_mem_b.contains_object(enc_x.cid())).unwrap());
    assert!(!block_on_ready(cold_mem_b.contains_object(enc_extraneous.cid())).unwrap());
    let reads_b = cold_rec_b.recorded_reads();
    assert!(!reads_b.contains(enc_branch_c.cid()));
    assert!(!reads_b.contains(enc_c_leaf.cid()));
}

// Regression (PRRT_kwDOWeBLuM7Iszpk): Transaction-local staged remote
// bytes are shared by keyed no-op checks and ReplaceRef verification.
#[test]
fn remote_staged_bytes_shared_by_keyed_noop_checks_and_replace_ref_verification() {
    let net = TestNet::new();
    let origin_id = PeerId::new("staged-keyed-origin");
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let origin_host = net.register_host(
        HostConfig::new(origin_id.clone()),
        170,
        Arc::clone(&origin_store),
    );

    // Publish a keyed tree where ordered keys "a" and "b" reference the SAME
    // keyed leaf L, and "c" references a distinct keyed leaf M.
    let (enc_shared, ref_shared) = origin_host
        .encode_dag_node(
            &DagNode::leaf(b"shared-keyed-leaf"),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    let (enc_other, ref_other) = origin_host
        .encode_dag_node(
            &DagNode::leaf(b"other-keyed-leaf"),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    let (enc_r1, ref_r1) = origin_host
        .encode_dag_node(
            &DagNode::branch([
                ("a", ref_shared.clone()),
                ("b", ref_shared.clone()),
                ("c", ref_other.clone()),
            ]),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    block_on_ready(origin_host.write_objects(
        vec![enc_shared.clone(), enc_other.clone(), enc_r1.clone()],
        &[ref_r1.cid().clone()],
    ))
    .unwrap();
    let r1_members = origin_host.edition_members(ref_r1.cid()).unwrap();

    for (idx, policy) in [
        CachePolicy::Opportunistic,
        CachePolicy::OpportunisticDurable,
        CachePolicy::Disabled,
    ]
    .into_iter()
    .enumerate()
    {
        let seed_base = 171 + (idx as u64) * 10;

        // A. Shared keyed leaf: identity UpdateLeaf on "a" fetches & stages L;
        //    identical SetLeaf on "b" must consult staged bytes, detect the
        //    logical no-op without re-encrypting, and leave LocalStore untouched.
        let noop_store = Arc::new(MemoryLocalStore::unlimited());
        let noop_editor = net.host(
            HostConfig::new(PeerId::new(format!("staged-noop-{idx}")))
                .with_known_peers([origin_id.clone()])
                .with_cache_policy(policy),
            seed_base,
            Arc::clone(&noop_store),
        );
        let usage_before = noop_store.usage_snapshot();

        let err = block_on_ready(noop_editor.edit_dag_nodes(
            &ref_r1,
            vec![
                DagNodeEdit::update_leaf(["a"], |b| b.to_vec()),
                DagNodeEdit::set_leaf(["b"], b"shared-keyed-leaf"),
            ],
            &EditOptions::new().with_allow_remote_fetch(true),
        ))
        .unwrap_err();
        assert!(
            err.is_no_op(),
            "expected NoOpEdit for policy {policy:?}, got {err:?}"
        );
        assert_eq!(noop_store.usage_snapshot(), usage_before);
        assert!(block_on_ready(noop_store.pinned_cids()).unwrap().is_empty());
        for cid in [ref_r1.cid(), ref_shared.cid(), ref_other.cid()] {
            assert!(!block_on_ready(noop_store.contains_object(cid)).unwrap());
        }

        // B. ReplaceRef verification uses transaction-staged remote bytes when
        //    the remote fetch happens earlier ("a" -> "c") OR later ("a" <- "c").
        let fwd_store = Arc::new(MemoryLocalStore::unlimited());
        let fwd_editor = net.host(
            HostConfig::new(PeerId::new(format!("staged-rep-fwd-{idx}")))
                .with_known_peers([origin_id.clone()])
                .with_cache_policy(policy),
            seed_base + 1,
            Arc::clone(&fwd_store),
        );
        let fwd = block_on_ready(
            fwd_editor.edit_dag_nodes(
                &ref_r1,
                vec![
                    DagNodeEdit::update_leaf(["a"], |b| b.to_vec()),
                    DagNodeEdit::replace_ref(["c"], ref_shared.clone(), vec![]),
                ],
                &EditOptions::new()
                    .with_allow_remote_fetch(true)
                    .with_previous_root_members(r1_members.clone()),
            ),
        )
        .unwrap();
        assert_eq!(fwd.exact_changed_objects(), Some(1)); // only R2
        let fwd_r2 = block_on_ready(fwd_editor.read_dag_node(&fwd.root_ref))
            .unwrap()
            .node;
        assert_eq!(fwd_r2.child("c"), Some(&ref_shared));
        assert_eq!(fwd_store.usage_snapshot().volatile_bytes(), 0);
        if policy != CachePolicy::Disabled {
            assert!(block_on_ready(fwd_store.contains_object(ref_r1.cid())).unwrap());
            assert!(block_on_ready(fwd_store.contains_object(ref_shared.cid())).unwrap());
        } else {
            assert!(!block_on_ready(fwd_store.contains_object(ref_r1.cid())).unwrap());
            assert!(!block_on_ready(fwd_store.contains_object(ref_shared.cid())).unwrap());
        }

        // Reverse key order: ReplaceRef on "a" verified under write gate using
        // bytes fetched and staged by UpdateLeaf on "c".
        let rev_store = Arc::new(MemoryLocalStore::unlimited());
        let rev_editor = net.host(
            HostConfig::new(PeerId::new(format!("staged-rep-rev-{idx}")))
                .with_known_peers([origin_id.clone()])
                .with_cache_policy(policy),
            seed_base + 2,
            Arc::clone(&rev_store),
        );
        let rev = block_on_ready(
            rev_editor.edit_dag_nodes(
                &ref_r1,
                vec![
                    DagNodeEdit::replace_ref(["a"], ref_other.clone(), vec![]),
                    DagNodeEdit::update_leaf(["c"], |b| b.to_vec()),
                ],
                &EditOptions::new()
                    .with_allow_remote_fetch(true)
                    .with_previous_root_members(r1_members.clone()),
            ),
        )
        .unwrap();
        assert_eq!(rev.exact_changed_objects(), Some(1));
        let rev_r2 = block_on_ready(rev_editor.read_dag_node(&rev.root_ref))
            .unwrap()
            .node;
        assert_eq!(rev_r2.child("a"), Some(&ref_other));

        // C. Invalid key in ReplaceRef referencing a staged remote object is
        //    rejected before mutating LocalStore.
        let bad_store = Arc::new(MemoryLocalStore::unlimited());
        let bad_editor = net.host(
            HostConfig::new(PeerId::new(format!("staged-rep-bad-{idx}")))
                .with_known_peers([origin_id.clone()])
                .with_cache_policy(policy),
            seed_base + 3,
            Arc::clone(&bad_store),
        );
        let bad_usage_before = bad_store.usage_snapshot();
        let bad_ref = ObjectRef::keyed(ref_shared.cid().clone(), key_from_byte(0xEE));
        let bad_err = block_on_ready(bad_editor.edit_dag_nodes(
            &ref_r1,
            vec![
                DagNodeEdit::update_leaf(["a"], |b| b.to_vec()),
                DagNodeEdit::replace_ref(["c"], bad_ref, vec![]),
            ],
            &EditOptions::new().with_allow_remote_fetch(true),
        ))
        .unwrap_err();
        assert!(matches!(bad_err, EditError::Object(_)));
        assert_eq!(bad_store.usage_snapshot(), bad_usage_before);
        assert!(block_on_ready(bad_store.pinned_cids()).unwrap().is_empty());
    }
}

// Regression (PRRT_kwDOWeBLuM7ItGjY): Reusing transaction-staged remote
// objects does not increment ReadTelemetry::local_hits.
#[test]
fn staged_remote_object_reuse_does_not_count_as_local_store_hit() {
    let net = TestNet::new();
    let origin_id = PeerId::new("staged-telemetry-origin");
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let origin_host = net.register_host(
        HostConfig::new(origin_id.clone()),
        180,
        Arc::clone(&origin_store),
    );

    // Tree A: distinct ancestor branches pointing at the same shared leaf.
    // R1 -> branch-a -> x -> shared_leaf
    //    -> branch-b -> y -> shared_leaf
    let (enc_shared_leaf, ref_shared_leaf) = origin_host
        .encode_dag_node(
            &DagNode::leaf(b"shared-remote-leaf"),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_branch_a, ref_branch_a) = origin_host
        .encode_dag_node(
            &DagNode::branch([("x", ref_shared_leaf.clone())]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_branch_b, ref_branch_b) = origin_host
        .encode_dag_node(
            &DagNode::branch([("y", ref_shared_leaf.clone())]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_r1, ref_r1) = origin_host
        .encode_dag_node(
            &DagNode::branch([
                ("branch-a", ref_branch_a.clone()),
                ("branch-b", ref_branch_b.clone()),
            ]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(origin_host.write_objects(
        vec![
            enc_shared_leaf.clone(),
            enc_branch_a.clone(),
            enc_branch_b.clone(),
            enc_r1.clone(),
        ],
        &[ref_r1.cid().clone()],
    ))
    .unwrap();

    // Empty editor store with CachePolicy::Disabled: two UpdateLeaf transforms
    // targeting aliases of the same remotely fetched leaf must report zero
    // LocalStore hits, one remote fetch for the shared leaf plus its three
    // ancestor fetches, and no redundant peer requests.
    let editor_store = Arc::new(MemoryLocalStore::unlimited());
    let editor = net.host(
        HostConfig::new(PeerId::new("staged-telemetry-editor"))
            .with_known_peers([origin_id.clone()])
            .with_cache_policy(CachePolicy::Disabled),
        181,
        Arc::clone(&editor_store),
    );

    let calls_before = net.total_peer_calls();
    let outcome = block_on_ready(editor.edit_dag_nodes(
        &ref_r1,
        vec![
            DagNodeEdit::update_leaf(["branch-a", "x"], |bytes| {
                let mut out = bytes.to_vec();
                out.extend_from_slice(b"-alpha");
                out
            }),
            DagNodeEdit::update_leaf(["branch-b", "y"], |bytes| {
                let mut out = bytes.to_vec();
                out.extend_from_slice(b"-beta");
                out
            }),
        ],
        &EditOptions::new().with_allow_remote_fetch(true),
    ))
    .unwrap();

    let expected_bytes = (enc_r1.raw_bytes().len()
        + enc_branch_a.raw_bytes().len()
        + enc_branch_b.raw_bytes().len()
        + enc_shared_leaf.raw_bytes().len()) as u64;
    assert_eq!(outcome.read_telemetry.local_hits, 0);
    assert_eq!(outcome.read_telemetry.remote_fetches, 4);
    assert_eq!(outcome.read_telemetry.corrupt_rejections, 0);
    assert_eq!(outcome.read_telemetry.bytes_fetched, expected_bytes);
    assert_eq!(net.total_peer_calls() - calls_before, 4);

    // CachePolicy::Disabled kept all fetched remote objects out of LocalStore,
    // while the newly rewritten paths were persisted locally.
    for cid in [
        ref_r1.cid(),
        ref_branch_a.cid(),
        ref_branch_b.cid(),
        ref_shared_leaf.cid(),
    ] {
        assert!(!block_on_ready(editor_store.contains_object(cid)).unwrap());
    }
    let r2_node = block_on_ready(editor.read_dag_node(&outcome.root_ref))
        .unwrap()
        .node;
    let new_ba = block_on_ready(editor.read_dag_node(r2_node.child("branch-a").unwrap()))
        .unwrap()
        .node;
    let new_bb = block_on_ready(editor.read_dag_node(r2_node.child("branch-b").unwrap()))
        .unwrap()
        .node;
    let read_alpha = block_on_ready(editor.read_dag_node(new_ba.child("x").unwrap()))
        .unwrap()
        .node;
    let read_beta = block_on_ready(editor.read_dag_node(new_bb.child("y").unwrap()))
        .unwrap()
        .node;
    assert_eq!(
        read_alpha.as_leaf(),
        Some(b"shared-remote-leaf-alpha".as_slice())
    );
    assert_eq!(
        read_beta.as_leaf(),
        Some(b"shared-remote-leaf-beta".as_slice())
    );

    // Tree B: shared ancestor branch AND shared leaf, exercising
    // EditRawSource::Staged in both decode_edit_ancestor and
    // apply_target_mutation under CachePolicy::Disabled.
    let (enc_shared_branch, ref_shared_branch) = origin_host
        .encode_dag_node(
            &DagNode::branch([
                ("slot-1", ref_shared_leaf.clone()),
                ("slot-2", ref_shared_leaf.clone()),
            ]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let (enc_r1_shared, ref_r1_shared) = origin_host
        .encode_dag_node(
            &DagNode::branch([
                ("alias-1", ref_shared_branch.clone()),
                ("alias-2", ref_shared_branch.clone()),
            ]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(origin_host.write_objects(
        vec![enc_shared_branch.clone(), enc_r1_shared.clone()],
        &[ref_r1_shared.cid().clone()],
    ))
    .unwrap();

    let editor_b_store = Arc::new(MemoryLocalStore::unlimited());
    let editor_b = net.host(
        HostConfig::new(PeerId::new("staged-telemetry-editor-b"))
            .with_known_peers([origin_id])
            .with_cache_policy(CachePolicy::Disabled),
        182,
        Arc::clone(&editor_b_store),
    );
    let calls_before_b = net.total_peer_calls();
    let outcome_b = block_on_ready(editor_b.edit_dag_nodes(
        &ref_r1_shared,
        vec![
            DagNodeEdit::update_leaf(["alias-1", "slot-1"], |bytes| {
                let mut out = bytes.to_vec();
                out.extend_from_slice(b"-1");
                out
            }),
            DagNodeEdit::update_leaf(["alias-2", "slot-2"], |bytes| {
                let mut out = bytes.to_vec();
                out.extend_from_slice(b"-2");
                out
            }),
        ],
        &EditOptions::new().with_allow_remote_fetch(true),
    ))
    .unwrap();

    let expected_bytes_b = (enc_r1_shared.raw_bytes().len()
        + enc_shared_branch.raw_bytes().len()
        + enc_shared_leaf.raw_bytes().len()) as u64;
    assert_eq!(outcome_b.read_telemetry.local_hits, 0);
    assert_eq!(outcome_b.read_telemetry.remote_fetches, 3);
    assert_eq!(outcome_b.read_telemetry.corrupt_rejections, 0);
    assert_eq!(outcome_b.read_telemetry.bytes_fetched, expected_bytes_b);
    assert_eq!(net.total_peer_calls() - calls_before_b, 3);
}
