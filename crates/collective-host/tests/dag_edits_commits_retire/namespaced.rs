//! Mixed DagNode citations, edits and blind retention (ADR 0016).

use std::sync::Arc;

use collective_host::{
    CachePolicy, CommitOptions, CommitParentRef, DAG_NODE_V1, DagNode, DagNodeEdit,
    DagTraversalError, DraftAccessGrantResolver, EditError, EditOptions, HistoryWalkOptions,
    HostConfig, ObjectEncryption, PublishAccessEnvelope, PublishOptions, ReadError,
    encode_dag_node_object,
};
use collective_object::{
    Cid, CodecStage, CompressionCodec, CoreFormat, FormatPolicy, ObjectBounds, ObjectError,
    ObjectRef, WriteEncryption,
};
use collective_storage::{CompletenessStatus, LocalStore, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{
    TestNet, block_on_ready, check_completeness, key_from_byte, publish_sample_dag_node_tree,
};

const NEW: CoreFormat = CoreFormat::NamespacedV1;

#[test]
fn mixed_edits_keep_original_citations_and_history_readable_offline() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let original = net.host(HostConfig::new(PeerId::new("original")), 1, store.clone());
    let tree =
        publish_sample_dag_node_tree(&original, ObjectEncryption::Public, &PublishOptions::new());
    let r1 = &tree.published.root_ref;
    let editor = net.host(
        HostConfig::new(PeerId::new("editor")).with_dag_node_format(NEW),
        2,
        store.clone(),
    );
    block_on_ready(async {
        let first = original
            .commit_edition(vec![], r1.clone(), "one", &CommitOptions::new())
            .await
            .unwrap();
        let edit = editor
            .edit_dag_node(
                r1,
                DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
                &EditOptions::new(),
            )
            .await
            .unwrap();
        assert_eq!(edit.objects_written, 3);
        let r2 = &edit.root_ref;
        let second = editor
            .commit_edition(
                vec![CommitParentRef::bare(first.commit_ref.cid().clone())],
                r2.clone(),
                "two",
                &CommitOptions::new(),
            )
            .await
            .unwrap();
        assert_eq!(second.commit.format(), CoreFormat::Legacy);
        assert!(matches!(
            original.read_dag_node(r2).await,
            Err(ReadError::Object {
                source: ObjectError::UnsupportedCodec {
                    stage: CodecStage::Serialization,
                    id: 0x82,
                    ..
                },
                ..
            })
        ));

        let mixed = editor.read_dag_node(r2).await.unwrap().node;
        assert_eq!(mixed.child("branch-b"), Some(&tree.branch_b));
        let next = editor
            .edit_dag_nodes(
                r2,
                vec![
                    DagNodeEdit::update_leaf(["branch-b", "slot-0"], |previous| {
                        assert_eq!(previous, b"watershed");
                        b"revised".to_vec()
                    }),
                    DagNodeEdit::set_node(
                        ["alias"],
                        DagNode::branch([("copy", tree.a_slot_1.clone())]),
                    ),
                ],
                &EditOptions::new(),
            )
            .await
            .unwrap();
        assert_eq!(next.objects_written, 4);
        let r3 = &next.root_ref;
        let updated = editor.read_dag_node(r3).await.unwrap().node;
        assert_eq!(updated.child("branch-a"), mixed.child("branch-a"));
        let alias = editor
            .resolve_dag_node_path(r3, &["alias", "copy"])
            .await
            .unwrap();
        assert_eq!(alias.path_cids.last(), Some(tree.a_slot_1.cid()));
        let revised = editor
            .resolve_dag_node_path(r3, &["branch-b", "slot-0"])
            .await
            .unwrap();
        assert_eq!(revised.value, DagNode::leaf(b"revised"));
        for cid in revised.path_cids {
            let read = editor
                .local_reader()
                .read_object(&ObjectRef::public(cid))
                .await
                .unwrap();
            assert_eq!(
                read.object.codec_header().serialization(),
                NEW.serialization()
            );
        }

        let history = editor
            .local_reader()
            .walk_commit_history(&second.commit_ref, &HistoryWalkOptions::new())
            .await
            .unwrap();
        assert_eq!(
            history.visited_cids(),
            [second.commit_ref.into_cid(), first.commit_ref.into_cid()]
        );
        let cited = history.entries[1].commit.data_root();
        assert_eq!(cited, r1);
        let old = editor
            .resolve_dag_node_path(cited, &["branch-a", "slot-0"])
            .await
            .unwrap();
        assert_eq!(old.value, DagNode::leaf(b"1890"));
        assert_eq!(old.path_cids.last(), Some(tree.a_slot_0.cid()));
        let saved = history.entries[0].commit.data_root();
        assert_eq!(saved, r2);
        assert_eq!(
            editor
                .resolve_dag_node_path(saved, &["branch-a", "slot-0"])
                .await
                .unwrap()
                .value,
            DagNode::leaf(b"1891")
        );
        let unchanged = editor
            .resolve_dag_node_path(saved, &["branch-b", "slot-0"])
            .await
            .unwrap();
        assert_eq!(unchanged.value, DagNode::leaf(b"watershed"));
        assert_eq!(unchanged.path_cids.last(), Some(tree.b_slot_0.cid()));
        for (cid, object) in tree.objects_by_cid {
            assert_eq!(
                store.get_durable_object(&cid).unwrap().as_ref(),
                object.raw_bytes()
            );
        }
        assert_eq!(net.total_peer_calls(), 0);
    });
}

#[test]
fn a_legacy_host_retains_and_relays_a_keyed_mixed_tree_without_decoding_it() {
    let net = TestNet::new();
    let origin = PeerId::new("origin");
    let source = Arc::new(MemoryLocalStore::unlimited());
    let writer = net.register_host(
        HostConfig::new(origin.clone()).with_dag_node_format(NEW),
        3,
        source.clone(),
    );
    let old = encode_dag_node_object(
        &DagNode::leaf(b"public"),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let (leaf, child) = writer
        .encode_dag_node(
            &DagNode::leaf(b"shared"),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    let branch = DagNode::branch([
        ("a", child.clone()),
        ("b", child.clone()),
        ("old", old.public_ref()),
    ]);
    assert_eq!(
        writer.encode_dag_node(&branch, CompressionCodec::NONE, ObjectEncryption::Public),
        Err(ObjectError::KeyInPlaintext)
    );
    let (object, root) = writer
        .encode_dag_node(&branch, CompressionCodec::NONE, ObjectEncryption::Keyed)
        .unwrap();
    let holder = PeerId::new("holder");
    let replica = Arc::new(MemoryLocalStore::unlimited());
    let blind = net.register_host(
        HostConfig::new(holder.clone())
            .with_known_peers([origin])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        4,
        replica.clone(),
    );
    let reader = net.host(
        HostConfig::new(PeerId::new("reader"))
            .with_dag_node_format(NEW)
            .with_known_peers([holder]),
        5,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    block_on_ready(async {
        let recipient = key_from_byte(7);
        let published = writer
            .publish_dag(
                [old, leaf, object],
                root.clone(),
                &PublishOptions::new().with_access_envelope(
                    PublishAccessEnvelope::for_draft_recipients([recipient.clone()]),
                ),
            )
            .await
            .unwrap();
        let grant = published.access_envelope.unwrap();
        assert_eq!(grant.envelope.format(), CoreFormat::Legacy);
        let copy = blind
            .fetch_dag_subtree_bytes(&grant.cid, None)
            .await
            .unwrap();
        assert!(copy.complete);
        assert_eq!(copy.visited_cids.len(), 4);
        assert_eq!(
            check_completeness(&replica, &grant.cid),
            CompletenessStatus::CompleteCopy
        );
        for cid in copy.visited_cids {
            assert_eq!(
                replica.get_durable_object(&cid).unwrap(),
                source.get_durable_object(&cid).unwrap()
            );
        }

        let opened = reader
            .resolve_dag_node_path_via_envelope(
                &grant.cid,
                &DraftAccessGrantResolver::new(recipient),
                &["old"],
            )
            .await
            .unwrap();
        assert_eq!(opened.value, DagNode::leaf(b"public"));
        let edited = reader
            .edit_dag_nodes(
                &root,
                vec![
                    DagNodeEdit::update_leaf(["a"], |old| [old, b"!"].concat()),
                    DagNodeEdit::set_leaf(["b"], b"shared"),
                ],
                &EditOptions::new().with_allow_remote_fetch(true),
            )
            .await
            .unwrap();
        assert_eq!(edited.read_telemetry.remote_fetches, 1);
        let saved = reader.read_dag_node(&edited.root_ref).await.unwrap().node;
        assert_eq!(saved.child("b"), Some(&child));
        assert_ne!(saved.child("a").unwrap().key(), child.key());
        assert_eq!(
            reader
                .resolve_dag_node_path(&edited.root_ref, &["a"])
                .await
                .unwrap()
                .value,
            DagNode::leaf(b"shared!")
        );
        assert!(matches!(
            reader
                .edit_dag_node(
                    &edited.root_ref,
                    DagNodeEdit::set_leaf(["b"], b"shared"),
                    &EditOptions::new(),
                )
                .await,
            Err(EditError::NoOpEdit { .. })
        ));
        reader
            .publish_dag([], edited.root_ref, &PublishOptions::new())
            .await
            .unwrap();
    });
}

#[test]
fn an_unknown_child_stops_only_its_path_before_caching_or_transforming() {
    let net = TestNet::new();
    let origin = PeerId::new("origin");
    let store = Arc::new(MemoryLocalStore::unlimited());
    let writer = net.register_host(HostConfig::new(origin.clone()), 1, store.clone());
    let cache = Arc::new(MemoryLocalStore::unlimited());
    let reader = net.host(
        HostConfig::new(PeerId::new("reader"))
            .with_known_peers([origin])
            .with_dag_node_format(NEW),
        2,
        cache.clone(),
    );
    let raw = include_bytes!(
        "../../../../spec/vectors/draft-namespaced-dag-node-v0/malformed/unknown-version.bin"
    );
    let future = ObjectRef::public(Cid::from_draft_sha256(raw));
    let (object, root) = writer
        .encode_dag_node(
            &DagNode::branch([("future", future.clone())]),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    block_on_ready(async {
        store
            .put_object(future.cid(), Arc::from(raw.as_slice()))
            .await
            .unwrap();
        writer.write_objects([object], &[]).await.unwrap();
        let path = reader.resolve_dag_node_path(&root, &["future"]).await;
        let Err(DagTraversalError::Read { depth: 1, source }) = path else {
            panic!("expected a read failure at the child");
        };
        let edit = reader
            .edit_dag_node(
                &root,
                DagNodeEdit::update_leaf(["future"], |_| panic!("unsupported body")),
                &EditOptions::new().with_allow_remote_fetch(true),
            )
            .await;
        let Err(EditError::Read {
            depth: 1,
            source: edit_source,
        }) = edit
        else {
            panic!("expected an edit failure at the child");
        };
        for failure in [source, edit_source] {
            assert!(matches!(
                failure,
                ReadError::Object { source: ObjectError::UnsupportedSchema(schema), .. }
                    if schema.cid == *future.cid() && schema.schema_version == 128
            ));
        }
        assert!(!cache.contains_object(future.cid()).await.unwrap());

        let (leaf, child) = reader
            .encode_dag_node(
                &DagNode::leaf(b"known"),
                CompressionCodec::NONE,
                ObjectEncryption::Public,
            )
            .unwrap();
        let edit = reader
            .edit_dag_node(
                &root,
                DagNodeEdit::replace_ref(["known"], child.clone(), vec![leaf]),
                &EditOptions::new(),
            )
            .await
            .unwrap();
        let saved = reader.read_dag_node(&edit.root_ref).await.unwrap().node;
        assert_eq!(saved.child("future"), Some(&future));
        assert_eq!(saved.child("known"), Some(&child));
        assert!(!cache.contains_object(future.cid()).await.unwrap());
    });
}

#[test]
fn keyed_replacement_does_not_reuse_identical_bytes_in_a_different_serialization() {
    let net = TestNet::new();
    let host = net.host(
        HostConfig::new(PeerId::new("editor")).with_dag_node_format(NEW),
        1,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let mut payload = Vec::new();
    DAG_NODE_V1.encode_prefix(&mut payload).unwrap();
    payload.extend_from_slice(&[0, 0]);
    block_on_ready(async {
        // The opaque writer still labels this payload as the original layout.
        let old = host
            .write_object(
                &[],
                &payload,
                CompressionCodec::NONE,
                ObjectEncryption::Keyed,
                true,
            )
            .await
            .unwrap();
        let edited = host
            .edit_dag_node(
                &old.object_ref,
                DagNodeEdit::set_leaf(std::iter::empty::<&str>(), b""),
                &EditOptions::new(),
            )
            .await
            .unwrap();
        let saved = host.read_object(&edited.root_ref).await.unwrap().object;
        assert_eq!(saved.codec_header().serialization(), NEW.serialization());
        assert_eq!(saved.entity_bytes(), payload);
    });
}
