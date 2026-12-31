//! Object writes, DAG publication, and reader and blind subtree traversal.

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use collective_host::{
    AccessGrantBuilder, CachePolicy, DagPathStep, DagTraversalError, DraftAccessGrantBuilder,
    DraftAccessGrantResolver, HostConfig, ObjectEncryption, PublishAccessEnvelope, PublishError,
    PublishOptions, ReadError, StepError,
};
use collective_object::{
    AccessSlot, Cid, Commit, CommitBounds, CompressionCodec, FormatPolicy, HistoryIndex,
    ObjectBounds, ObjectError, ObjectKey, ObjectRef, WriteEncryption, canonical_links_from_refs,
    decode_object, encode_object,
};
use collective_runtime::CryptoRng;
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{
    ControllableStore, TestNet, TestNode, block_on_ready, decode_test_node, encode_leaf_object,
    encode_test_node_payload,
};

#[test]
fn a_durable_reader_policy_does_not_enable_host_authoring_or_batch_publication() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let policy = FormatPolicy::DurableOnly;
    let host = net.host(
        HostConfig::new(PeerId::from_static(b"reader")).with_policy(policy),
        140,
        Arc::clone(&store),
    );
    let raw = include_bytes!("../../../../spec/vectors/public-object-v1/valid/leaf.bin");
    let cid = Cid::from_text(include_str!(
        "../../../../spec/vectors/public-object-v1/valid/leaf-cid-text.bin"
    ))
    .unwrap();
    let decoded = decode_object(&cid, raw, None, &ObjectBounds::PUBLIC_V1, policy).unwrap();
    let entity = decoded.entity_bytes();
    let leaf = encode_object(
        &[],
        entity,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::PUBLIC_V1,
        policy,
    )
    .unwrap();
    let commit =
        Commit::genesis(leaf.public_ref(), None, "", None, &CommitBounds::PUBLIC_V1).unwrap();
    let index =
        HistoryIndex::rolling_window(vec![leaf.cid().clone()], &CommitBounds::PUBLIC_V1).unwrap();
    assert!(
        host.encode_object(
            &[],
            entity,
            CompressionCodec::NONE,
            ObjectEncryption::Public
        )
        .is_err()
    );
    assert!(
        host.encode_commit(&commit, CompressionCodec::NONE, ObjectEncryption::Public)
            .is_err()
    );
    assert!(
        host.encode_history_index(&index, CompressionCodec::NONE)
            .is_err()
    );
    assert!(matches!(
        block_on_ready(host.write_objects([leaf], &[])),
        Err(PublishError::Object(
            ObjectError::UnsupportedCidVersion { .. }
        ))
    ));
    assert_eq!(
        block_on_ready(store.storage_usage()).unwrap().live_bytes(),
        0
    );
}

#[test]
fn write_object_write_objects_and_publish_dag_enforce_bounds_policy_and_envelope_rules() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::from_static(b"writer")),
        140,
        Arc::clone(&store),
    );

    // 1. write_object stores, optionally pins, and flushes public and keyed objects.
    let pub_written = block_on_ready(host.write_object(
        &[],
        b"generic-public-payload",
        CompressionCodec::NONE,
        ObjectEncryption::Public,
        true,
    ))
    .unwrap();
    assert!(pub_written.object_ref.is_public());
    assert!(block_on_ready(store.is_pinned(pub_written.object_ref.cid())).unwrap());
    assert!(
        !block_on_ready(store.storage_usage())
            .unwrap()
            .has_unflushed_changes
    );

    let keyed_written = block_on_ready(host.write_object(
        &[],
        b"generic-keyed-payload",
        CompressionCodec::DRAFT_V1,
        ObjectEncryption::Keyed,
        false,
    ))
    .unwrap();
    assert!(keyed_written.object_ref.is_keyed());
    assert!(!block_on_ready(store.is_pinned(keyed_written.object_ref.cid())).unwrap());
    let decoded_keyed = block_on_ready(host.read_object(&keyed_written.object_ref)).unwrap();
    assert_eq!(decoded_keyed.entity_bytes(), b"generic-keyed-payload");

    // 2. write_objects deduplicates objects and pins and validates host bounds/policy.
    let leaf_a = encode_leaf_object(b"batch-a");
    let leaf_b = encode_leaf_object(b"batch-b");
    let batch = block_on_ready(host.write_objects(
        vec![leaf_a.clone(), leaf_a.clone(), leaf_b.clone()],
        &[leaf_b.cid().clone(), leaf_b.cid().clone()],
    ))
    .unwrap();
    assert_eq!(batch.objects_written, 2);
    assert_eq!(
        batch.bytes_written,
        (leaf_a.raw_bytes().len() + leaf_b.raw_bytes().len()) as u64
    );
    assert!(block_on_ready(store.is_pinned(leaf_b.cid())).unwrap());
    assert!(!block_on_ready(store.is_pinned(leaf_a.cid())).unwrap());

    // 3. Tight-bounds host rejects oversized pre-encoded objects before touching LocalStore.
    let tight_store = Arc::new(MemoryLocalStore::unlimited());
    let tight_host = net.host(
        HostConfig::new(PeerId::from_static(b"tight-writer")).with_bounds(ObjectBounds {
            max_raw_object_bytes: 64,
            ..ObjectBounds::DRAFT_DEFAULT
        }),
        141,
        Arc::clone(&tight_store),
    );
    let oversized = encode_leaf_object(&[0xAB; 128]);
    assert!(matches!(
        block_on_ready(tight_host.write_objects(vec![oversized], &[])).unwrap_err(),
        PublishError::Object(ObjectError::RawObjectTooLarge { .. })
    ));
    assert_eq!(
        block_on_ready(tight_store.storage_usage())
            .unwrap()
            .live_bytes(),
        0
    );

    // 4. publish_dag rejects AccessEnvelope for a non-keyed root_ref without touching LocalStore.
    let env_spec = PublishAccessEnvelope::for_draft_recipients([ObjectKey::from_array([0x55; 32])]);
    let pub_leaf = encode_leaf_object(b"public-root");
    let err = block_on_ready(tight_host.publish_dag(
        vec![pub_leaf.clone()],
        pub_leaf.public_ref(),
        &PublishOptions::new().with_access_envelope(env_spec),
    ))
    .unwrap_err();
    assert!(matches!(
        err,
        PublishError::Object(ObjectError::MalformedEncoding { .. })
    ));
    assert_eq!(
        block_on_ready(tight_store.storage_usage())
            .unwrap()
            .live_bytes(),
        0
    );

    // 5. publish_dag rejects an unverifiable root_ref even with an empty batch.
    let unknown_root_cid = Cid::from_parts(
        collective_object::CidVersion::DRAFT_V1,
        collective_object::HashAlgorithm::from_u8(0x99),
        &[0xCD; 32],
    )
    .unwrap();
    assert!(matches!(
        block_on_ready(host.publish_dag(
            Vec::new(),
            ObjectRef::public(unknown_root_cid),
            &PublishOptions::new(),
        ))
        .unwrap_err(),
        PublishError::Object(ObjectError::UnsupportedHashAlgorithm { .. })
    ));
}

#[test]
fn traverse_dag_subtree_and_blind_fetch_dag_subtree_bytes_handle_diamonds_shards_and_cycles() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak-diamond");
    let oak_store = Arc::new(MemoryLocalStore::unlimited());
    let oak = net.register_host(HostConfig::new(oak_id.clone()), 150, Arc::clone(&oak_store));

    // Build an encrypted diamond DAG:
    //   root -> [left, right]
    //   left -> [shared]
    //   right -> [shared]
    let (enc_shared, shared_ref) = oak
        .encode_object(
            &[],
            &encode_test_node_payload(&TestNode::Leaf(b"diamond-shared-leaf".to_vec())),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();

    let mut left_children = BTreeMap::new();
    left_children.insert("only".to_owned(), shared_ref.clone());
    let (enc_left, left_ref) = oak
        .encode_object(
            &canonical_links_from_refs(left_children.values()),
            &encode_test_node_payload(&TestNode::Branch(left_children)),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();

    let mut right_children = BTreeMap::new();
    right_children.insert("alias".to_owned(), shared_ref.clone());
    let (enc_right, right_ref) = oak
        .encode_object(
            &canonical_links_from_refs(right_children.values()),
            &encode_test_node_payload(&TestNode::Branch(right_children)),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();

    let mut root_children = BTreeMap::new();
    root_children.insert("left".to_owned(), left_ref.clone());
    root_children.insert("right".to_owned(), right_ref.clone());
    let (enc_root, root_ref) = oak
        .encode_object(
            &canonical_links_from_refs(root_children.values()),
            &encode_test_node_payload(&TestNode::Branch(root_children)),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();

    let reader_key = ObjectKey::from_array([0x33; 32]);
    let published = block_on_ready(oak.publish_dag(
        vec![enc_shared, enc_left, enc_right, enc_root],
        root_ref.clone(),
        &PublishOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            reader_key.clone(),
        ])),
    ))
    .unwrap();
    let env_cid = published.access_envelope.as_ref().unwrap().cid.clone();

    // 1. Reader subtree traversal via AccessEnvelope deduplicates the shared diamond leaf.
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine-reader")).with_known_peers([oak_id.clone()]),
        151,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let mut collected_leaves: Vec<Vec<u8>> = Vec::new();
    let subtree = block_on_ready(pine.traverse_dag_subtree_via_envelope(
        &env_cid,
        &DraftAccessGrantResolver::new(reader_key),
        |_depth, _obj_ref, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(bytes) => {
                    collected_leaves.push(bytes);
                    Ok(Vec::new())
                }
                TestNode::Branch(children) => Ok(children.into_values().collect()),
            }
        },
    ))
    .unwrap();
    assert_eq!(subtree.envelope_cid, Some(env_cid));
    assert_eq!(subtree.visited_cids.len(), 4);
    assert_eq!(collected_leaves, vec![b"diamond-shared-leaf".to_vec()]);
    // 1 envelope + 4 distinct DAG objects = 5 remote fetches (shared leaf fetched only once).
    assert_eq!(subtree.telemetry.remote_fetches, 5);

    // 2. Blind host fetch_dag_subtree_bytes follows visible links of encrypted DAG with ZERO keys.
    let blind_store = Arc::new(MemoryLocalStore::unlimited());
    let blind = net.host(
        HostConfig::new(PeerId::from_static(b"blind-replica"))
            .with_known_peers([oak_id.clone()])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        152,
        Arc::clone(&blind_store),
    );
    let full_blind = block_on_ready(blind.fetch_dag_subtree_bytes(root_ref.cid(), None)).unwrap();
    assert!(full_blind.complete);
    assert_eq!(full_blind.visited_cids.len(), 4);
    assert_eq!(full_blind.telemetry.remote_fetches, 4);
    assert_eq!(blind_store.durable_object_cids().len(), 4);

    // Bounded shard fetch stops at max_objects and reports complete = false.
    let shard_host = net.host(
        HostConfig::new(PeerId::from_static(b"shard-replica")).with_known_peers([oak_id.clone()]),
        153,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let shard =
        block_on_ready(shard_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(2))).unwrap();
    assert!(!shard.complete);
    assert_eq!(shard.visited_cids.len(), 2);
    assert_eq!(shard.telemetry.remote_fetches, 2);

    // Exact-count bound on a 4-object diamond DAG still reports complete = true
    // because duplicate links to the already-visited shared leaf are skipped.
    let exact_shard_host = net.host(
        HostConfig::new(PeerId::from_static(b"exact-shard-replica")).with_known_peers([oak_id]),
        154,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let exact_shard =
        block_on_ready(exact_shard_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(4))).unwrap();
    assert!(exact_shard.complete);
    assert_eq!(exact_shard.visited_cids.len(), 4);
    assert_eq!(exact_shard.telemetry.remote_fetches, 4);

    // 3. Conflicting ObjectRef for an already-visited diamond child fails with DecryptionFailed.
    let bad_key = ObjectKey::from_array([0xEE; 32]);
    let conflicting_ref = ObjectRef::keyed(shared_ref.cid().clone(), bad_key);
    let conflict_err =
        block_on_ready(pine.traverse_dag_subtree(&root_ref, |depth, _r, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => Ok(Vec::new()),
                TestNode::Branch(children) => {
                    let mut next: Vec<ObjectRef> = children.into_values().collect();
                    if depth == 1 && next[0].cid() == shared_ref.cid() {
                        // Inject a conflicting key for the already-visited diamond leaf on the second branch.
                        next.push(conflicting_ref.clone());
                    }
                    Ok(next)
                }
            }
        }))
        .unwrap_err();
    assert!(matches!(
        conflict_err,
        DagTraversalError::Read {
            depth: 2,
            source: ReadError::Object {
                source: ObjectError::DecryptionFailed,
                ..
            },
        }
    ));

    // 4. Cycle in resolve_dag_path callback is rejected cleanly without infinite recursion.
    let cycle_err = block_on_ready(pine.resolve_dag_path(
        &root_ref,
        |_depth, obj_ref, _decoded| {
            Ok::<DagPathStep<()>, StepError<()>>(DagPathStep::Next(obj_ref.clone()))
        },
    ))
    .unwrap_err();
    assert!(matches!(
        cycle_err,
        DagTraversalError::Read {
            depth: 1,
            source: ReadError::Object {
                source: ObjectError::MalformedEncoding { .. },
                ..
            },
        }
    ));
}

#[derive(Debug)]
struct CountingGrantBuilder {
    calls: Arc<AtomicUsize>,
    inner: DraftAccessGrantBuilder,
}

impl AccessGrantBuilder for CountingGrantBuilder {
    fn build_slots(
        &self,
        root_ref: &ObjectRef,
        rng: &mut dyn CryptoRng,
    ) -> Result<Vec<AccessSlot>, ObjectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.build_slots(root_ref, rng)
    }
}

#[test]
fn publish_dag_validates_root_presence_reference_match_reuse_and_concurrent_rollback() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::from_static(b"root-validator")),
        160,
        Arc::clone(&store),
    );

    let grant_calls = Arc::new(AtomicUsize::new(0));
    let reader_key = ObjectKey::from_array([0x44; 32]);
    let counting_envelope = || {
        PublishAccessEnvelope::new(Arc::new(CountingGrantBuilder {
            calls: Arc::clone(&grant_calls),
            inner: DraftAccessGrantBuilder::new([reader_key.clone()]),
        }))
    };

    // 1. Missing root on empty store (both empty batch and non-empty unrelated batch)
    //    fails with UnavailableLocally without invoking grant builder or adding objects/pins.
    let missing_cid = Cid::from_draft_sha256(b"absent-root-bytes");
    let missing_public = ObjectRef::public(missing_cid.clone());
    assert_eq!(
        block_on_ready(host.publish_dag(Vec::new(), missing_public, &PublishOptions::new())),
        Err(PublishError::LocalStore(
            LocalStoreError::UnavailableLocally
        ))
    );
    let unrelated_leaf = encode_leaf_object(b"unrelated-leaf");
    let missing_keyed = ObjectRef::keyed(missing_cid.clone(), ObjectKey::from_array([0x11; 32]));
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![unrelated_leaf.clone()],
            missing_keyed,
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::LocalStore(
            LocalStoreError::UnavailableLocally
        ))
    );
    assert_eq!(grant_calls.load(Ordering::SeqCst), 0);
    assert!(store.live_object_cids().is_empty());
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());

    // 2. Mismatched references against in-batch roots leave LocalStore untouched
    //    and never build grants.
    let (plain_root, plain_ref) = host
        .encode_object(
            &[],
            b"plaintext-root-payload",
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        )
        .unwrap();
    let bogus_key = ObjectKey::from_array([0x22; 32]);
    let keyed_ref_for_plain = ObjectRef::keyed(plain_ref.cid().clone(), bogus_key.clone());
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![plain_root.clone()],
            keyed_ref_for_plain.clone(),
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::Object(ObjectError::ReferenceCodecMismatch))
    );

    let (enc_root, enc_ref) = host
        .encode_object(
            &[],
            b"encrypted-root-payload",
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    let public_ref_for_enc = ObjectRef::public(enc_ref.cid().clone());
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![enc_root.clone()],
            public_ref_for_enc.clone(),
            &PublishOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::MissingPermission))
    );

    let wrong_key_ref = ObjectRef::keyed(enc_ref.cid().clone(), ObjectKey::from_array([0x99; 32]));
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![enc_root.clone()],
            wrong_key_ref.clone(),
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::Object(ObjectError::DecryptionFailed))
    );
    assert_eq!(grant_calls.load(Ordering::SeqCst), 0);
    assert!(store.live_object_cids().is_empty());
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());

    // 3. Reusing already-stored roots: mismatched references are rejected cleanly
    //    without writing new objects or pins, while valid references succeed.
    block_on_ready(host.write_objects(vec![plain_root.clone(), enc_root.clone()], &[])).unwrap();
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());

    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![unrelated_leaf.clone()],
            keyed_ref_for_plain,
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::Object(ObjectError::ReferenceCodecMismatch))
    );
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![unrelated_leaf.clone()],
            public_ref_for_enc,
            &PublishOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::MissingPermission))
    );
    assert_eq!(
        block_on_ready(host.publish_dag(
            vec![unrelated_leaf.clone()],
            wrong_key_ref,
            &PublishOptions::new().with_access_envelope(counting_envelope()),
        )),
        Err(PublishError::Object(ObjectError::DecryptionFailed))
    );
    assert_eq!(grant_calls.load(Ordering::SeqCst), 0);
    assert!(!block_on_ready(store.contains_object(unrelated_leaf.cid())).unwrap());
    assert!(block_on_ready(store.pinned_cids()).unwrap().is_empty());

    // Valid reuse of existing plaintext root pins and flushes it cleanly.
    let reused_plain = block_on_ready(host.publish_dag(
        Vec::new(),
        plain_ref.clone(),
        &PublishOptions::new().with_pin_roots(true),
    ))
    .unwrap();
    assert_eq!(reused_plain.root_ref, plain_ref);
    assert_eq!(reused_plain.objects_written, 0);
    assert!(block_on_ready(store.is_pinned(plain_ref.cid())).unwrap());
    assert_eq!(
        block_on_ready(host.read_object(&reused_plain.root_ref))
            .unwrap()
            .entity_bytes(),
        b"plaintext-root-payload"
    );

    // Valid reuse of existing encrypted root wraps it in a new AccessEnvelope and reads back.
    let reused_enc = block_on_ready(host.publish_dag(
        Vec::new(),
        enc_ref.clone(),
        &PublishOptions::new().with_access_envelope(counting_envelope()),
    ))
    .unwrap();
    assert_eq!(grant_calls.load(Ordering::SeqCst), 1);
    assert_eq!(reused_enc.objects_written, 1);
    let env_cid = reused_enc.access_envelope.as_ref().unwrap().cid.clone();
    assert!(block_on_ready(store.is_pinned(enc_ref.cid())).unwrap());
    assert!(block_on_ready(store.is_pinned(&env_cid)).unwrap());
    let read_via_env = block_on_ready(
        host.read_object_via_envelope(&env_cid, &DraftAccessGrantResolver::new(reader_key.clone())),
    )
    .unwrap();
    assert_eq!(read_via_env.entity_bytes(), b"encrypted-root-payload");

    // 4. Existing-root lookup coordinates with the write gate so a concurrent
    //    failing publish rollback cannot let a reuse publish observe an uncommitted root.
    let mem_race = Arc::new(MemoryLocalStore::unlimited());
    let ctrl_race = Arc::new(ControllableStore::new(Arc::clone(&mem_race)));
    let race_host = net.host(
        HostConfig::new(PeerId::from_static(b"race-validator")),
        161,
        Arc::clone(&ctrl_race) as Arc<dyn LocalStore>,
    );

    let (race_root, race_root_ref) = race_host
        .encode_object(
            &[],
            b"race-encrypted-root",
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    let extra_obj = encode_leaf_object(b"race-extra-sibling");

    // Publish A writes race_root first, then stalls on extra_obj and fails/rolls back.
    let gate_extra = ctrl_race.gate_put(extra_obj.cid().clone());
    let opts_a = PublishOptions::new();
    let opts_b = PublishOptions::new().with_access_envelope(counting_envelope());
    let mut pub_a = pin!(race_host.publish_dag(
        vec![race_root.clone(), extra_obj],
        race_root_ref.clone(),
        &opts_a,
    ));
    let mut pub_b = pin!(race_host.publish_dag(Vec::new(), race_root_ref.clone(), &opts_b));

    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);
    assert!(matches!(pub_a.as_mut().poll(&mut cx), Poll::Pending));
    assert!(gate_extra.is_entered());
    assert!(block_on_ready(mem_race.contains_object(race_root.cid())).unwrap());

    // Publish B must wait on storage_write_gate rather than reading A's uncommitted root.
    assert!(matches!(pub_b.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(grant_calls.load(Ordering::SeqCst), 1);

    // Fail A: A rolls back race_root and releases the write gate; B then sees UnavailableLocally.
    gate_extra.release_err(LocalStoreError::Io("injected failure on A".into()));
    assert!(matches!(
        pub_a.as_mut().poll(&mut cx),
        Poll::Ready(Err(PublishError::LocalStore(LocalStoreError::Io(_))))
    ));
    assert_eq!(
        pub_b.as_mut().poll(&mut cx),
        Poll::Ready(Err(PublishError::LocalStore(
            LocalStoreError::UnavailableLocally
        )))
    );
    assert_eq!(grant_calls.load(Ordering::SeqCst), 1);
    assert!(mem_race.live_object_cids().is_empty());
    assert!(block_on_ready(mem_race.pinned_cids()).unwrap().is_empty());
}

#[test]
fn wide_shared_child_dag_deduplicates_pending_work_and_detects_conflicting_keyed_refs() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak-wide");
    let oak_store = Arc::new(MemoryLocalStore::unlimited());
    let oak = net.register_host(HostConfig::new(oak_id.clone()), 170, Arc::clone(&oak_store));

    // Build a wide shared-child encrypted DAG:
    //   1 root -> 64 distinct parents, each referencing the same 64 distinct leaves
    //   (129 distinct objects total, 4,096 shared-child edges).
    const WIDTH: usize = 64;
    let mut all_objects = Vec::with_capacity(1 + 2 * WIDTH);
    let mut leaf_refs = Vec::with_capacity(WIDTH);
    for idx in 0..WIDTH {
        let payload = encode_test_node_payload(&TestNode::Leaf(
            format!("wide-shared-leaf-{idx:03}").into_bytes(),
        ));
        let (enc, obj_ref) = oak
            .encode_object(
                &[],
                &payload,
                CompressionCodec::NONE,
                ObjectEncryption::Keyed,
            )
            .unwrap();
        all_objects.push(enc);
        leaf_refs.push(obj_ref);
    }

    let mut parent_refs = Vec::with_capacity(WIDTH);
    for p_idx in 0..WIDTH {
        let mut children = BTreeMap::new();
        for (l_idx, leaf_ref) in leaf_refs.iter().enumerate() {
            children.insert(format!("p{p_idx:03}-l{l_idx:03}"), leaf_ref.clone());
        }
        let links = canonical_links_from_refs(children.values());
        let (enc, obj_ref) = oak
            .encode_object(
                &links,
                &encode_test_node_payload(&TestNode::Branch(children)),
                CompressionCodec::NONE,
                ObjectEncryption::Keyed,
            )
            .unwrap();
        all_objects.push(enc);
        parent_refs.push(obj_ref);
    }

    let mut root_children = BTreeMap::new();
    for (p_idx, parent_ref) in parent_refs.iter().enumerate() {
        root_children.insert(format!("parent-{p_idx:03}"), parent_ref.clone());
    }
    let root_links = canonical_links_from_refs(root_children.values());
    let (enc_root, root_ref) = oak
        .encode_object(
            &root_links,
            &encode_test_node_payload(&TestNode::Branch(root_children)),
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    all_objects.push(enc_root);

    let total_objects = 1 + 2 * WIDTH;
    assert_eq!(all_objects.len(), total_objects);
    block_on_ready(oak.publish_dag(all_objects, root_ref.clone(), &PublishOptions::new())).unwrap();

    // 1. Unbounded blind fetch visits every distinct object exactly once.
    let full_host = net.host(
        HostConfig::new(PeerId::from_static(b"blind-wide-full")).with_known_peers([oak_id.clone()]),
        171,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let full_blind =
        block_on_ready(full_host.fetch_dag_subtree_bytes(root_ref.cid(), None)).unwrap();
    assert!(full_blind.complete);
    assert_eq!(full_blind.visited_cids.len(), total_objects);
    assert_eq!(full_blind.telemetry.remote_fetches, total_objects as u64);

    // 2. Exact-limit blind fetch reports complete = true; limit - 1, parent-boundary
    //    (1 + WIDTH), and limit = 0 report complete = false with exact visited counts.
    let exact_host = net.host(
        HostConfig::new(PeerId::from_static(b"blind-wide-exact"))
            .with_known_peers([oak_id.clone()]),
        172,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let exact_blind =
        block_on_ready(exact_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(total_objects)))
            .unwrap();
    assert!(exact_blind.complete);
    assert_eq!(exact_blind.visited_cids.len(), total_objects);
    assert_eq!(exact_blind.telemetry.remote_fetches, total_objects as u64);

    let one_short_host = net.host(
        HostConfig::new(PeerId::from_static(b"blind-wide-short"))
            .with_known_peers([oak_id.clone()]),
        173,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let one_short = block_on_ready(
        one_short_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(total_objects - 1)),
    )
    .unwrap();
    assert!(!one_short.complete);
    assert_eq!(one_short.visited_cids.len(), total_objects - 1);
    assert_eq!(
        one_short.telemetry.remote_fetches,
        (total_objects - 1) as u64
    );

    let boundary_limit = 1 + WIDTH;
    let boundary_host = net.host(
        HostConfig::new(PeerId::from_static(b"blind-wide-boundary"))
            .with_known_peers([oak_id.clone()]),
        174,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let boundary =
        block_on_ready(boundary_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(boundary_limit)))
            .unwrap();
    assert!(!boundary.complete);
    assert_eq!(boundary.visited_cids.len(), boundary_limit);
    assert_eq!(boundary.telemetry.remote_fetches, boundary_limit as u64);

    let zero_limit =
        block_on_ready(boundary_host.fetch_dag_subtree_bytes(root_ref.cid(), Some(0))).unwrap();
    assert!(!zero_limit.complete);
    assert!(zero_limit.visited_cids.is_empty());
    assert_eq!(zero_limit.telemetry.remote_fetches, 0);

    // 3. Reader subtree traversal visits each distinct node once across all 4,096 edges.
    let reader = net.host(
        HostConfig::new(PeerId::from_static(b"wide-reader")).with_known_peers([oak_id]),
        175,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let mut visited_leaves = 0usize;
    let reader_outcome = block_on_ready(reader.traverse_dag_subtree(
        &root_ref,
        |_depth, _r, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => {
                    visited_leaves += 1;
                    Ok(Vec::new())
                }
                TestNode::Branch(children) => Ok(children.into_values().collect()),
            }
        },
    ))
    .unwrap();
    assert_eq!(reader_outcome.visited_cids.len(), total_objects);
    assert_eq!(
        reader_outcome.telemetry.remote_fetches,
        total_objects as u64
    );
    assert_eq!(visited_leaves, WIDTH);

    // 4. Conflicting keyed reference supplied by a sibling parent while the shared leaf
    //    is still pending is still detected with DecryptionFailed.
    let target_leaf_cid = leaf_refs[0].cid().clone();
    let bad_leaf_ref = ObjectRef::keyed(target_leaf_cid.clone(), ObjectKey::from_array([0xDD; 32]));
    let mut seen_parents = 0usize;
    let conflict_pending = block_on_ready(reader.traverse_dag_subtree(
        &root_ref,
        |depth, _r, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => Ok(Vec::new()),
                TestNode::Branch(children) => {
                    let mut next: Vec<ObjectRef> = children.into_values().collect();
                    if depth == 1 {
                        seen_parents += 1;
                        if seen_parents == 2 {
                            for child in &mut next {
                                if child.cid() == &target_leaf_cid {
                                    *child = bad_leaf_ref.clone();
                                }
                            }
                        }
                    }
                    Ok(next)
                }
            }
        },
    ))
    .unwrap_err();
    assert!(matches!(
        conflict_pending,
        DagTraversalError::Read {
            depth: 2,
            source: ReadError::Object {
                ref cid,
                source: ObjectError::DecryptionFailed,
                ..
            },
        } if cid == &target_leaf_cid
    ));

    // 5. Conflicting Public reference supplied FIRST while a second parent supplies the
    //    valid Keyed reference still reports true ground-truth MissingPermission.
    let public_leaf_ref = ObjectRef::public(target_leaf_cid.clone());
    let mut seen_parents_pub = 0usize;
    let conflict_pub_first = block_on_ready(reader.traverse_dag_subtree(
        &root_ref,
        |depth, _r, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => Ok(Vec::new()),
                TestNode::Branch(children) => {
                    let mut next: Vec<ObjectRef> = children.into_values().collect();
                    if depth == 1 {
                        seen_parents_pub += 1;
                        if seen_parents_pub == 1 {
                            for child in &mut next {
                                if child.cid() == &target_leaf_cid {
                                    *child = public_leaf_ref.clone();
                                }
                            }
                        }
                    }
                    Ok(next)
                }
            }
        },
    ))
    .unwrap_err();
    assert!(matches!(
        conflict_pub_first,
        DagTraversalError::Read {
            depth: 2,
            source: ReadError::Object {
                ref cid,
                source: ObjectError::MissingPermission,
                ..
            },
        } if cid == &target_leaf_cid
    ));

    // 6. Conflicting keyed reference encountered AFTER the target leaf was already verified
    //    (e.g., from a deeper node at depth 2 referencing the verified leaf at depth 3)
    //    is rejected immediately with DecryptionFailed at depth 3.
    let mut injected_after_verified = false;
    let conflict_after_verified = block_on_ready(reader.traverse_dag_subtree(
        &root_ref,
        |depth, obj_ref, decoded| {
            let node = decode_test_node(&decoded).map_err(StepError::<()>::InvalidObject)?;
            match node {
                TestNode::Leaf(_) => {
                    if depth == 2 && obj_ref.cid() == &target_leaf_cid && !injected_after_verified {
                        injected_after_verified = true;
                        Ok(vec![bad_leaf_ref.clone()])
                    } else {
                        Ok(Vec::new())
                    }
                }
                TestNode::Branch(children) => Ok(children.into_values().collect()),
            }
        },
    ))
    .unwrap_err();
    assert!(matches!(
        conflict_after_verified,
        DagTraversalError::Read {
            depth: 3,
            source: ReadError::Object {
                ref cid,
                source: ObjectError::DecryptionFailed,
                ..
            },
        } if cid == &target_leaf_cid
    ));
}
