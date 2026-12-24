use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::{
    COMMIT_PARENT_ABSENT, COMMIT_PARENT_PRESENT, CachePolicy, Commit, CommitOptions,
    DAG_NODE_TAG_BRANCH, DAG_NODE_TAG_LEAF, DRAFT_COMMIT_ENTITY_TYPE,
    DRAFT_COMMIT_SCHEMA_VERSION_V1, DRAFT_DAG_NODE_ENTITY_TYPE, DRAFT_DAG_NODE_SCHEMA_VERSION_V1,
    DagEditCodec, DagNode, DagNodeEdit, DagNodeNavError, DagPathEdit, DraftAccessGrantResolver,
    EditError, EditOptions, EncodedNodeSpec, Host, HostCapabilities, HostConfig, ObjectEncryption,
    PublishAccessEnvelope, PublishError, PublishOptions, PublishedDag, ReadError, RetireError,
    RetireMode, RetireOptions, RetireRollbackOperation, StepError, decode_commit,
    decode_commit_object, decode_dag_node, decode_dag_node_object, encode_commit,
    encode_commit_object, encode_dag_node, encode_dag_node_object,
};
use collective_object::{
    BoundKind, Cid, CompressionCodec, DecodedObject, EncodedObject, EnvelopeVersion, FormatPolicy,
    ObjectBounds, ObjectError, ObjectKey, ObjectRef, WriteEncryption, canonical_links_from_refs,
    decode_object_for_ref, decode_object_ref_prefix, decode_uvarint, encode_object,
    encode_object_ref_into, encode_uvarint, verify_and_decode_envelope,
};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, Clock, ManualClock, RngSource, SpawnError, TaskAbortHandle,
    TaskGroup, TaskSpawner,
};
use collective_storage::{
    CompletenessStatus, FnEnvelopeLookup, LocalStore, LocalStoreError, MemoryLocalStore,
    evaluate_completeness,
};
use collective_transport::{LoopbackPeerTransport, PeerId, PeerTransport};

// ---------------------------------------------------------------------------
// Minimal deterministic contract-double spawner & executor (no collective-sim)
// ---------------------------------------------------------------------------

struct NoopAbortHandle;

impl TaskAbortHandle for NoopAbortHandle {
    fn abort(&self) {}
}

struct TestSpawner;

impl TaskSpawner for TestSpawner {
    fn spawn_boxed(
        &self,
        _future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        Ok(Box::new(NoopAbortHandle))
    }
}

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("future unexpectedly returned Poll::Pending"),
    }
}

struct TestNet {
    clock: Arc<ManualClock>,
    spawner: Arc<TestSpawner>,
    transport: Arc<LoopbackPeerTransport>,
}

impl TestNet {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new());
        let transport = Arc::new(LoopbackPeerTransport::new(
            Arc::clone(&clock) as Arc<dyn Clock>
        ));
        Self {
            clock,
            spawner: Arc::new(TestSpawner),
            transport,
        }
    }

    fn host<S: LocalStore + ?Sized + 'static>(
        &self,
        config: HostConfig,
        seed: u64,
        store: Arc<S>,
    ) -> Host {
        let rng: Arc<dyn RngSource> = Arc::new(ChaCha20RngSource::for_host_bytes(
            seed,
            config.local_peer_id.as_bytes(),
        ));
        let tasks = TaskGroup::new(Arc::clone(&self.spawner) as Arc<dyn TaskSpawner>);
        Host::new(
            config,
            HostCapabilities::new(
                Arc::clone(&self.clock) as Arc<dyn Clock>,
                rng,
                tasks,
                Arc::clone(&self.transport) as Arc<dyn PeerTransport>,
                Arc::new(store),
            ),
        )
    }

    fn register_host<S: LocalStore + ?Sized + 'static>(
        &self,
        config: HostConfig,
        seed: u64,
        store: Arc<S>,
    ) -> Host {
        let peer_id = config.local_peer_id.clone();
        let host = self.host(config, seed, store);
        self.transport.register_peer(peer_id, host.peer_handler());
        host
    }

    fn total_peer_calls(&self) -> usize {
        self.transport.recorded_calls().len()
    }
}

struct BuiltDagNodeTree {
    published: PublishedDag,
    branch_a: ObjectRef,
    branch_b: ObjectRef,
    a_slot_0: ObjectRef,
    a_slot_1: ObjectRef,
    b_slot_0: ObjectRef,
    objects_by_cid: BTreeMap<Cid, EncodedObject>,
}

fn publish_sample_dag_node_tree(
    host: &Host,
    encryption: ObjectEncryption,
    options: &PublishOptions,
) -> BuiltDagNodeTree {
    let mut objects = Vec::new();

    let (enc_a0, a_slot_0) = host
        .encode_dag_node(&DagNode::leaf(b"1890"), CompressionCodec::NONE, encryption)
        .unwrap();
    let (enc_a1, a_slot_1) = host
        .encode_dag_node(&DagNode::leaf(b"1894"), CompressionCodec::NONE, encryption)
        .unwrap();
    let (enc_b0, b_slot_0) = host
        .encode_dag_node(
            &DagNode::leaf(b"watershed"),
            CompressionCodec::NONE,
            encryption,
        )
        .unwrap();

    let branch_a_node =
        DagNode::branch([("slot-0", a_slot_0.clone()), ("slot-1", a_slot_1.clone())]);
    let (enc_ba, branch_a) = host
        .encode_dag_node(&branch_a_node, CompressionCodec::NONE, encryption)
        .unwrap();

    let branch_b_node = DagNode::branch([("slot-0", b_slot_0.clone())]);
    let (enc_bb, branch_b) = host
        .encode_dag_node(&branch_b_node, CompressionCodec::NONE, encryption)
        .unwrap();

    let root_node = DagNode::branch([
        ("branch-a", branch_a.clone()),
        ("branch-b", branch_b.clone()),
    ]);
    let (enc_root, root_ref) = host
        .encode_dag_node(&root_node, CompressionCodec::NONE, encryption)
        .unwrap();

    for obj in [enc_a0, enc_a1, enc_b0, enc_ba, enc_bb, enc_root] {
        objects.push(obj);
    }

    let objects_by_cid: BTreeMap<Cid, EncodedObject> = objects
        .iter()
        .map(|obj| (obj.cid().clone(), obj.clone()))
        .collect();

    let published = block_on_ready(host.publish_dag(objects, root_ref, options)).unwrap();

    BuiltDagNodeTree {
        published,
        branch_a,
        branch_b,
        a_slot_0,
        a_slot_1,
        b_slot_0,
        objects_by_cid,
    }
}

fn check_completeness(store: &MemoryLocalStore, root_cid: &Cid) -> CompletenessStatus {
    let lookup = FnEnvelopeLookup(|cid: &Cid| match block_on_ready(store.get_object(cid)) {
        Ok(raw) => verify_and_decode_envelope(
            cid,
            &raw,
            &ObjectBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
        .map(Some),
        Err(LocalStoreError::UnavailableLocally) => Ok(None),
        Err(err) => panic!("unexpected local store error during completeness check: {err}"),
    });
    evaluate_completeness(root_cid, None, &lookup).unwrap()
}

fn key_from_byte(b: u8) -> ObjectKey {
    ObjectKey::from_array([b; ObjectKey::RECOMMENDED_LEN])
}

// ---------------------------------------------------------------------------
// 1. Canonical wire codecs for DagNode and Commit (ADR 0003, 0004, 0009, 0010)
// ---------------------------------------------------------------------------

#[test]
fn dag_node_and_commit_wire_codecs_enforce_canonicality_policy_and_key_safety() {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let allow = FormatPolicy::AllowDraft;
    let durable = FormatPolicy::DurableOnly;

    // DagNode::Leaf round-trip (public + compressed).
    let leaf = DagNode::leaf(b"aaaaaaaaaa1890");
    let leaf_obj = encode_dag_node_object(
        &leaf,
        CompressionCodec::DRAFT_V1,
        WriteEncryption::None,
        &bounds,
        allow,
    )
    .unwrap();
    let leaf_decoded =
        decode_object_for_ref(&leaf_obj.public_ref(), leaf_obj.raw_bytes(), &bounds, allow)
            .unwrap();
    assert!(leaf_decoded.links().is_empty());
    assert_eq!(
        decode_dag_node_object(&leaf_decoded, &bounds, allow).unwrap(),
        leaf
    );

    // DagNode::Branch round-trip with Keyed child (encrypted parent).
    let child_key = key_from_byte(0x11);
    let parent_key = key_from_byte(0x22);
    let keyed_leaf_obj = encode_dag_node_object(
        &leaf,
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 {
            key: &child_key,
            nonce: [1u8; 16],
        },
        &bounds,
        allow,
    )
    .unwrap();
    let keyed_leaf_ref = ObjectRef::keyed(keyed_leaf_obj.cid().clone(), child_key);
    let branch = DagNode::branch([
        ("alpha", keyed_leaf_ref.clone()),
        ("beta", leaf_obj.public_ref()),
    ]);

    // Unencrypted branch carrying a keyed child MUST be rejected (ADR 0010).
    assert!(matches!(
        encode_dag_node_object(
            &branch,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            allow
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Encrypted branch round-trips cleanly with sorted visible links.
    let branch_obj = encode_dag_node_object(
        &branch,
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 {
            key: &parent_key,
            nonce: [2u8; 16],
        },
        &bounds,
        allow,
    )
    .unwrap();
    let branch_ref = ObjectRef::keyed(branch_obj.cid().clone(), parent_key);
    let branch_decoded =
        decode_object_for_ref(&branch_ref, branch_obj.raw_bytes(), &bounds, allow).unwrap();
    assert_eq!(branch_decoded.links(), branch.required_links().as_slice());
    assert_eq!(
        decode_dag_node_object(&branch_decoded, &bounds, allow).unwrap(),
        branch
    );

    // DurableOnly policy rejects both encode and decode for draft DagNode.
    assert!(matches!(
        encode_dag_node_object(
            &leaf,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            durable
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        decode_dag_node(&encode_dag_node(&leaf), &bounds, durable),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // Malformed DagNode payloads: unsorted keys, duplicate keys, trailing bytes, huge count, bad tag.
    let mut unsorted = vec![
        DRAFT_DAG_NODE_ENTITY_TYPE,
        DRAFT_DAG_NODE_SCHEMA_VERSION_V1,
        DAG_NODE_TAG_BRANCH,
        2,
    ];
    encode_uvarint(1, &mut unsorted);
    unsorted.extend_from_slice(b"b");
    encode_object_ref_into(&leaf_obj.public_ref(), &mut unsorted);
    encode_uvarint(1, &mut unsorted);
    unsorted.extend_from_slice(b"a");
    encode_object_ref_into(&leaf_obj.public_ref(), &mut unsorted);
    assert!(matches!(
        decode_dag_node(&unsorted, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let mut duplicate = vec![
        DRAFT_DAG_NODE_ENTITY_TYPE,
        DRAFT_DAG_NODE_SCHEMA_VERSION_V1,
        DAG_NODE_TAG_BRANCH,
        2,
    ];
    for _ in 0..2 {
        encode_uvarint(1, &mut duplicate);
        duplicate.extend_from_slice(b"a");
        encode_object_ref_into(&leaf_obj.public_ref(), &mut duplicate);
    }
    assert!(matches!(
        decode_dag_node(&duplicate, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let mut trailing = encode_dag_node(&leaf);
    trailing.push(0x00);
    assert!(matches!(
        decode_dag_node(&trailing, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let mut huge_count = vec![
        DRAFT_DAG_NODE_ENTITY_TYPE,
        DRAFT_DAG_NODE_SCHEMA_VERSION_V1,
        DAG_NODE_TAG_BRANCH,
    ];
    encode_uvarint(u64::MAX, &mut huge_count);
    assert!(matches!(
        decode_dag_node(&huge_count, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let bad_tag = vec![
        DRAFT_DAG_NODE_ENTITY_TYPE,
        DRAFT_DAG_NODE_SCHEMA_VERSION_V1,
        0x7F,
    ];
    assert!(matches!(
        decode_dag_node(&bad_tag, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // LinkCount bound check on DagNode::Branch.
    let tiny_bounds = ObjectBounds {
        max_links: 1,
        ..bounds
    };
    assert!(matches!(
        decode_dag_node(&encode_dag_node(&branch), &tiny_bounds, allow),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            ..
        })
    ));

    // Commit codec: initial and chained, keeping parent strictly out of visible links.
    let c1 = Commit::initial(leaf_obj.public_ref());
    let c1_obj = encode_commit_object(
        &c1,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        allow,
    )
    .unwrap();
    let c1_dec =
        decode_object_for_ref(&c1_obj.public_ref(), c1_obj.raw_bytes(), &bounds, allow).unwrap();
    assert_eq!(c1_dec.links(), &[leaf_obj.cid().clone()]);
    assert_eq!(decode_commit_object(&c1_dec, &bounds, allow).unwrap(), c1);

    let c2 = Commit::child(c1_obj.cid().clone(), branch_ref.clone());
    // Public Commit carrying a keyed root MUST be rejected (ADR 0010).
    assert!(matches!(
        encode_commit_object(
            &c2,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            allow
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let c2_key = key_from_byte(0x33);
    let c2_obj = encode_commit_object(
        &c2,
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 {
            key: &c2_key,
            nonce: [3u8; 16],
        },
        &bounds,
        allow,
    )
    .unwrap();
    let c2_ref = ObjectRef::keyed(c2_obj.cid().clone(), c2_key);
    let c2_dec = decode_object_for_ref(&c2_ref, c2_obj.raw_bytes(), &bounds, allow).unwrap();
    // Visible links contain ONLY root.cid(), NEVER parent!
    assert_eq!(c2_dec.links(), &[branch_ref.cid().clone()]);
    assert!(!c2_dec.links().contains(c1_obj.cid()));
    assert_eq!(decode_commit_object(&c2_dec, &bounds, allow).unwrap(), c2);

    // Faulty Commit leaking `parent` into visible links MUST fail Step 6 with LinkMismatch.
    let mut leaked_links = vec![c1_obj.cid().clone(), leaf_obj.cid().clone()];
    leaked_links.sort();
    let leaked_commit = Commit::child(c1_obj.cid().clone(), leaf_obj.public_ref());
    let leaked_obj = encode_object(
        &leaked_links,
        &encode_commit(&leaked_commit),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        allow,
    )
    .unwrap();
    let leaked_dec = decode_object_for_ref(
        &leaked_obj.public_ref(),
        leaked_obj.raw_bytes(),
        &bounds,
        allow,
    )
    .unwrap();
    assert_eq!(
        decode_commit_object(&leaked_dec, &bounds, allow),
        Err(ObjectError::LinkMismatch {
            missing: Vec::new(),
            extra: vec![c1_obj.cid().clone()],
        })
    );

    // Malformed Commit payloads: bad parent flag, trailing bytes, DurableOnly.
    let bad_flag = vec![
        DRAFT_COMMIT_ENTITY_TYPE,
        DRAFT_COMMIT_SCHEMA_VERSION_V1,
        0x02,
    ];
    assert!(matches!(
        decode_commit(&bad_flag, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    let mut trailing_commit = encode_commit(&c1);
    trailing_commit.push(0x99);
    assert!(matches!(
        decode_commit(&trailing_commit, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        decode_commit(&encode_commit(&c1), &bounds, durable),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert_eq!(COMMIT_PARENT_ABSENT, 0x00);
    assert_eq!(COMMIT_PARENT_PRESENT, 0x01);
    assert_eq!(DAG_NODE_TAG_LEAF, 0x00);
}

// ---------------------------------------------------------------------------
// 2. Offline Public leaf edit, structural sharing, deduplication, & shard edit
// ---------------------------------------------------------------------------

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
    assert_eq!(outcome.changed_objects, 3);
    assert_eq!(outcome.new_cids.len(), 3);
    assert_eq!(outcome.objects_written, 3);
    assert_eq!(outcome.bytes_written, outcome.new_bytes);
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
    assert_eq!(outcome.new_cids, expected_new_cids);

    let expected_new_bytes: u64 = expected_new_cids
        .iter()
        .map(|cid| block_on_ready(store.object_size(cid)).unwrap())
        .sum();
    assert_eq!(outcome.new_bytes, expected_new_bytes);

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
    assert_eq!(dedup_outcome.changed_objects, 2);
    assert!(!dedup_outcome.new_cids.contains(tree.b_slot_0.cid()));

    // Shard-local offline edit: a host retaining ONLY R1, branch-a, and
    // branch-a/slot-0 (missing branch-b, branch-b/slot-0, and branch-a/slot-1)
    // edits branch-a/slot-0 offline without ever fetching untouched siblings.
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
    assert_eq!(shard_edit.changed_objects, 3);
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

// ---------------------------------------------------------------------------
// 3. Keyed DAG edits: fresh keys, lazy revocation, AccessEnvelope E2, & eager
//    re-encryption (ADR 0010)
// ---------------------------------------------------------------------------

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
    assert_eq!(outcome.changed_objects, 3);
    assert_eq!(outcome.objects_written, 4); // 3 DAG objects + E2
    let e2 = outcome.access_envelope.as_ref().unwrap().cid.clone();
    let e2_size = block_on_ready(store.object_size(&e2)).unwrap();
    assert_eq!(outcome.bytes_written, outcome.new_bytes + e2_size);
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
    let forged_r2_ref = ObjectRef::keyed(outcome.root_ref.cid().clone(), r1.key().unwrap().clone());
    assert!(matches!(
        block_on_ready(host.read_dag_node(&forged_r2_ref)),
        Err(ReadError::Object {
            source: ObjectError::DecryptionFailed,
            ..
        })
    ));

    // ADR 0010 optional eager re-encryption of unchanged leaf under fresh key.
    let eager = block_on_ready(host.edit_dag_node(
        &outcome.root_ref,
        DagNodeEdit::set_leaf(["branch-b", "slot-0"], b"watershed"),
        &EditOptions::new().with_reencrypt_unchanged(true),
    ))
    .unwrap();
    assert_ne!(eager.root_ref.cid(), outcome.root_ref.cid());
    assert_eq!(eager.changed_objects, 3);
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

// ---------------------------------------------------------------------------
// 4. No-op rejection and invalid edit error cases (ADR 0008)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// 5. Merged multi-path edit, mixed compression, and custom DagEditCodec<usize>
// ---------------------------------------------------------------------------

struct IndexedVecCodec;

#[derive(Clone, Debug, PartialEq, Eq)]
struct IndexedNodeError(&'static str);

impl std::fmt::Display for IndexedNodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for IndexedNodeError {}

fn encode_indexed_vec(children: &[ObjectRef]) -> Vec<u8> {
    let mut out = vec![0x90, 0x81];
    encode_uvarint(children.len() as u64, &mut out);
    for child in children {
        encode_object_ref_into(child, &mut out);
    }
    out
}

fn decode_indexed_vec(decoded: &DecodedObject) -> Result<Vec<ObjectRef>, ObjectError> {
    let bytes = decoded.entity_bytes();
    if bytes.len() < 2 || bytes[0] != 0x90 || bytes[1] != 0x81 {
        return Err(ObjectError::MalformedEncoding {
            detail: "bad indexed node header",
        });
    }
    let (count, mut rest) = decode_uvarint(&bytes[2..])?;
    let mut out = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let (r, tail) = decode_object_ref_prefix(rest)?;
        out.push(r);
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(ObjectError::MalformedEncoding {
            detail: "trailing bytes in indexed node",
        });
    }
    decoded.verify_required_refs(out.iter())?;
    Ok(out)
}

impl DagEditCodec<usize> for IndexedVecCodec {
    type Node = Vec<ObjectRef>;
    type Error = IndexedNodeError;

    fn decode_node(
        &mut self,
        _depth: usize,
        _node_ref: &ObjectRef,
        decoded: DecodedObject,
    ) -> Result<Self::Node, StepError<Self::Error>> {
        decode_indexed_vec(&decoded).map_err(StepError::InvalidObject)
    }

    fn child_ref<'a>(&self, node: &'a Self::Node, key: &usize) -> Option<&'a ObjectRef> {
        node.get(*key)
    }

    fn set_child(
        &mut self,
        _depth: usize,
        node: &mut Self::Node,
        key: usize,
        new_ref: Option<ObjectRef>,
    ) -> Result<(), Self::Error> {
        match new_ref {
            Some(r) if key < node.len() => {
                node[key] = r;
                Ok(())
            }
            Some(r) if key == node.len() => {
                node.push(r);
                Ok(())
            }
            _ => Err(IndexedNodeError("index out of range")),
        }
    }

    fn encode_node(
        &mut self,
        _depth: usize,
        node: &Self::Node,
    ) -> Result<EncodedNodeSpec, StepError<Self::Error>> {
        Ok(EncodedNodeSpec::new(
            canonical_links_from_refs(node.iter()),
            encode_indexed_vec(node),
        ))
    }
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
    assert_eq!(outcome.changed_objects, 5);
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
    assert_eq!(custom_edit.changed_objects, 3);
    let updated_root_dec = block_on_ready(host.read_object(&custom_edit.root_ref)).unwrap();
    let updated_root_vec = decode_indexed_vec(&updated_root_dec.object).unwrap();
    let updated_inner_dec = block_on_ready(host.read_object(&updated_root_vec[0])).unwrap();
    let updated_inner_vec = decode_indexed_vec(&updated_inner_dec.object).unwrap();
    assert_eq!(updated_inner_vec[1], l1_ref);
    let updated_leaf_dec = block_on_ready(host.read_object(&updated_inner_vec[0])).unwrap();
    assert_eq!(updated_leaf_dec.entity_bytes(), b"raw-leaf-0-updated");
}

// ---------------------------------------------------------------------------
// 6. Offline Commit chaining & ADR 0003 visible-links exclusion of `parent`
// ---------------------------------------------------------------------------

#[test]
fn offline_commit_chaining_excludes_parent_from_visible_links_and_survives_history_retirement() {
    let net = TestNet::new();
    let remote_peer = PeerId::new("unused-peer");
    let remote_store = Arc::new(MemoryLocalStore::unlimited());
    let _remote = net.register_host(
        HostConfig::new(remote_peer.clone()),
        50,
        Arc::clone(&remote_store),
    );

    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("committer")).with_known_peers([remote_peer.clone()]),
        51,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0xC1);
    let bob_key = key_from_byte(0xC2);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());
    let bob_resolver = DraftAccessGrantResolver::new(bob_key);

    // Private keyed DAG R1 -> C1, then edit R1 -> R2 -> C2 (with E_C2 for Alice only).
    let tree = publish_sample_dag_node_tree(&host, ObjectEncryption::Keyed, &PublishOptions::new());
    let r1 = tree.published.root_ref.clone();

    // Public commit wrapping a Keyed root MUST be rejected (ADR 0010).
    assert!(matches!(
        block_on_ready(host.commit_edition(
            None,
            r1.clone(),
            &CommitOptions::new().with_encryption(ObjectEncryption::Public),
        )),
        Err(PublishError::Object(ObjectError::MalformedEncoding { .. }))
    ));

    // Initial commit C1 (100% offline, 0 peer calls).
    let c1 = block_on_ready(host.commit_edition(None, r1.clone(), &CommitOptions::new())).unwrap();
    assert!(c1.commit_ref.is_keyed());
    assert_eq!(c1.commit.parent(), None);
    assert_eq!(c1.commit.root(), &r1);
    assert_eq!(c1.objects_written, 1);

    let c1_env = block_on_ready(host.fetch_object_bytes(c1.commit_ref.cid())).unwrap();
    assert_eq!(c1_env.links(), &[r1.cid().clone()]);

    // Edit R1 -> R2 offline.
    let edit = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
        &EditOptions::new(),
    ))
    .unwrap();
    let r2 = edit.root_ref.clone();

    // Successor commit C2 mentioning C1 as historical parent + AccessEnvelope for Alice.
    let c2 = block_on_ready(
        host.commit_edition(
            Some(c1.commit_ref.cid().clone()),
            r2.clone(),
            &CommitOptions::new()
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    assert!(c2.commit_ref.is_keyed());
    assert_eq!(c2.commit.parent(), Some(c1.commit_ref.cid()));
    assert_eq!(c2.commit.root(), &r2);
    assert_eq!(c2.objects_written, 2);
    let e_c2 = c2.access_envelope.as_ref().unwrap().cid.clone();

    // ADR 0003: C2 visible links MUST contain ONLY [R2.cid()], NEVER C1.cid()!
    let c2_env = block_on_ready(host.fetch_object_bytes(c2.commit_ref.cid())).unwrap();
    assert_eq!(c2_env.links(), &[r2.cid().clone()]);
    assert!(!c2_env.links().contains(c1.commit_ref.cid()));

    // Alice opens C2 via envelope; Bob gets MissingPermission.
    let read_c2 = block_on_ready(host.read_commit_via_envelope(&e_c2, &alice_resolver)).unwrap();
    assert_eq!(read_c2.commit.parent(), Some(c1.commit_ref.cid()));
    assert_eq!(read_c2.commit.root(), &r2);
    assert_eq!(read_c2.envelope_cid, Some(e_c2.clone()));
    assert!(matches!(
        block_on_ready(host.read_commit_via_envelope(&e_c2, &bob_resolver)),
        Err(ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        })
    ));

    // Committing an unretained root fails offline with UnavailableLocally (0 peer calls).
    let absent_ref = ObjectRef::public(Cid::from_draft_sha256(b"never-stored"));
    assert!(matches!(
        block_on_ready(host.commit_edition(None, absent_ref, &CommitOptions::new())),
        Err(PublishError::LocalStore(
            LocalStoreError::UnavailableLocally
        ))
    ));

    // Retire obsolete C1 and R1 completely; C2 must remain a CompleteCopy!
    let retired = block_on_ready(host.retire_roots(
        &[c1.commit_ref.cid().clone(), r1.cid().clone()],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert!(retired.deleted_cids.contains(c1.commit_ref.cid()));
    assert!(retired.deleted_cids.contains(r1.cid()));
    assert!(retired.deleted_cids.contains(tree.branch_a.cid()));
    assert!(retired.deleted_cids.contains(tree.a_slot_0.cid()));
    assert!(!retired.deleted_cids.contains(tree.branch_b.cid()));
    assert!(!retired.deleted_cids.contains(tree.a_slot_1.cid()));
    assert!(!retired.deleted_cids.contains(tree.b_slot_0.cid()));

    // C2 and E_C2 are still 100% CompleteCopy even after C1 and R1 are deleted!
    assert_eq!(
        check_completeness(&store, c2.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&store, &e_c2),
        CompletenessStatus::CompleteCopy
    );

    // Committing a new edition C3 mentioning an already-deleted parent CID works offline.
    let c3 = block_on_ready(host.commit_edition(
        Some(c1.commit_ref.cid().clone()),
        r2,
        &CommitOptions::new(),
    ))
    .unwrap();
    assert_eq!(c3.commit.parent(), Some(c1.commit_ref.cid()));

    // Zero network activity across the entire offline commit & retirement workflow.
    assert_eq!(net.total_peer_calls(), 0);

    // Remote read_commit rejects a faulty Commit whose visible links leak
    // `parent` with LinkMismatch BEFORE caching into LocalStore.
    let mut bad_links = vec![c1.commit_ref.cid().clone(), r1.cid().clone()];
    bad_links.sort();
    let bad_commit = Commit::child(
        c1.commit_ref.cid().clone(),
        ObjectRef::public(r1.cid().clone()),
    );
    let bad_obj = encode_object(
        &bad_links,
        &encode_commit(&bad_commit),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    block_on_ready(remote_store.put_object(bad_obj.cid(), Arc::from(bad_obj.raw_bytes()))).unwrap();
    block_on_ready(remote_store.flush()).unwrap();

    let bad_read = block_on_ready(host.read_commit(&bad_obj.public_ref())).unwrap_err();
    assert!(matches!(
        bad_read,
        ReadError::Object {
            source: ObjectError::LinkMismatch { .. },
            ..
        }
    ));
    // Writer-fault Commit was NOT cached into LocalStore!
    assert!(!block_on_ready(store.contains_object(bad_obj.cid())).unwrap());
    let _ = remote_peer;
}

// ---------------------------------------------------------------------------
// 7. Edition retirement: UnpinOnly orphan measurability, GC, pin protection,
//    retained_roots, and ADR 0003 UnknownEnvelopeVersion safety
// ---------------------------------------------------------------------------

#[test]
fn edition_retirement_unpin_only_and_gc_preserve_shared_objects_and_enforce_safety() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("retirer")),
        60,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0xD1);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());

    let tree = publish_sample_dag_node_tree(
        &host,
        ObjectEncryption::Keyed,
        &PublishOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
        ])),
    );
    let r1 = tree.published.root_ref.clone();
    let e1 = tree.published.access_envelope.as_ref().unwrap().cid.clone();

    let edit = block_on_ready(
        host.edit_dag_node(
            &r1,
            DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
            &EditOptions::new()
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    let r2 = edit.root_ref.clone();
    let e2 = edit.access_envelope.as_ref().unwrap().cid.clone();

    // A. Retiring ONLY R1 while E1 (which links to R1) is still pinned must
    //    NOT delete any object reachable from E1.
    let keep_via_e1 =
        block_on_ready(host.retire_root(r1.cid(), &RetireOptions::collect_unreferenced())).unwrap();
    assert_eq!(keep_via_e1.unpinned_roots, vec![r1.cid().clone()]);
    assert!(keep_via_e1.deleted_cids.is_empty());
    assert_eq!(keep_via_e1.reclaimed_bytes, 0);
    assert_eq!(
        check_completeness(&store, &e1),
        CompletenessStatus::CompleteCopy
    );

    // B. ADR 0008 Stage 2 Hosting Cost: UnpinOnly removes E1's pin and leaves
    //    all newly orphaned objects measurable in LocalStore.
    let usage_before_unpin = store.usage_snapshot();
    let unpinned = block_on_ready(host.unpin_root(&e1)).unwrap();
    assert_eq!(unpinned.unpinned_roots, vec![e1.clone()]);
    assert!(unpinned.deleted_cids.is_empty());
    assert_eq!(unpinned.reclaimed_bytes, 0);

    let mut expected_orphans = vec![
        e1.clone(),
        r1.cid().clone(),
        tree.branch_a.cid().clone(),
        tree.a_slot_0.cid().clone(),
    ];
    expected_orphans.sort();
    assert_eq!(unpinned.remaining_orphaned_cids, expected_orphans);
    let expected_orphan_bytes: u64 = expected_orphans
        .iter()
        .map(|cid| block_on_ready(store.object_size(cid)).unwrap())
        .sum();
    assert_eq!(unpinned.remaining_orphaned_bytes, expected_orphan_bytes);

    let mut expected_shared = vec![
        tree.branch_b.cid().clone(),
        tree.a_slot_1.cid().clone(),
        tree.b_slot_0.cid().clone(),
    ];
    expected_shared.sort();
    assert_eq!(unpinned.shared_retained_cids, expected_shared);

    // Durable object bytes did NOT decrease under UnpinOnly (orphans stay visible!).
    let usage_after_unpin = store.usage_snapshot();
    assert_eq!(
        usage_after_unpin.durable_object_bytes,
        usage_before_unpin.durable_object_bytes
    );
    assert_eq!(usage_after_unpin.volatile_bytes(), 0);

    // C. Subsequent CollectUnreferenced on already-unpinned E1 reclaims exact
    //    orphaned bytes while leaving R2 / E2 and all shared objects intact.
    let collected =
        block_on_ready(host.retire_root(&e1, &RetireOptions::collect_unreferenced())).unwrap();
    assert!(collected.unpinned_roots.is_empty()); // already unpinned in step B
    assert_eq!(collected.deleted_cids, expected_orphans);
    assert_eq!(collected.reclaimed_bytes, expected_orphan_bytes);
    assert_eq!(collected.shared_retained_cids, expected_shared);
    assert!(collected.remaining_orphaned_cids.is_empty());
    assert_eq!(collected.remaining_orphaned_bytes, 0);

    let usage_after_gc = store.usage_snapshot();
    assert_eq!(
        usage_after_gc.durable_object_bytes,
        usage_after_unpin.durable_object_bytes - expected_orphan_bytes
    );
    assert_eq!(usage_after_gc.volatile_bytes(), 0);

    // Every deleted object is gone; every R2/shared object is intact and readable.
    for cid in &expected_orphans {
        assert!(!block_on_ready(store.contains_object(cid)).unwrap());
    }
    assert_eq!(
        check_completeness(&store, &e2),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&store, r2.cid()),
        CompletenessStatus::CompleteCopy
    );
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

    // Idempotent second call after GC does nothing.
    let second =
        block_on_ready(host.retire_root(&e1, &RetireOptions::collect_unreferenced())).unwrap();
    assert!(second.deleted_cids.is_empty());
    assert_eq!(second.reclaimed_bytes, 0);

    // D. Individually pinned child object (`pinned_eviction_count == 0`).
    let pin_store = Arc::new(MemoryLocalStore::unlimited());
    let pin_host = net.host(
        HostConfig::new(PeerId::new("pin-guard")),
        61,
        Arc::clone(&pin_store),
    );
    let pin_tree =
        publish_sample_dag_node_tree(&pin_host, ObjectEncryption::Public, &PublishOptions::new());
    block_on_ready(pin_store.pin_object(pin_tree.a_slot_0.cid())).unwrap();
    block_on_ready(pin_store.flush()).unwrap();

    let pin_retired = block_on_ready(pin_host.retire_root(
        pin_tree.published.root_ref.cid(),
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert_eq!(
        pin_retired.shared_retained_cids,
        vec![pin_tree.a_slot_0.cid().clone()]
    );
    assert!(!pin_retired.deleted_cids.contains(pin_tree.a_slot_0.cid()));
    assert!(block_on_ready(pin_store.is_pinned(pin_tree.a_slot_0.cid())).unwrap());
    assert!(block_on_ready(pin_store.contains_object(pin_tree.a_slot_0.cid())).unwrap());

    // E. Unpinned host protecting R2 via RetireOptions::with_retained_roots.
    let unpinned_store = Arc::new(MemoryLocalStore::unlimited());
    let unpinned_host = net.host(
        HostConfig::new(PeerId::new("unpinned-host")).with_pin_published_roots(false),
        62,
        Arc::clone(&unpinned_store),
    );
    let u_tree = publish_sample_dag_node_tree(
        &unpinned_host,
        ObjectEncryption::Public,
        &PublishOptions::new(),
    );
    let u_r1 = u_tree.published.root_ref.clone();
    let u_edit = block_on_ready(unpinned_host.edit_dag_node(
        &u_r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891"),
        &EditOptions::new(),
    ))
    .unwrap();
    let u_retired = block_on_ready(unpinned_host.retire_root(
        u_r1.cid(),
        &RetireOptions::collect_unreferenced().with_retained_roots([u_edit.root_ref.cid().clone()]),
    ))
    .unwrap();
    assert_eq!(u_retired.deleted_cids.len(), 3); // R1, branch-a, slot-0
    assert_eq!(
        check_completeness(&unpinned_store, u_edit.root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );

    // F. ADR 0003 safety: UnknownEnvelopeVersion on a surviving pinned root
    //    blocks CollectUnreferenced cleanly without mutating store, while
    //    UnpinOnly still succeeds without deleting anything.
    let unk_store = Arc::new(MemoryLocalStore::unlimited());
    let unk_host = net.host(
        HostConfig::new(PeerId::new("unknown-env-guard")),
        63,
        Arc::clone(&unk_store),
    );
    let unk_tree =
        publish_sample_dag_node_tree(&unk_host, ObjectEncryption::Public, &PublishOptions::new());
    let mut future_raw = vec![0x82, 0x00];
    future_raw.extend_from_slice(b"future-payload");
    let future_cid = Cid::from_draft_sha256(&future_raw);
    block_on_ready(unk_store.put_object(&future_cid, Arc::from(future_raw))).unwrap();
    block_on_ready(unk_store.pin_object(&future_cid)).unwrap();
    block_on_ready(unk_store.flush()).unwrap();

    let gc_err = block_on_ready(unk_host.retire_root(
        unk_tree.published.root_ref.cid(),
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap_err();
    assert_eq!(
        gc_err,
        RetireError::UnknownRetainedChildren {
            at: future_cid,
            version: EnvelopeVersion::from_u8(0x82),
        }
    );
    // R1 is still pinned and untouched after rejected GC.
    assert!(block_on_ready(unk_store.is_pinned(unk_tree.published.root_ref.cid())).unwrap());
    // UnpinOnly still succeeds safely without deleting anything.
    let safe_unpin = block_on_ready(unk_host.retire_root(
        unk_tree.published.root_ref.cid(),
        &RetireOptions::new().with_mode(RetireMode::UnpinOnly),
    ))
    .unwrap();
    assert_eq!(
        safe_unpin.unpinned_roots,
        vec![unk_tree.published.root_ref.cid().clone()]
    );
    assert!(safe_unpin.deleted_cids.is_empty());
    assert!(block_on_ready(unk_store.contains_object(unk_tree.published.root_ref.cid())).unwrap());
}

// ---------------------------------------------------------------------------
// 8. Transactional rollback on LocalStore failures during edit & retire
// ---------------------------------------------------------------------------

#[test]
fn edit_and_retire_roll_back_cleanly_on_storage_failure() {
    let net = TestNet::new();

    // A. Edit hitting CapacityExceeded rolls back all volatile writes & pins.
    let edit_store = Arc::new(MemoryLocalStore::unlimited());
    let edit_host = net.host(
        HostConfig::new(PeerId::new("budget-editor")),
        70,
        Arc::clone(&edit_store),
    );
    let tree =
        publish_sample_dag_node_tree(&edit_host, ObjectEncryption::Public, &PublishOptions::new());
    let r1 = tree.published.root_ref.clone();
    let baseline = edit_store.usage_snapshot();
    // Allow room for only 1 new leaf object, forcing CapacityExceeded mid-batch.
    edit_store
        .set_budget(baseline.durable_bytes() + 90)
        .unwrap();

    let edit_err = block_on_ready(edit_host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-over-budget"),
        &EditOptions::new(),
    ))
    .unwrap_err();
    assert!(matches!(
        edit_err,
        EditError::LocalStore(LocalStoreError::CapacityExceeded { .. })
    ));
    let after_failed_edit = edit_store.usage_snapshot();
    assert_eq!(
        after_failed_edit.live_object_bytes,
        baseline.durable_object_bytes
    );
    assert_eq!(
        after_failed_edit.live_metadata_bytes,
        baseline.durable_metadata_bytes
    );
    assert!(!after_failed_edit.has_unflushed_changes);
    assert_eq!(
        check_completeness(&edit_store, r1.cid()),
        CompletenessStatus::CompleteCopy
    );

    // B. Retire hitting Io on flush rolls back deleted objects and re-pins R1.
    let retire_store = Arc::new(MemoryLocalStore::unlimited());
    let retire_host = net.host(
        HostConfig::new(PeerId::new("io-retirer")),
        71,
        Arc::clone(&retire_store),
    );
    let r_tree = publish_sample_dag_node_tree(
        &retire_host,
        ObjectEncryption::Public,
        &PublishOptions::new(),
    );
    let r_root = r_tree.published.root_ref.cid().clone();
    let all_cids: BTreeSet<Cid> = r_tree.objects_by_cid.keys().cloned().collect();
    let retire_baseline = retire_store.usage_snapshot();

    // Inject Io errors so unpin + 6 deletes succeed, then flush fails!
    // Before flush, retire_roots executes:
    //   1 pinned_cids + 6 get_object (retired walk; no surviving pins!)
    //   + 1 unpin_object + 6 delete_object = 14 store calls before flush.
    // Let's inject the Io error right on delete_object or flush via a tiny wrapper!
    struct FailOnFlushStore {
        inner: Arc<MemoryLocalStore>,
        fail_flush: Arc<Mutex<bool>>,
        fail_put_count: Arc<Mutex<usize>>,
    }

    impl LocalStore for FailOnFlushStore {
        fn get_object<'a>(
            &'a self,
            cid: &'a Cid,
        ) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
            self.inner.get_object(cid)
        }
        fn contains_object<'a>(
            &'a self,
            cid: &'a Cid,
        ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
            self.inner.contains_object(cid)
        }
        fn put_object<'a>(
            &'a self,
            cid: &'a Cid,
            bytes: Arc<[u8]>,
        ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            let mut rem = self.fail_put_count.lock().unwrap();
            if *rem > 0 {
                *rem -= 1;
                return Box::pin(async {
                    Err(LocalStoreError::Io("injected rollback put failure".into()))
                });
            }
            drop(rem);
            self.inner.put_object(cid, bytes)
        }
        fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.delete_object(cid)
        }
        fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
            self.inner.object_size(cid)
        }
        fn get_metadata<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
            key: &'a [u8],
        ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
            self.inner.get_metadata(namespace, key)
        }
        fn put_metadata<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
            key: &'a [u8],
            value: Arc<[u8]>,
        ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.put_metadata(namespace, key, value)
        }
        fn delete_metadata<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
            key: &'a [u8],
        ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.delete_metadata(namespace, key)
        }
        fn list_metadata_keys<'a>(
            &'a self,
            namespace: &'a collective_storage::MetadataNamespace,
        ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
            self.inner.list_metadata_keys(namespace)
        }
        fn pin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.pin_object(cid)
        }
        fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            self.inner.unpin_object(cid)
        }
        fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
            self.inner.is_pinned(cid)
        }
        fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>> {
            self.inner.pinned_cids()
        }
        fn storage_usage<'a>(
            &'a self,
        ) -> BoxFuture<'a, Result<collective_storage::StorageUsage, LocalStoreError>> {
            self.inner.storage_usage()
        }
        fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
            if *self.fail_flush.lock().unwrap() {
                return Box::pin(async {
                    Err(LocalStoreError::Io("injected flush failure".into()))
                });
            }
            self.inner.flush()
        }
    }

    let fail_flush = Arc::new(Mutex::new(true));
    let fail_put_count = Arc::new(Mutex::new(0usize));
    let wrapped_store = Arc::new(FailOnFlushStore {
        inner: Arc::clone(&retire_store),
        fail_flush: Arc::clone(&fail_flush),
        fail_put_count: Arc::clone(&fail_put_count),
    });
    let wrapped_host = net.host(
        HostConfig::new(PeerId::new("wrapped-retirer")),
        72,
        wrapped_store,
    );

    // Clean rollback when flush fails.
    let err =
        block_on_ready(wrapped_host.retire_root(&r_root, &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert!(matches!(
        err,
        RetireError::LocalStore(LocalStoreError::Io(_))
    ));
    assert!(!err.is_incomplete_rollback());
    assert!(block_on_ready(retire_store.is_pinned(&r_root)).unwrap());
    for cid in &all_cids {
        assert!(block_on_ready(retire_store.contains_object(cid)).unwrap());
    }
    assert_eq!(retire_store.usage_snapshot(), retire_baseline);

    // Incomplete rollback when a restore put_object also fails during rollback.
    *fail_put_count.lock().unwrap() = 1;
    let incomplete =
        block_on_ready(wrapped_host.retire_root(&r_root, &RetireOptions::collect_unreferenced()))
            .unwrap_err();
    assert!(incomplete.is_incomplete_rollback());
    match incomplete {
        RetireError::IncompleteRollback { cleanup_errors, .. } => {
            assert_eq!(cleanup_errors.len(), 1);
            assert_eq!(
                cleanup_errors[0].operation,
                RetireRollbackOperation::RestoreObject
            );
        }
        other => panic!("expected IncompleteRollback, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// 9. Remote uncached edit diff accuracy & shard ReplaceRef descendant writes
// ---------------------------------------------------------------------------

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

    let remote_edit = block_on_ready(remote_editor.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["branch-a", "slot-0"], b"1891-remote"),
        &EditOptions::new().with_allow_remote_fetch(true),
    ))
    .unwrap();
    assert_eq!(remote_edit.changed_objects, 3);
    assert_eq!(remote_edit.new_cids.len(), 3);
    assert!(!remote_edit.new_cids.contains(tree.branch_b.cid()));
    assert!(!remote_edit.new_cids.contains(tree.a_slot_1.cid()));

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
    assert_eq!(promoted.objects_written, 2);
    assert!(block_on_ready(shard_store.contains_object(tree.branch_b.cid())).unwrap());
    assert!(block_on_ready(shard_store.contains_object(tree.b_slot_0.cid())).unwrap());
    assert_eq!(
        check_completeness(&shard_store, promoted.root_ref.cid()),
        CompletenessStatus::CompleteCopy
    );
}
