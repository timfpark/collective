//! DAG node and commit codecs, key safety, and reader validation (ADRs 0003,
//! 0004, 0009, 0010, and 0013).

use std::sync::Arc;

use collective_host::{
    Commit, CommitBounds, CommitParentRef, DAG_NODE_TAG_BRANCH, DAG_NODE_TAG_LEAF,
    DRAFT_DAG_NODE_ENTITY_TYPE, DRAFT_DAG_NODE_SCHEMA_VERSION_V1, DagMutation, DagNode,
    DagNodeEditOp, DagPathEdit, EncodedNodeSpec, HostConfig, ObjectEncryption, ReadError,
    decode_dag_node, decode_dag_node_object, encode_dag_node, encode_dag_node_object,
};
use collective_object::{
    BoundKind, Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectError, ObjectKey,
    ObjectRef, WriteEncryption, decode_commit_object, decode_object_for_ref, encode_commit,
    encode_commit_object, encode_object, encode_object_ref_into, encode_uvarint,
};
use collective_storage::{LocalStore, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{TestNet, block_on_ready, key_from_byte};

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

    // ADR 0013 Commit codec (from collective-object): genesis and chained,
    // keeping parents strictly out of visible links.
    let commit_bounds = CommitBounds::DRAFT_DEFAULT;
    let c1 = Commit::genesis(leaf_obj.public_ref(), None, "initial", None, &commit_bounds).unwrap();
    let c1_obj = encode_commit_object(
        &c1,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        &commit_bounds,
        allow,
    )
    .unwrap();
    let (c1_dec, c1_parsed) = decode_commit_object(
        c1_obj.cid(),
        c1_obj.raw_bytes(),
        None,
        &bounds,
        &commit_bounds,
        allow,
    )
    .unwrap();
    assert_eq!(c1_dec.links(), &[leaf_obj.cid().clone()]);
    assert_eq!(c1_parsed, c1);

    let c2 = Commit::new(
        branch_ref.clone(),
        vec![CommitParentRef::bare(c1_obj.cid().clone())],
        None,
        "chained",
        None,
        &commit_bounds,
    )
    .unwrap();
    // Public Commit carrying a keyed data_root MUST be rejected with KeyInPlaintext.
    assert_eq!(
        encode_commit_object(
            &c2,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            &commit_bounds,
            allow,
        ),
        Err(ObjectError::KeyInPlaintext)
    );

    let c2_key = key_from_byte(0x33);
    let c2_obj = encode_commit_object(
        &c2,
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 {
            key: &c2_key,
            nonce: [3u8; 16],
        },
        &bounds,
        &commit_bounds,
        allow,
    )
    .unwrap();
    let (c2_dec, c2_parsed) = decode_commit_object(
        c2_obj.cid(),
        c2_obj.raw_bytes(),
        Some(&c2_key),
        &bounds,
        &commit_bounds,
        allow,
    )
    .unwrap();
    // Visible links contain ONLY data_root.cid(), NEVER parent!
    assert_eq!(c2_dec.links(), &[branch_ref.cid().clone()]);
    assert!(!c2_dec.links().contains(c1_obj.cid()));
    assert_eq!(c2_parsed, c2);

    // Faulty Commit leaking `parent` into visible links MUST fail Step 6 with LinkMismatch.
    let mut leaked_links = vec![c1_obj.cid().clone(), leaf_obj.cid().clone()];
    leaked_links.sort();
    let leaked_commit = Commit::new(
        leaf_obj.public_ref(),
        vec![CommitParentRef::bare(c1_obj.cid().clone())],
        None,
        "leaked",
        None,
        &commit_bounds,
    )
    .unwrap();
    let leaked_obj = encode_object(
        &leaked_links,
        &encode_commit(&leaked_commit),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        allow,
    )
    .unwrap();
    assert_eq!(
        decode_commit_object(
            leaked_obj.cid(),
            leaked_obj.raw_bytes(),
            None,
            &bounds,
            &commit_bounds,
            allow,
        ),
        Err(ObjectError::LinkMismatch {
            missing: Vec::new(),
            extra: vec![c1_obj.cid().clone()],
        })
    );
    assert_eq!(DAG_NODE_TAG_LEAF, 0x00);
}

// Regression (PRRT_kwDOWeBLuM7IsTXO): Redacted Debug on EncodedNodeSpec and
// DagNode::Leaf (ADR 0010 capability protection).
#[test]
fn debug_redaction_hides_serialized_keys_and_opaque_leaf_bytes() {
    let secret_key_bytes: [u8; ObjectKey::RECOMMENDED_LEN] = [
        0xD1, 0xE2, 0xF3, 0xA4, 0xB5, 0xC6, 0x97, 0x88, 0x79, 0x6A, 0x5B, 0x4C, 0x3D, 0x2E, 0x1F,
        0xE1, 0xD2, 0xC3, 0xB4, 0xA5, 0x96, 0x87, 0x78, 0x69, 0x5A, 0x4B, 0x3C, 0x2D, 0x1E, 0x0F,
        0xFE, 0xED,
    ];
    let child_key = ObjectKey::from_array(secret_key_bytes);
    let child_cid = Cid::from_draft_sha256(b"encrypted-child-leaf");
    let keyed_ref = ObjectRef::keyed(child_cid, child_key);

    let branch = DagNode::branch([("secret-slot", keyed_ref)]);
    let serialized_branch = encode_dag_node(&branch);
    let spec = EncodedNodeSpec::new(branch.required_links(), serialized_branch)
        .with_encryption(ObjectEncryption::Keyed);
    let mutation: DagMutation<ObjectError> = DagMutation::PutSpec(spec.clone());
    let path_edit: DagPathEdit<&str, ObjectError> = DagPathEdit::put_spec(["a"], spec.clone());

    let leaf_secret = b"TOP_SECRET_LEAF_PLAINTEXT_98765";
    let leaf = DagNode::leaf(leaf_secret.to_vec());
    let set_node_op = DagNodeEditOp::SetNode {
        node: leaf.clone(),
        compression: CompressionCodec::NONE,
    };

    // Check serialized key bytes (distinct decimal sequence) and leaf secret
    // bytes never appear in any Debug representation.
    let key_decimal_needle = "209, 226, 243, 164";
    let leaf_decimal_needle = "84, 79, 80, 95";

    for formatted in [
        format!("{spec:?}"),
        format!("{mutation:?}"),
        format!("{path_edit:?}"),
        format!("{branch:?}"),
    ] {
        assert!(
            !formatted.contains(key_decimal_needle),
            "Debug output leaked serialized key bytes: {formatted}"
        );
    }
    assert!(format!("{spec:?}").contains("payload_len"));
    assert!(format!("{branch:?}").contains("[REDACTED]"));

    for formatted in [format!("{leaf:?}"), format!("{set_node_op:?}")] {
        assert!(
            !formatted.contains("TOP_SECRET_LEAF_PLAINTEXT"),
            "Debug output leaked leaf text: {formatted}"
        );
        assert!(
            !formatted.contains(leaf_decimal_needle),
            "Debug output leaked raw leaf bytes: {formatted}"
        );
        assert!(formatted.contains("data_len"));
    }
}

// Regression (PRRT_kwDOWeBLuM7IsTXR): Reader rejects plaintext DagNode
// and Commit carrying ObjectRef::Keyed capabilities before caching.
#[test]
fn reader_rejects_plaintext_keyed_dag_node_and_commit_without_caching() {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let allow = FormatPolicy::AllowDraft;

    let net = TestNet::new();
    let origin_id = PeerId::new("malformed-origin");
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let _origin = net.register_host(
        HostConfig::new(origin_id.clone()),
        90,
        Arc::clone(&origin_store),
    );
    let reader_store = Arc::new(MemoryLocalStore::unlimited());
    let reader = net.host(
        HostConfig::new(PeerId::new("strict-reader")).with_known_peers([origin_id]),
        91,
        Arc::clone(&reader_store),
    );

    let child_key = key_from_byte(0x55);
    let target_cid = Cid::from_draft_sha256(b"keyed-child");
    let keyed_ref = ObjectRef::keyed(target_cid, child_key);

    // 1. Construct a plaintext DagNode::Branch carrying a keyed child via the
    //    generic object encoder (bypassing encode_dag_node_object).
    let bad_branch = DagNode::branch([("leak", keyed_ref.clone())]);
    let bad_branch_obj = encode_object(
        &bad_branch.required_links(),
        &encode_dag_node(&bad_branch),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        allow,
    )
    .unwrap();
    let bad_branch_dec = decode_object_for_ref(
        &bad_branch_obj.public_ref(),
        bad_branch_obj.raw_bytes(),
        &bounds,
        allow,
    )
    .unwrap();
    assert!(matches!(
        decode_dag_node_object(&bad_branch_dec, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    // 2. Construct a plaintext Commit carrying a keyed root via the generic
    //    object encoder (bypassing encode_commit_object).
    let commit_bounds = CommitBounds::DRAFT_DEFAULT;
    let bad_commit = Commit::genesis(keyed_ref, None, "bad", None, &commit_bounds).unwrap();
    let bad_commit_obj = encode_object(
        &bad_commit.required_links(),
        &encode_commit(&bad_commit),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        allow,
    )
    .unwrap();
    assert_eq!(
        decode_commit_object(
            bad_commit_obj.cid(),
            bad_commit_obj.raw_bytes(),
            None,
            &bounds,
            &commit_bounds,
            allow,
        ),
        Err(ObjectError::KeyInPlaintext)
    );

    // 3. Remote reads reject both objects and MUST NOT cache them locally.
    block_on_ready(
        origin_store.put_object(bad_branch_obj.cid(), Arc::from(bad_branch_obj.raw_bytes())),
    )
    .unwrap();
    block_on_ready(
        origin_store.put_object(bad_commit_obj.cid(), Arc::from(bad_commit_obj.raw_bytes())),
    )
    .unwrap();
    block_on_ready(origin_store.flush()).unwrap();

    let branch_err =
        block_on_ready(reader.read_dag_node(&bad_branch_obj.public_ref())).unwrap_err();
    assert!(matches!(
        branch_err,
        ReadError::Object {
            source: ObjectError::MalformedEncoding { .. },
            ..
        }
    ));
    assert!(!block_on_ready(reader_store.contains_object(bad_branch_obj.cid())).unwrap());

    let commit_err = block_on_ready(reader.read_commit(&bad_commit_obj.public_ref())).unwrap_err();
    assert!(matches!(
        commit_err,
        ReadError::Object {
            source: ObjectError::KeyInPlaintext,
            ..
        }
    ));
    assert!(!block_on_ready(reader_store.contains_object(bad_commit_obj.cid())).unwrap());
    assert_eq!(reader_store.usage_snapshot().live_object_bytes, 0);
}
