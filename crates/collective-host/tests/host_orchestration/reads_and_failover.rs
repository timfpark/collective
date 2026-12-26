//! Local-first reads, peer selection and failover, access envelopes, and cache policy.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::{
    AccessGrantResolver, CachePolicy, DagTraversalError, DraftAccessGrantResolver, Host,
    HostConfig, OP_GET_OBJECT, ObjectEncryption, PeerClientError, PeerOrder, PublishAccessEnvelope,
    PublishOptions, ReadError, ReadPeerHints, ReadTelemetry,
};
use collective_object::{
    AccessEnvelope, AccessSlot, Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectError,
    ObjectKey, ObjectRef, WriteEncryption, canonical_links_from_refs,
    decode_access_envelope_object, encode_object,
};
use collective_runtime::{BoxFuture, Clock, DurationNs};
use collective_storage::{LocalStore, MemoryLocalStore};
use collective_transport::{Bytes, FaultAction, PeerHandler, PeerId, TransportError};

use crate::harness::{
    StallingHandler, TestNavError, TestNet, TestNode, block_on_driving_clock, block_on_ready,
    build_sample_dag_objects, encode_leaf_object, encode_test_node_payload, path_step,
    resolve_labels,
};

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn a_wrong_hint_cannot_add_peers_or_override_local_first_and_verified_failover() {
    struct Advice;
    impl ReadPeerHints for Advice {
        fn preferred_peers<'a>(
            &'a self,
            _: &'a Cid,
            _: collective_host::ReadHintContext<'a>,
        ) -> BoxFuture<'a, BTreeSet<PeerId>> {
            Box::pin(async {
                BTreeSet::from([
                    PeerId::from_static(b"empty"),
                    PeerId::from_static(b"unknown"),
                ])
            })
        }
    }
    let net = TestNet::new();
    let oak = PeerId::from_static(b"oak");
    let empty = PeerId::from_static(b"empty");
    let (_oak, _, dag) = net.publish_sample_public(oak.clone(), 1, true);
    let _empty = net.register_host(
        HostConfig::new(empty.clone()),
        2,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let host = net
        .host(
            HostConfig::new(PeerId::from_static(b"reader"))
                .with_known_peers([oak.clone(), empty.clone()])
                .with_peer_order(PeerOrder::Configured),
            3,
            Arc::new(MemoryLocalStore::unlimited()),
        )
        .with_read_peer_hints(Arc::new(Advice));
    let root = dag.published.root_ref.cid();
    for _ in 0..2 {
        assert_eq!(
            &block_on_ready(host.fetch_object_bytes(root)).unwrap().cid,
            root
        );
    }
    let calls = net.transport.recorded_calls();
    assert_eq!(
        calls.iter().map(|c| &c.peer).collect::<Vec<_>>(),
        [&empty, &oak]
    );
}

#[test]
fn host_is_send_sync_normalizes_peers_and_exposes_peer_handler() {
    assert_send_sync::<Host>();
    assert_send_sync::<HostConfig>();

    let net = TestNet::new();
    let oak = PeerId::from_static(b"oak");
    let cedar = PeerId::from_static(b"cedar");
    let pine = PeerId::from_static(b"pine");

    let config = HostConfig::new(oak.clone()).with_known_peers([
        oak.clone(),
        cedar.clone(),
        cedar.clone(),
        pine.clone(),
        oak.clone(),
    ]);
    let host = net.host(config, 1, Arc::new(MemoryLocalStore::unlimited()));

    assert_eq!(host.peer_id(), &oak);
    assert_eq!(host.known_peers(), vec![cedar, pine.clone()]);

    host.set_known_peers([pine.clone(), oak, pine.clone()]);
    assert_eq!(host.known_peers(), vec![pine]);

    let _handler: Arc<dyn PeerHandler> = host.peer_handler();
}

#[test]
fn offline_retained_read_issues_zero_peer_requests_and_offline_unretained_returns_unavailable_locally()
 {
    let net = TestNet::new();
    let (oak, oak_store, dag) = net.publish_sample_public(PeerId::from_static(b"oak"), 7, false);
    let published = &dag.published;

    // Publish wrote 3 leaves + 2 branches + 1 root = 6 distinct objects, pinned root, and flushed durably.
    assert_eq!(published.objects_written, 6);
    assert!(published.root_ref.is_public());
    assert!(published.access_envelope.is_none());
    let usage = block_on_ready(oak_store.storage_usage()).unwrap();
    assert!(!usage.has_unflushed_changes);
    assert_eq!(usage.durable_object_bytes, published.bytes_written);
    assert!(block_on_ready(oak_store.is_pinned(published.root_ref.cid())).unwrap());

    // Direct local fetch_object_bytes and read_object succeed offline with 0 peer requests.
    let fetched_root = block_on_ready(oak.fetch_object_bytes(published.root_ref.cid())).unwrap();
    assert_eq!(fetched_root.cid, *published.root_ref.cid());
    assert_eq!(fetched_root.links().len(), 2);
    assert_eq!(fetched_root.telemetry.local_hits, 1);
    assert_eq!(fetched_root.telemetry.remote_fetches, 0);

    let read_root = block_on_ready(oak.read_object(&published.root_ref)).unwrap();
    assert_eq!(read_root.cid, *published.root_ref.cid());
    assert_eq!(read_root.links().len(), 2);
    assert_eq!(read_root.telemetry.local_hits, 1);
    assert_eq!(read_root.telemetry.remote_fetches, 0);

    // Retained local DAG path read succeeds completely offline (and even when peers are configured) with 0 peer requests.
    for peers in [vec![], vec![PeerId::from_static(b"remote-peer")]] {
        oak.set_known_peers(peers);
        let outcome = block_on_ready(resolve_labels(
            &oak,
            &published.root_ref,
            &["branch-a", "slot-0"],
        ))
        .unwrap();
        assert_eq!(outcome.value, b"payload-alpha-zero-1890");
        assert_eq!(
            outcome.path_cids,
            vec![
                published.root_ref.cid().clone(),
                dag.branch_refs["branch-a"].cid().clone(),
                dag.leaf_refs["branch-a"]["slot-0"].cid().clone(),
            ]
        );
        assert_eq!(outcome.envelope_cid, None);
        assert_eq!(
            outcome.telemetry,
            ReadTelemetry {
                local_hits: 3,
                remote_fetches: 0,
                corrupt_rejections: 0,
                bytes_fetched: 0,
            }
        );
        assert!(net.transport.recorded_calls().is_empty());
    }

    // Unretained offline host returns UnavailableLocally with 0 peer requests.
    let pine_store = Arc::new(MemoryLocalStore::unlimited());
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine")),
        9,
        Arc::clone(&pine_store),
    );
    let err = block_on_ready(resolve_labels(
        &pine,
        &published.root_ref,
        &["branch-a", "slot-0"],
    ))
    .unwrap_err();
    assert!(err.is_unavailable_locally());
    assert_eq!(
        err,
        DagTraversalError::Read {
            depth: 0,
            source: ReadError::UnavailableLocally {
                cid: published.root_ref.cid().clone(),
                telemetry: ReadTelemetry::default(),
            },
        }
    );
    assert_eq!(
        block_on_ready(pine.fetch_object_bytes(published.root_ref.cid())).unwrap_err(),
        ReadError::UnavailableLocally {
            cid: published.root_ref.cid().clone(),
            telemetry: ReadTelemetry::default(),
        }
    );
    assert_eq!(
        block_on_ready(pine.read_object(&published.root_ref)).unwrap_err(),
        ReadError::UnavailableLocally {
            cid: published.root_ref.cid().clone(),
            telemetry: ReadTelemetry::default(),
        }
    );
    assert!(net.transport.recorded_calls().is_empty());

    // Partial local retention offline (root + branch-a held locally, leaf absent): still UnavailableLocally.
    let r1_raw = block_on_ready(oak_store.get_object(published.root_ref.cid())).unwrap();
    let b1_cid = dag.branch_refs["branch-a"].cid();
    let b1_raw = block_on_ready(oak_store.get_object(b1_cid)).unwrap();
    let p1_cid = dag.leaf_refs["branch-a"]["slot-0"].cid();
    block_on_ready(pine_store.put_object(published.root_ref.cid(), r1_raw)).unwrap();
    block_on_ready(pine_store.put_object(b1_cid, b1_raw)).unwrap();

    let expected_partial = DagTraversalError::Read {
        depth: 2,
        source: ReadError::UnavailableLocally {
            cid: p1_cid.clone(),
            telemetry: ReadTelemetry {
                local_hits: 2,
                remote_fetches: 0,
                corrupt_rejections: 0,
                bytes_fetched: 0,
            },
        },
    };
    assert_eq!(
        block_on_ready(resolve_labels(
            &pine,
            &published.root_ref,
            &["branch-a", "slot-0"]
        ))
        .unwrap_err(),
        expected_partial
    );
    assert!(net.transport.recorded_calls().is_empty());

    // Configured peers that are all Unreachable also return UnavailableLocally.
    pine.set_known_peers([
        PeerId::from_static(b"offline-peer-1"),
        PeerId::from_static(b"offline-peer-2"),
    ]);
    assert_eq!(
        block_on_ready(resolve_labels(
            &pine,
            &published.root_ref,
            &["branch-a", "slot-0"]
        ))
        .unwrap_err(),
        expected_partial
    );
}

#[test]
fn remote_read_resolves_across_multiple_peers_failing_over_past_not_found_unreachable_and_corrupt_peer()
 {
    let net = TestNet::new();
    let peer_empty = PeerId::from_static(b"peer-not-found");
    let peer_down = PeerId::from_static(b"peer-unreachable");
    let peer_hostile = PeerId::from_static(b"peer-hostile");
    let peer_shard_meta = PeerId::from_static(b"peer-shard-r1-b1");
    let peer_shard_leaf = PeerId::from_static(b"peer-shard-p1");

    let (_oak, oak_store, dag) =
        net.publish_sample_public(PeerId::from_static(b"oak-publisher"), 11, false);
    let r1_ref = dag.published.root_ref.clone();
    let r1_cid = r1_ref.cid().clone();
    let b1_cid = dag.branch_refs["branch-a"].cid().clone();
    let p1_cid = dag.leaf_refs["branch-a"]["slot-0"].cid().clone();

    let r1_bytes = block_on_ready(oak_store.get_object(&r1_cid)).unwrap();
    let b1_bytes = block_on_ready(oak_store.get_object(&b1_cid)).unwrap();
    let p1_bytes = block_on_ready(oak_store.get_object(&p1_cid)).unwrap();

    // Empty peer (NotFound); peer_down stays unregistered (Unreachable).
    let _empty = net.register_host(
        HostConfig::new(peer_empty.clone()),
        12,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Hostile peer returns corrupt bytes on every GetObject request.
    let mut tampered_r1 = r1_bytes.to_vec();
    *tampered_r1.last_mut().unwrap() ^= 0xFF;
    let tampered_cid = Cid::from_draft_sha256(&tampered_r1);
    net.transport.set_persistent_fault(
        Some(peer_hostile.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::ReturnBytes(Bytes::from(tampered_r1)),
    );

    // Split honest objects across two separate shard peers: R1 + B1 on meta, P1 on leaf.
    let meta_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(meta_store.put_object(&r1_cid, Arc::clone(&r1_bytes))).unwrap();
    block_on_ready(meta_store.put_object(&b1_cid, Arc::clone(&b1_bytes))).unwrap();
    block_on_ready(meta_store.flush()).unwrap();
    let _meta = net.register_host(HostConfig::new(peer_shard_meta.clone()), 13, meta_store);

    let leaf_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(leaf_store.put_object(&p1_cid, Arc::clone(&p1_bytes))).unwrap();
    block_on_ready(leaf_store.flush()).unwrap();
    let _leaf = net.register_host(HostConfig::new(peer_shard_leaf.clone()), 14, leaf_store);

    let pine_store = Arc::new(MemoryLocalStore::unlimited());
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine-reader"))
            .with_known_peers([
                peer_empty,
                peer_down,
                peer_hostile.clone(),
                peer_shard_meta,
                peer_shard_leaf,
            ])
            .with_peer_order(PeerOrder::Configured),
        15,
        Arc::clone(&pine_store),
    );

    let outcome = block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-0"])).unwrap();
    assert_eq!(outcome.value, b"payload-alpha-zero-1890");
    assert_eq!(
        outcome.telemetry,
        ReadTelemetry {
            local_hits: 0,
            remote_fetches: 3,
            corrupt_rejections: 1,
            bytes_fetched: (r1_bytes.len() + b1_bytes.len() + p1_bytes.len()) as u64,
        }
    );

    // Hostile peer sent corrupt bytes on R1 and was NEVER retried for R1, B1, or P1.
    assert_eq!(net.calls_for(&peer_hostile), 1);

    // Corrupt bytes were never stored; verified R1, B1, P1 were cached.
    assert!(!block_on_ready(pine_store.contains_object(&tampered_cid)).unwrap());
    assert!(block_on_ready(pine_store.contains_object(&r1_cid)).unwrap());
    assert!(block_on_ready(pine_store.contains_object(&b1_cid)).unwrap());
    assert!(block_on_ready(pine_store.contains_object(&p1_cid)).unwrap());

    // Subsequent read succeeds completely offline from cache with 0 new peer requests.
    net.transport.clear_recorded_calls();
    pine.set_known_peers([]);
    let cached = block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-0"])).unwrap();
    assert_eq!(cached.value, outcome.value);
    assert_eq!(
        cached.telemetry,
        ReadTelemetry {
            local_hits: 3,
            remote_fetches: 0,
            corrupt_rejections: 0,
            bytes_fetched: 0,
        }
    );
    assert!(net.transport.recorded_calls().is_empty());
}

#[test]
fn partial_path_failure_on_missing_or_corrupt_leaf_returns_error_without_storing_corrupt_bytes() {
    let net = TestNet::new();
    let (_oak, oak_store, dag) = net.publish_sample_public(PeerId::from_static(b"oak"), 21, false);
    let r1_ref = dag.published.root_ref.clone();
    let r1_cid = r1_ref.cid().clone();
    let b1_cid = dag.branch_refs["branch-a"].cid().clone();
    let p1_cid = dag.leaf_refs["branch-a"]["slot-0"].cid().clone();

    let r1_bytes = block_on_ready(oak_store.get_object(&r1_cid)).unwrap();
    let b1_bytes = block_on_ready(oak_store.get_object(&b1_cid)).unwrap();

    // Peer holds root and branch-a, but NOT leaf slot-0.
    let partial_peer_id = PeerId::from_static(b"partial-peer");
    let partial_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(partial_store.put_object(&r1_cid, Arc::clone(&r1_bytes))).unwrap();
    block_on_ready(partial_store.put_object(&b1_cid, Arc::clone(&b1_bytes))).unwrap();
    block_on_ready(partial_store.flush()).unwrap();
    let _partial = net.register_host(HostConfig::new(partial_peer_id.clone()), 22, partial_store);

    let pine_store = Arc::new(MemoryLocalStore::unlimited());
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([partial_peer_id.clone()])
            .with_peer_order(PeerOrder::Configured),
        23,
        Arc::clone(&pine_store),
    );

    let err = block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-0"])).unwrap_err();
    assert_eq!(
        err,
        DagTraversalError::Read {
            depth: 2,
            source: ReadError::FetchFailed {
                cid: p1_cid.clone(),
                last_error: PeerClientError::Transport(TransportError::NotFound),
                telemetry: ReadTelemetry {
                    local_hits: 0,
                    remote_fetches: 2,
                    corrupt_rejections: 0,
                    bytes_fetched: (r1_bytes.len() + b1_bytes.len()) as u64,
                },
            },
        }
    );
    assert!(!block_on_ready(pine_store.contains_object(&p1_cid)).unwrap());

    // Hostile peer returning corrupt leaf still fails cleanly and never stores corrupt bytes.
    let hostile_id = PeerId::from_static(b"hostile-leaf");
    let corrupt_p1 = b"corrupt-leaf-bytes-failing-cid-check";
    let corrupt_p1_cid = Cid::from_draft_sha256(corrupt_p1);
    net.transport.set_persistent_fault(
        Some(hostile_id.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::ReturnBytes(Bytes::from_static(corrupt_p1)),
    );
    pine.set_known_peers([partial_peer_id, hostile_id]);

    let corrupt_err =
        block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-0"])).unwrap_err();
    match &corrupt_err {
        DagTraversalError::Read {
            depth: 2,
            source:
                ReadError::FetchFailed {
                    cid,
                    last_error,
                    telemetry,
                },
        } => {
            assert_eq!(*cid, p1_cid);
            assert!(last_error.is_integrity_mismatch());
            assert_eq!(telemetry.local_hits, 2);
            assert_eq!(telemetry.remote_fetches, 0);
            assert_eq!(telemetry.corrupt_rejections, 1);
            assert_eq!(telemetry.bytes_fetched, 0);
        }
        other => panic!("expected Read(FetchFailed with IntegrityMismatch), got {other:?}"),
    }
    assert!(!block_on_ready(pine_store.contains_object(&p1_cid)).unwrap());
    assert!(!block_on_ready(pine_store.contains_object(&corrupt_p1_cid)).unwrap());

    // Missing child labels return caller Callback errors with exact depth and CID.
    let no_branch = block_on_ready(resolve_labels(
        &pine,
        &r1_ref,
        &["no-such-branch", "slot-0"],
    ))
    .unwrap_err();
    assert!(matches!(
        no_branch,
        DagTraversalError::Callback {
            depth: 0,
            ref cid,
            error: TestNavError::MissingChild(ref label),
            ..
        } if cid == &r1_cid && label == "no-such-branch"
    ));
    let no_leaf =
        block_on_ready(resolve_labels(&pine, &r1_ref, &["branch-a", "slot-99"])).unwrap_err();
    assert!(matches!(
        no_leaf,
        DagTraversalError::Callback {
            depth: 1,
            ref cid,
            error: TestNavError::MissingChild(ref label),
            ..
        } if cid == &b1_cid && label == "slot-99"
    ));
}

#[test]
fn keyed_publish_with_access_envelope_and_blind_remote_read() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let oak_store = Arc::new(MemoryLocalStore::unlimited());
    let oak = net.register_host(HostConfig::new(oak_id.clone()), 42, Arc::clone(&oak_store));

    let reader_a_key = ObjectKey::from_array([0x11; 32]);
    let reader_b_key = ObjectKey::from_array([0x22; 32]);
    let outsider_key = ObjectKey::from_array([0x99; 32]);
    let subgroup_cid = Cid::from_draft_sha256(b"subgroup-envelope-placeholder");

    let env_spec =
        PublishAccessEnvelope::for_draft_recipients([reader_a_key.clone(), reader_b_key.clone()])
            .with_subgroup_links([subgroup_cid.clone()])
            .with_roster(b"encrypted-roster-blob".to_vec());

    let built = build_sample_dag_objects(&oak, ObjectEncryption::Keyed, CompressionCodec::DRAFT_V1);
    let options = PublishOptions::new().with_access_envelope(env_spec);
    let published =
        block_on_ready(oak.publish_dag(built.objects, built.root_ref, &options)).unwrap();
    assert!(published.root_ref.is_keyed());
    assert_eq!(published.objects_written, 7);

    let published_env = published
        .access_envelope
        .as_ref()
        .expect("expected AccessEnvelope to be published");
    assert_eq!(
        published_env.envelope.target_cid(),
        published.root_ref.cid()
    );
    assert_eq!(published_env.envelope.slots().len(), 2);
    assert_eq!(published_env.envelope.subgroup_links(), &[subgroup_cid]);
    assert!(block_on_ready(oak_store.is_pinned(published.root_ref.cid())).unwrap());
    assert!(block_on_ready(oak_store.is_pinned(&published_env.cid)).unwrap());
    assert!(
        !block_on_ready(oak_store.storage_usage())
            .unwrap()
            .has_unflushed_changes
    );

    let raw_e1 = block_on_ready(oak_store.get_object(&published_env.cid)).unwrap();
    let (decoded_e1, parsed_e1) = decode_access_envelope_object(
        &published_env.cid,
        &raw_e1,
        1,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert!(!decoded_e1.codec_header().is_encrypted());
    assert_eq!(parsed_e1, published_env.envelope);

    // Blind host without any decryption key can still fetch_object_bytes for
    // encrypted root and read its visible links.
    let blind = net.host(
        HostConfig::new(PeerId::from_static(b"blind-host")).with_known_peers([oak_id.clone()]),
        41,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let blind_root = block_on_ready(blind.fetch_object_bytes(published.root_ref.cid())).unwrap();
    assert_eq!(blind_root.links().len(), 2);
    assert_eq!(blind_root.telemetry.remote_fetches, 1);

    // Authorized recipient Pine knows ONLY the envelope CID (E1) and its own
    // recipient key — never the publisher's returned `published.root_ref`.
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine")).with_known_peers([oak_id.clone()]),
        43,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let resolver_a = DraftAccessGrantResolver::new(reader_a_key);
    let resolved =
        block_on_ready(pine.resolve_access_envelope(&published_env.cid, &resolver_a)).unwrap();
    assert_eq!(resolved.root_ref, published.root_ref);
    assert_eq!(resolved.envelope_cid, published_env.cid);
    assert_eq!(resolved.telemetry.remote_fetches, 1);

    let root_obj = block_on_ready(pine.read_object(&resolved.root_ref)).unwrap();
    assert_eq!(root_obj.cid, *published.root_ref.cid());
    assert_eq!(root_obj.telemetry.remote_fetches, 1);

    let outcome = block_on_ready(resolve_labels(
        &pine,
        &resolved.root_ref,
        &["branch-a", "slot-1"],
    ))
    .unwrap();
    assert_eq!(outcome.value, b"payload-alpha-one-1894");
    assert_eq!(outcome.telemetry.local_hits, 1);
    assert_eq!(outcome.telemetry.remote_fetches, 2);
    assert_eq!(outcome.telemetry.corrupt_rejections, 0);

    // Second authorized recipient reads root via read_object_via_envelope and
    // traverses end-to-end via resolve_dag_path_via_envelope starting from E1.
    let cedar = net.host(
        HostConfig::new(PeerId::from_static(b"cedar")).with_known_peers([oak_id.clone()]),
        44,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let resolver_b = DraftAccessGrantResolver::new(reader_b_key.clone());
    let via_env = block_on_ready(cedar.resolve_dag_path_via_envelope(
        &published_env.cid,
        &resolver_b,
        path_step(&["branch-a", "slot-0"]),
    ))
    .unwrap();
    assert_eq!(via_env.value, b"payload-alpha-zero-1890");
    assert_eq!(via_env.envelope_cid, Some(published_env.cid.clone()));
    assert_eq!(via_env.telemetry.remote_fetches, 4);
    assert_eq!(via_env.telemetry.corrupt_rejections, 0);

    let maple = net.host(
        HostConfig::new(PeerId::from_static(b"maple")).with_known_peers([oak_id]),
        45,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let root_via_env = block_on_ready(maple.read_object_via_envelope(
        &published_env.cid,
        &DraftAccessGrantResolver::new(reader_b_key),
    ))
    .unwrap();
    assert_eq!(root_via_env.cid, *published.root_ref.cid());
    assert_eq!(root_via_env.telemetry.remote_fetches, 2);

    // Unauthorized recipient fails envelope resolution with MissingPermission.
    let outsider_resolver = DraftAccessGrantResolver::new(outsider_key);
    assert!(matches!(
        block_on_ready(pine.resolve_access_envelope(&published_env.cid, &outsider_resolver))
            .unwrap_err(),
        ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        }
    ));
    assert!(matches!(
        block_on_ready(pine.resolve_dag_path_via_envelope(
            &published_env.cid,
            &outsider_resolver,
            path_step(&["branch-a", "slot-0"]),
        ))
        .unwrap_err(),
        DagTraversalError::AccessEnvelope(ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        })
    ));

    // Transplanting a slot into an envelope for a different target CID fails
    // AEAD associated-data verification.
    let transplanted = AccessEnvelope::new(
        Cid::from_draft_sha256(b"other-target-root"),
        parsed_e1.slots().to_vec(),
        Vec::new(),
        None,
    )
    .unwrap();
    assert_eq!(resolver_a.resolve_envelope(&transplanted).unwrap(), None);

    // Bare public reference fails with MissingPermission; wrong key fails AEAD decryption.
    let public_root = ObjectRef::public(published.root_ref.cid().clone());
    assert!(matches!(
        block_on_ready(pine.read_object(&public_root)).unwrap_err(),
        ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        }
    ));
    let wrong_ref = ObjectRef::keyed(
        published.root_ref.cid().clone(),
        ObjectKey::from_array([0xAA; 32]),
    );
    assert!(matches!(
        block_on_ready(pine.read_object(&wrong_ref)).unwrap_err(),
        ReadError::Object {
            source: ObjectError::DecryptionFailed,
            ..
        }
    ));
}

#[test]
fn bounded_retries_with_clock_backoff_on_timed_out_and_overloaded_then_failover() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let (_oak, _oak_store, dag) = net.publish_sample_public(oak_id.clone(), 50, true);

    let slow_id = PeerId::from_static(b"slow-peer");
    net.transport
        .register_peer(slow_id.clone(), Arc::new(StallingHandler));
    net.transport.inject_next_fault(
        Some(oak_id.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::Fail(TransportError::Overloaded),
    );

    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([slow_id.clone(), oak_id.clone()])
            .with_peer_order(PeerOrder::Configured)
            .with_request_timeout(DurationNs::from_millis(100))
            .with_max_retries_per_peer(2)
            .with_retry_backoff(DurationNs::from_millis(20), DurationNs::from_millis(100)),
        51,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    let start = net.clock.now();
    let outcome = block_on_driving_clock(
        &net.clock,
        &net.spawner,
        resolve_labels(&pine, &dag.published.root_ref, &["branch-b", "slot-0"]),
    )
    .unwrap();
    assert_eq!(outcome.value, b"payload-beta-zero-watershed");
    assert_eq!(outcome.telemetry.remote_fetches, 3);

    // slow_id: (1 + 2 retries) * 3 objects = 9 calls; oak_id: 1 Overloaded + 1 retry for R1 + B1 + P1 = 4 calls.
    assert_eq!(net.calls_for(&slow_id), 9);
    assert_eq!(net.calls_for(&oak_id), 4);
    assert!(net.clock.now().saturating_duration_since(start) >= DurationNs::from_millis(900));
}

#[test]
fn seeded_peer_ordering_is_deterministic_and_independent_of_input_order() {
    let make_calls = |seed: u64, peer_list: Vec<PeerId>| {
        let net = TestNet::new();
        let host = net.host(
            HostConfig::new(PeerId::from_static(b"reader"))
                .with_known_peers(peer_list)
                .with_peer_order(PeerOrder::SeededShuffle),
            seed,
            Arc::new(MemoryLocalStore::unlimited()),
        );
        let missing = Cid::from_draft_sha256(b"missing-root");
        let _ = block_on_ready(host.fetch_object_bytes(&missing));
        net.transport
            .recorded_calls()
            .into_iter()
            .map(|c| c.peer)
            .collect::<Vec<_>>()
    };

    let peers_fwd = vec![
        PeerId::from_static(b"p1"),
        PeerId::from_static(b"p2"),
        PeerId::from_static(b"p3"),
        PeerId::from_static(b"p4"),
        PeerId::from_static(b"p5"),
    ];
    let mut peers_rev = peers_fwd.clone();
    peers_rev.reverse();

    let run_a = make_calls(12345, peers_fwd.clone());
    let run_b = make_calls(12345, peers_rev);
    assert_eq!(run_a, run_b);
    assert_ne!(run_a, make_calls(99999, peers_fwd));
}

#[test]
fn opportunistic_cache_ignores_capacity_exceeded_without_evicting_pinned_data() {
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let (_oak, _oak_store, dag) = net.publish_sample_public(oak_id.clone(), 61, true);
    let root_ref = &dag.published.root_ref;

    let pinned_obj = encode_leaf_object(b"local-pinned-artifact");
    let tight_budget = (pinned_obj.raw_bytes().len() as u64)
        + collective_storage::pin_record_bytes(pinned_obj.cid())
        + 4;
    let pine_store = Arc::new(MemoryLocalStore::new(tight_budget));
    block_on_ready(pine_store.put_object(pinned_obj.cid(), Arc::from(pinned_obj.raw_bytes())))
        .unwrap();
    block_on_ready(pine_store.pin_object(pinned_obj.cid())).unwrap();
    block_on_ready(pine_store.flush()).unwrap();

    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([oak_id.clone()])
            .with_cache_policy(CachePolicy::Opportunistic),
        62,
        Arc::clone(&pine_store),
    );
    let outcome = block_on_ready(resolve_labels(&pine, root_ref, &["branch-a", "slot-0"])).unwrap();
    assert_eq!(outcome.value, b"payload-alpha-zero-1890");
    assert_eq!(outcome.telemetry.remote_fetches, 3);
    assert!(block_on_ready(pine_store.is_pinned(pinned_obj.cid())).unwrap());
    assert_eq!(
        block_on_ready(pine_store.get_object(pinned_obj.cid()))
            .unwrap()
            .as_ref(),
        pinned_obj.raw_bytes()
    );
    assert!(!block_on_ready(pine_store.contains_object(root_ref.cid())).unwrap());

    // CachePolicy::Disabled skips caching; OpportunisticDurable flushes cached reads durably.
    let nocache_store = Arc::new(MemoryLocalStore::unlimited());
    let nocache = net.host(
        HostConfig::new(PeerId::from_static(b"nocache"))
            .with_known_peers([oak_id.clone()])
            .with_cache_policy(CachePolicy::Disabled),
        63,
        Arc::clone(&nocache_store),
    );
    block_on_ready(resolve_labels(&nocache, root_ref, &["branch-a", "slot-0"])).unwrap();
    assert!(!block_on_ready(nocache_store.contains_object(root_ref.cid())).unwrap());

    let durable_store = Arc::new(MemoryLocalStore::unlimited());
    let durable = net.host(
        HostConfig::new(PeerId::from_static(b"durable"))
            .with_known_peers([oak_id])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        64,
        Arc::clone(&durable_store),
    );
    block_on_ready(resolve_labels(&durable, root_ref, &["branch-a", "slot-0"])).unwrap();
    let usage = block_on_ready(durable_store.storage_usage()).unwrap();
    assert!(!usage.has_unflushed_changes);
    assert!(usage.durable_object_bytes > 0);
}

#[test]
fn writer_fault_link_mismatch_is_not_cached_and_does_not_penalize_serving_peer() {
    let net = TestNet::new();
    let leaf = encode_leaf_object(b"leaf-1");
    let mut bad_branch_children = BTreeMap::new();
    bad_branch_children.insert("slot-0".to_owned(), ObjectRef::public(leaf.cid().clone()));
    let bad_branch_obj = encode_object(
        &[], // omitted required link -> Step 6 LinkMismatch
        &encode_test_node_payload(&TestNode::Branch(bad_branch_children)),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let mut root_children = BTreeMap::new();
    root_children.insert(
        "broken".to_owned(),
        ObjectRef::public(bad_branch_obj.cid().clone()),
    );
    let root_links = canonical_links_from_refs(root_children.values());
    let root_obj = encode_object(
        &root_links,
        &encode_test_node_payload(&TestNode::Branch(root_children)),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();

    let server_id = PeerId::from_static(b"honest-server");
    let backup_id = PeerId::from_static(b"backup-server");
    let server_store = Arc::new(MemoryLocalStore::unlimited());
    block_on_ready(server_store.put_object(root_obj.cid(), Arc::from(root_obj.raw_bytes())))
        .unwrap();
    block_on_ready(
        server_store.put_object(bad_branch_obj.cid(), Arc::from(bad_branch_obj.raw_bytes())),
    )
    .unwrap();
    block_on_ready(server_store.flush()).unwrap();
    let _server = net.register_host(HostConfig::new(server_id.clone()), 80, server_store);

    let pine_store = Arc::new(MemoryLocalStore::unlimited());
    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([server_id.clone(), backup_id])
            .with_peer_order(PeerOrder::Configured),
        81,
        Arc::clone(&pine_store),
    );

    let err = block_on_ready(resolve_labels(
        &pine,
        &root_obj.public_ref(),
        &["broken", "slot-0"],
    ))
    .unwrap_err();
    match &err {
        DagTraversalError::Read {
            depth: 1,
            source:
                ReadError::Object {
                    cid,
                    source,
                    telemetry,
                },
        } => {
            assert_eq!(cid, bad_branch_obj.cid());
            assert!(matches!(source, ObjectError::LinkMismatch { .. }));
            assert_eq!(telemetry.corrupt_rejections, 0);
            assert_eq!(telemetry.remote_fetches, 2);
        }
        other => panic!("expected Read(depth=1, Object(LinkMismatch)), got {other:?}"),
    }
    assert!(
        net.transport
            .recorded_calls()
            .iter()
            .all(|c| c.peer == server_id)
    );
    assert!(!block_on_ready(pine_store.contains_object(bad_branch_obj.cid())).unwrap());
}

#[test]
fn malformed_response_fails_over_immediately_and_taints_peer_while_unverifiable_cid_skips_network()
{
    let net = TestNet::new();
    let oak_id = PeerId::from_static(b"oak");
    let oak_store = Arc::new(MemoryLocalStore::unlimited());
    let oak = net.register_host(HostConfig::new(oak_id.clone()), 101, Arc::clone(&oak_store));
    let built = build_sample_dag_objects(&oak, ObjectEncryption::Public, CompressionCodec::NONE);
    let published = block_on_ready(oak.publish_dag(
        built.objects,
        built.root_ref,
        &PublishOptions::new().with_pin_roots(false),
    ))
    .unwrap();
    assert!(!block_on_ready(oak_store.is_pinned(published.root_ref.cid())).unwrap());

    // Standalone AccessEnvelope publish helper stores, pins, and flushes durably.
    let standalone_env = collective_object::AccessEnvelope::new(
        published.root_ref.cid().clone(),
        vec![AccessSlot::from_slice(b"delegation-slot").unwrap()],
        Vec::new(),
        None,
    )
    .unwrap();
    let published_env = block_on_ready(oak.publish_access_envelope(&standalone_env, true)).unwrap();
    assert!(block_on_ready(oak_store.is_pinned(&published_env.cid)).unwrap());
    assert!(
        !block_on_ready(oak_store.storage_usage())
            .unwrap()
            .has_unflushed_changes
    );

    let bad_framing_peer = PeerId::from_static(b"malformed-peer");
    net.transport.set_persistent_fault(
        Some(bad_framing_peer.clone()),
        Some(OP_GET_OBJECT),
        FaultAction::Fail(TransportError::MalformedResponse),
    );

    let pine = net.host(
        HostConfig::new(PeerId::from_static(b"pine"))
            .with_known_peers([bad_framing_peer.clone(), oak_id])
            .with_peer_order(PeerOrder::Configured)
            .with_max_retries_per_peer(3),
        102,
        Arc::new(MemoryLocalStore::unlimited()),
    );

    // Unverifiable CID with unknown hash algorithm fails locally before dialing any peer.
    let unknown_cid = Cid::from_parts(
        collective_object::CidVersion::DRAFT_V1,
        collective_object::HashAlgorithm::from_u8(0x99),
        &[0xAB; 32],
    )
    .unwrap();
    assert!(matches!(
        block_on_ready(pine.fetch_object_bytes(&unknown_cid)).unwrap_err(),
        ReadError::Object {
            source: ObjectError::UnsupportedHashAlgorithm { .. },
            ..
        }
    ));
    assert!(net.transport.recorded_calls().is_empty());

    // MalformedResponse triggers immediate failover (0 retries) and taints the peer for subsequent hops.
    let outcome = block_on_ready(resolve_labels(
        &pine,
        &published.root_ref,
        &["branch-a", "slot-0"],
    ))
    .unwrap();
    assert_eq!(outcome.value, b"payload-alpha-zero-1890");
    assert_eq!(outcome.telemetry.corrupt_rejections, 0);
    assert_eq!(outcome.telemetry.remote_fetches, 3);
    assert_eq!(net.calls_for(&bad_framing_peer), 1);
}
