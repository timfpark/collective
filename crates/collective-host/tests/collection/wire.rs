//! ADR 0013 peer-boundary checks using the real draft codecs and loopback.

use super::*;
use collective_host::{
    CollectionPeerError, CollectionRequest, CollectionScope, MAX_COLLECTION_REQUEST_BYTES,
    MAX_POLICY_RECORD_BYTES, MAX_SIGNED_HEAD_RESPONSE_BYTES, OP_GET_EQUIVOCATION_PROOF,
    OP_GET_GOVERNANCE_CONFLICT, OP_GET_POLICY_CHAIN, OP_GET_SIGNED_HEAD,
    PEER_WIRE_VERSION_DRAFT_V1, POLICIES_PER_PAGE, PeerClient, PeerClientError,
    is_control_operation, is_payload_operation,
};
use collective_object::{
    ConflictBounds, ConflictVersion, GovernanceForkConflict, HashAlgorithm,
    PolicyEquivocationProof, encode_governance_fork_conflict, encode_policy_endorsement,
    encode_policy_equivocation_proof, encode_signed_head, encode_uvarint,
};
use collective_transport::{CallOptions, FaultAction, OperationId, PeerTransport};

fn client(f: &Fixture, id: &CollectionId) -> PeerClient<Arc<LoopbackPeerTransport>> {
    PeerClient::new(f.network.clone()).with_collection_scope(
        CollectionScope::public_commons(id.clone()),
        Arc::new(Verify),
    )
}

fn inject(f: &Fixture, op: OperationId, bytes: Vec<u8>) {
    f.network
        .inject_next_fault(None, Some(op), FaultAction::ReturnBytes(bytes.into()));
}

fn malformed<T: std::fmt::Debug>(result: Result<T, CollectionPeerError>) {
    let err = result.unwrap_err();
    assert_eq!(
        err,
        CollectionPeerError::Transport(TransportError::MalformedResponse)
    );
    assert!(err.should_penalize_peer());
    assert!(err.should_try_another_peer());
}

fn append(frame: &mut Vec<u8>, record: &[u8]) {
    encode_uvarint(record.len() as u64, frame);
    frame.extend_from_slice(record);
}

fn page(genesis: &[u8], next: &Epoch, keys: &[u8]) -> Vec<u8> {
    let mut frame = vec![PEER_WIRE_VERSION_DRAFT_V1, 2];
    append(&mut frame, genesis);
    append(&mut frame, &next.raw);
    append(
        &mut frame,
        &encode_policy_endorsement(&next.endorse(keys), &BOUNDS, DRAFT).unwrap(),
    );
    frame
}

#[test]
fn control_requests_are_canonical_and_reject_durable_only_or_unbounded_positions() {
    let p = Epoch::new(None, 1);
    let start = CollectionRequest::Policies { after: None };
    let mut expected = vec![0x81];
    expected.extend_from_slice(p.id.as_canonical_bytes());
    expected.push(0);
    assert_eq!(start.encode(&p.id, DRAFT).unwrap(), expected);
    expected.pop();
    expected.extend_from_slice(&[0x80, 0]);
    assert!(CollectionRequest::decode(&OP_GET_POLICY_CHAIN, &expected, DRAFT).is_err());
    assert!(
        CollectionRequest::Policies {
            after: Some(PolicyAnchor::new(u64::MAX, p.cid.clone()))
        }
        .encode(&p.id, DRAFT)
        .is_err()
    );

    for query in [
        start,
        CollectionRequest::Policies {
            after: Some(PolicyAnchor::new(
                POLICIES_PER_PAGE as u64 - 1,
                p.cid.clone(),
            )),
        },
        CollectionRequest::SignedHead {
            policy_cid: p.cid.clone(),
        },
        CollectionRequest::EquivocationProof {
            position: HeadPosition::new(0, u64::MAX),
            policy_cid: p.cid.clone(),
        },
        CollectionRequest::GovernanceConflict {
            policy_seq: 1,
            prev_policy_cid: p.cid.clone(),
        },
    ] {
        let op = query.operation();
        assert!(is_control_operation(&op) && !is_payload_operation(&op));
        let bytes = query.encode(&p.id, DRAFT).unwrap();
        assert!(query.encode(&p.id, FormatPolicy::DurableOnly).is_err());
        assert!(CollectionRequest::decode(&op, &bytes, FormatPolicy::DurableOnly).is_err());
        assert_eq!(
            CollectionRequest::decode(&op, &bytes, DRAFT).unwrap(),
            (p.id.clone(), query)
        );
        assert!(CollectionRequest::decode(&op, &bytes[..bytes.len() - 1], DRAFT).is_err());
        let mut trailing = bytes.to_vec();
        trailing.push(0);
        assert!(CollectionRequest::decode(&op, &trailing, DRAFT).is_err());
    }
}

#[test]
fn policy_pages_round_trip_exact_objects_and_certificates_across_a_hash_migration() {
    run(async {
        let f = Fixture::new();
        let p = &f.genesis;
        let peer = PeerId::new("archive");
        let host = Host::new_for_collection(
            HostConfig::new(peer.clone()),
            f.capabilities(),
            CollectionScope::public_commons(p.id.clone()),
            Arc::new(Verify),
        )
        .unwrap();
        f.network.register_peer(peer.clone(), host.peer_handler());
        let mut epochs = Vec::new();
        for _ in 0..POLICIES_PER_PAGE {
            epochs.push(Epoch::new(Some(epochs.last().unwrap_or(p)), 1));
        }
        let certs: Vec<_> = epochs.iter().map(|e| e.endorse(&[1, 2])).collect();
        let steps: Vec<_> = epochs
            .iter()
            .zip(&certs)
            .map(|(e, cert)| e.step(cert))
            .collect();
        let anchor = host
            .accept_policy_chain(&p.id, PolicyChainInput::new(&p.raw, &steps), &Verify)
            .await
            .unwrap();
        let received = client(&f, &p.id).get_policy_chain(&peer).await.unwrap();
        assert_eq!(f.network.recorded_calls().len(), 2);
        assert_eq!(received.verified.as_anchor(), anchor);
        assert_eq!(received.genesis_raw_bytes, p.raw);
        assert_eq!(received.successors.len(), steps.len());
        for ((raw, cert), step) in received.successors.iter().zip(&steps) {
            assert_eq!(raw, step.raw_policy_bytes);
            assert_eq!(cert, step.endorsement);
        }
        let replica = Fixture::new().host();
        assert_eq!(received.accept(&replica, &Verify).await.unwrap(), anchor);
    });
}

#[test]
fn forged_unauthorized_oversized_skipped_and_noncanonical_replies_are_peer_faults() {
    run(async {
        let f = Fixture::new();
        let peer = PeerId::new("source");
        let p = &f.genesis;
        let host = f.join().await;
        let before = host.collection_state(&p.id, &Verify).await.unwrap();
        let client = client(&f, &p.id);
        let successor = Epoch::new(Some(p), 1);
        let skipped = Epoch::new(Some(&successor), 1);
        let mut wrong_hash = Epoch::new(Some(p), 1);
        wrong_hash.cid = Cid::from_draft_sha256(&wrong_hash.raw);
        let mut wrong_envelope = Epoch::new(Some(p), 1);
        wrong_envelope.raw[0] = 0x82;
        wrong_envelope.cid = Cid::from_draft_sha512(&wrong_envelope.raw);
        let mut forged = page(&p.raw, &successor, &[1, 2]);
        *forged.last_mut().unwrap() ^= 1;
        let mut oversized = vec![0x81, 1];
        append(&mut oversized, &vec![0; MAX_POLICY_RECORD_BYTES + 1]);
        for frame in [
            forged,
            oversized,
            vec![0x81, 0x81, 0],
            page(&p.raw, &successor, &[1, 99]),
            page(&p.raw, &successor, &[1]),
            page(&p.raw, &skipped, &[1, 2]),
            page(&p.raw, &wrong_hash, &[1, 2]),
            page(&p.raw, &wrong_envelope, &[1, 2]),
        ] {
            inject(&f, OP_GET_POLICY_CHAIN, frame);
            malformed(client.get_policy_chain(&peer).await);
        }

        let head_frame = |signer| {
            let head = p.head(1, &p.cid, None, signer);
            let mut frame = vec![0x81];
            frame.extend(encode_signed_head(&head, &BOUNDS, DRAFT).unwrap());
            frame
        };
        let mut forged = head_frame(10);
        *forged.last_mut().unwrap() ^= 1;
        let mut trailing = head_frame(10);
        trailing.push(0);
        for frame in [
            forged,
            head_frame(99),
            trailing,
            vec![0x81; MAX_SIGNED_HEAD_RESPONSE_BYTES + 1],
        ] {
            inject(&f, OP_GET_SIGNED_HEAD, frame);
            malformed(client.get_signed_head(&peer, &before.policy_chain).await);
        }
        assert_eq!(host.collection_state(&p.id, &Verify).await.unwrap(), before);
    });
}

#[test]
fn heads_and_proofs_below_policy_min_head_seq_are_peer_faults() {
    run(async {
        let mut f = Fixture::new();
        f.genesis = Epoch::new(None, 5);
        let p = &f.genesis;
        let host = f.join().await;
        let before = host.collection_state(&p.id, &Verify).await.unwrap();
        let peer = PeerId::new("hostile");
        let client = client(&f, &p.id);

        let head_frame = |signer| {
            let head = p.head(4, &p.cid, None, signer);
            let mut frame = vec![0x81];
            frame.extend(encode_signed_head(&head, &BOUNDS, DRAFT).unwrap());
            frame
        };
        let mut forged = head_frame(10);
        *forged.last_mut().unwrap() ^= 1;
        for frame in [head_frame(10), forged, head_frame(99)] {
            inject(&f, OP_GET_SIGNED_HEAD, frame);
            malformed(client.get_signed_head(&peer, &before.policy_chain).await);
        }

        let bounds = ConflictBounds::DRAFT_DEFAULT;
        let mut targets = [p.cid.clone(), Cid::from_draft_sha256(b"rival")];
        targets.sort();
        let proof = collective_object::EquivocationProof::new(
            ConflictVersion::DRAFT_V1,
            p.head(4, &targets[0], None, 99),
            p.head(4, &targets[1], None, 99),
            &BOUNDS,
            &bounds,
            DRAFT,
        )
        .unwrap();
        let mut proof_frame = vec![0x81];
        proof_frame.extend(
            collective_object::encode_equivocation_proof(&proof, &BOUNDS, &bounds, DRAFT).unwrap(),
        );
        inject(&f, OP_GET_EQUIVOCATION_PROOF, proof_frame);
        malformed(
            client
                .get_equivocation_proof(&peer, &before.policy_chain, HeadPosition::new(0, 4))
                .await,
        );
        assert_eq!(host.collection_state(&p.id, &Verify).await.unwrap(), before);
    });
}

#[test]
fn unsupported_scheduled_format_stops_before_successor_decode_or_fork_classification() {
    run(async {
        let f = Fixture::new();
        let peer = PeerId::new("upgraded");
        let genesis = include_bytes!(
            "../../../../spec/vectors/draft-collection-v0/boundary/policy-genesis-schedules-future-object.bin"
        );
        let id = CollectionId::from_genesis_policy_bytes(
            CollectionIdVersion::DRAFT_V1,
            HashAlgorithm::DRAFT_SHA256,
            genesis,
            DRAFT,
        )
        .unwrap();
        let client = client(&f, &id);
        let host = f.host();
        let mut frame = vec![0x81, 1];
        append(&mut frame, genesis);
        inject(&f, OP_GET_POLICY_CHAIN, frame.clone());
        let valid = client.get_policy_chain(&peer).await.unwrap();
        valid.accept(&host, &Verify).await.unwrap();
        frame[1] = 2;
        append(&mut frame, b"future policy");
        append(&mut frame, b"future certificate");
        inject(&f, OP_GET_POLICY_CHAIN, frame);
        for err in [
            client.get_policy_chain(&peer).await.unwrap_err(),
            client
                .get_governance_conflict(&peer, &valid.verified, 1)
                .await
                .unwrap_err(),
        ] {
            assert!(matches!(
                err,
                CollectionPeerError::UnsupportedFormat(CollectionError::UnsupportedFormat {
                    id: 0x82,
                    ..
                })
            ));
            assert!(!err.should_penalize_peer());
        }
        assert_eq!(f.network.recorded_calls().len(), 2);
        let state = host.collection_state(&id, &Verify).await.unwrap();
        assert_eq!(state.policy_chain, valid.verified);
        assert!(state.governance_conflict.is_none());
    });
}

#[test]
fn proof_replies_must_match_the_requested_position_signers_and_ordered_raw_policies() {
    run(async {
        let mut f = Fixture::new();
        f.genesis = Epoch::with_keys(None, 1, 1, 10..=12);
        let p = &f.genesis;
        let host = f.join().await;
        let peer = PeerId::new("relay");
        let client = client(&f, &p.id);
        let bounds = ConflictBounds::DRAFT_DEFAULT;
        let first = p.head(5, &p.cid, None, 10);
        let second = p.head(5, &Cid::from_draft_sha256(b"rival"), None, 10);
        observe_conflict(&host, &[first, second]).await;
        let state = host.collection_state(&p.id, &Verify).await.unwrap();
        let HeadConflictClassification::Equivocation { proof, .. } = state.head_conflict.unwrap()
        else {
            panic!("expected publisher equivocation");
        };
        let mut frame = vec![0x81];
        frame.extend(
            collective_object::encode_equivocation_proof(&proof, &BOUNDS, &bounds, DRAFT).unwrap(),
        );
        inject(&f, OP_GET_EQUIVOCATION_PROOF, frame.clone());
        malformed(
            client
                .get_equivocation_proof(&peer, &state.policy_chain, HeadPosition::new(0, 6))
                .await,
        );
        *frame.last_mut().unwrap() ^= 1;
        inject(&f, OP_GET_EQUIVOCATION_PROOF, frame);
        malformed(
            client
                .get_equivocation_proof(&peer, &state.policy_chain, proof.position())
                .await,
        );

        let mut branches = [Epoch::new(Some(p), 1), Epoch::new(Some(p), 2)];
        branches.sort_by_key(|e| e.cid.clone());
        let [a, b] = branches;
        let fork = GovernanceForkConflict::new(
            ConflictVersion::DRAFT_V1,
            p.cid.clone(),
            vec![a.endorse(&[1]), b.endorse(&[2])],
            &BOUNDS,
            &bounds,
            DRAFT,
        )
        .unwrap();
        let mut frame = vec![0x81];
        append(
            &mut frame,
            &encode_governance_fork_conflict(&fork, &BOUNDS, &bounds, DRAFT).unwrap(),
        );
        append(&mut frame, &b.raw);
        append(&mut frame, &a.raw);
        inject(&f, OP_GET_GOVERNANCE_CONFLICT, frame);
        malformed(
            client
                .get_governance_conflict(&peer, &state.policy_chain, 1)
                .await,
        );

        let proof = PolicyEquivocationProof::new(
            ConflictVersion::DRAFT_V1,
            p.cid.clone(),
            a.endorse(&[1]),
            b.endorse(&[1]),
            &BOUNDS,
            &bounds,
            DRAFT,
        )
        .unwrap();
        let mut forged = encode_policy_equivocation_proof(&proof, &BOUNDS, &bounds, DRAFT).unwrap();
        *forged.last_mut().unwrap() ^= 1;
        let mut frame = vec![0x81];
        append(&mut frame, &forged);
        append(&mut frame, &a.raw);
        append(&mut frame, &b.raw);
        inject(&f, OP_GET_GOVERNANCE_CONFLICT, frame);
        malformed(
            client
                .get_governance_conflict(&peer, &state.policy_chain, 1)
                .await,
        );
    });
}

#[test]
fn private_endpoints_fail_closed_before_dial_or_unauthenticated_store_probes() {
    run(async {
        let f = Fixture::new();
        let peer = PeerId::new("member");
        let outsider = PeerId::new("uninvited");
        let p = &f.genesis;
        let scope = CollectionScope::private_community(p.id.clone(), [peer.clone()]);
        let rejected = CollectionPeerError::Transport(TransportError::Rejected);
        assert_eq!(
            Host::new_for_collection(
                HostConfig::new(outsider.clone()),
                f.capabilities(),
                scope.clone(),
                Arc::new(Verify),
            )
            .unwrap_err(),
            rejected
        );
        let host = Host::new_for_collection(
            HostConfig::new(peer.clone()).with_known_peers([outsider.clone()]),
            f.capabilities(),
            scope.clone(),
            Arc::new(Verify),
        )
        .unwrap();
        host.accept_policy_chain(&p.id, PolicyChainInput::genesis_only(&p.raw), &Verify)
            .await
            .unwrap();
        f.network.register_peer(peer.clone(), host.peer_handler());
        assert_eq!(
            host.peer_client()
                .get_policy_chain(&outsider)
                .await
                .unwrap_err(),
            rejected
        );
        assert_eq!(
            host.peer_client().get_object(&outsider, &p.cid).await,
            Err(PeerClientError::Transport(TransportError::Rejected))
        );
        let route = collective_host::recovery::RecoverySources {
            shard_id: collective_object::ShardId::from_cid(p.cid.clone()),
            record_cid: p.cid.clone(),
            metadata_peers: vec![outsider.clone()],
            fragment_peers: Default::default(),
        };
        assert_eq!(
            host.recovery(&route, Default::default())
                .read_source(0)
                .await,
            Err(collective_host::recovery::RecoveryFailure::Transport(
                TransportError::Rejected
            ))
        );
        let unscoped = PeerClient::new(f.network.clone());
        assert_eq!(
            unscoped.get_policy_chain(&peer).await.unwrap_err(),
            rejected
        );
        let durable = client(&f, &p.id).with_policy(FormatPolicy::DurableOnly);
        assert!(matches!(
            durable.get_policy_chain(&peer).await,
            Err(CollectionPeerError::UnsupportedFormat(_))
        ));
        let other = Epoch::new(None, 2);
        let state = host.collection_state(&p.id, &Verify).await.unwrap();
        assert_eq!(
            client(&f, &other.id)
                .get_signed_head(&peer, &state.policy_chain)
                .await
                .unwrap_err(),
            rejected
        );
        assert!(f.network.recorded_calls().is_empty());

        // No authenticated caller ID. Claiming the correct ID and scope in
        // the calling application cannot confer membership.
        for op in [
            collective_host::recovery::OP_GET_RECOVERY_RECORD,
            collective_host::recovery::OP_GET_RECOVERY_FRAGMENT,
        ] {
            let mut body = vec![PEER_WIRE_VERSION_DRAFT_V1];
            body.extend_from_slice(p.cid.as_canonical_bytes());
            if op == collective_host::recovery::OP_GET_RECOVERY_FRAGMENT {
                body.push(0);
            }
            assert_eq!(
                f.network
                    .request(&peer, op, body.into(), CallOptions::default())
                    .await,
                Err(TransportError::Rejected)
            );
        }
        assert_eq!(
            unscoped
                .with_collection_scope(scope, Arc::new(Verify))
                .get_policy_chain(&peer)
                .await
                .unwrap_err(),
            rejected
        );
        assert_eq!(
            client(&f, &p.id).get_object(&peer, &p.cid).await,
            Err(PeerClientError::Transport(TransportError::Rejected))
        );
        let authenticated =
            LoopbackPeerTransport::new(f.clock.clone()).with_local_peer(peer.clone());
        authenticated.register_peer(peer.clone(), host.peer_handler());
        let wrong_id = CollectionRequest::Policies { after: None }
            .encode(&other.id, DRAFT)
            .unwrap();
        for bytes in [
            wrong_id,
            vec![0x81; MAX_COLLECTION_REQUEST_BYTES + 1].into(),
        ] {
            assert_eq!(
                authenticated
                    .request(&peer, OP_GET_POLICY_CHAIN, bytes, CallOptions::default())
                    .await,
                Err(TransportError::Rejected)
            );
        }
    });
}
