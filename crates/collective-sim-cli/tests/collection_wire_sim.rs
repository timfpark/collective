//! Explicit, multi-hop pulls over real simulated transports. These are not
//! background discovery workloads and do not contribute scorecard samples.

#[path = "../../collective-transport/tests/support/sessions.rs"]
mod sessions;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use collective_host::{
    CollectionPeerError, CollectionScope, CollectionStateError, CollectionVerifier, CommitOptions,
    FetchedGovernanceConflict, HeadRejection, Host, HostCapabilities, HostConfig,
    OP_GET_SIGNED_HEAD, ObjectEncryption, PublishAccessEnvelope, ShareLimits, ShareResource,
    is_collection_control_operation, is_control_operation, is_payload_operation,
};
use collective_object::{
    Cid, CollectionBounds, CollectionError, CollectionId, CollectionIdVersion, CompressionCodec,
    ConflictBounds, EndorsementVersion, FormatPolicy, GovernanceForkConflict, GovernancePublicKey,
    GovernanceSignature, HashAlgorithm, HeadOrdering, HeadVersion, ObjectKey, PolicyChainInput,
    PolicyChainStep, PolicyConflictClassification, PolicyEndorsement, PublisherPublicKey,
    PublisherSignature, SignatureBytes, SignedHead, SignedHeadParams, VerifiedPolicyChain,
    decode_governance_fork_conflict, encode_signed_head, policy_endorsement_signing_transcript,
    signed_head_signing_transcript,
};
use collective_runtime::{BoxFuture, CancellationToken, DurationNs, InstantNs};
use collective_sim::{
    HostConfig as SimHostConfig, HostId, LinkProfile, NetworkProfile, SimConfig, SimPeerTransport,
    Simulator, TorCircuitProfile, TraceFingerprint,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ContactScope, OperationId, PeerId, PeerTransport,
    Permission, ReachabilityMode, RoutedSession, ScopedPeer, ServingRole, StreamOptions,
    TransportError,
};

const GENESIS: &[u8] = include_bytes!(
    "../../../spec/vectors/draft-collection-conflict-v0/fixtures/ctx-b-genesis-1of2-1of3.bin"
);
const POLICY_A: &[u8] =
    include_bytes!("../../../spec/vectors/draft-collection-conflict-v0/fixtures/ctx-b-p1a.bin");
const POLICY_B: &[u8] =
    include_bytes!("../../../spec/vectors/draft-collection-conflict-v0/fixtures/ctx-b-p1b.bin");
const FORK: &[u8] = include_bytes!(
    "../../../spec/vectors/draft-collection-conflict-v0/valid/governance-fork-conflict-1of2-default.bin"
);
const LOCAL_LABEL: &str = "local-pin-and-pending-tip";
const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const BOUNDS: CollectionBounds = CollectionBounds::DRAFT_DEFAULT;
const GOV: &[u8] = b"fixture-gov-sig-v1\0";
const PUB: &[u8] = b"fixture-pub-sig-v1\0";

// Use the role-separated signature convention of the published draft vectors.
struct Verify;

fn sign(domain: &[u8], key: &[u8], transcript: &[u8]) -> SignatureBytes {
    let digest = Cid::from_draft_sha256(&[domain, key, transcript].concat());
    SignatureBytes::from_slice(digest.digest(), &BOUNDS).unwrap()
}

impl CollectionVerifier for Verify {
    fn verify_governance(&self, key: &GovernancePublicKey, body: &[u8], sig: &[u8]) -> bool {
        sign(GOV, key.as_bytes(), body).as_bytes() == sig
    }

    fn verify_publisher(&self, key: &PublisherPublicKey, body: &[u8], sig: &[u8]) -> bool {
        sign(PUB, key.as_bytes(), body).as_bytes() == sig
    }
}

fn head(chain: &VerifiedPolicyChain, seq: u64, target: &Cid, issued: u64) -> SignedHead {
    let signer = chain.active_policy().publisher_keys().last().unwrap();
    let mut params = SignedHeadParams {
        head_version: HeadVersion::DRAFT_V1,
        collection_id: chain.collection_id().clone(),
        policy_seq: chain.active_policy_seq(),
        policy_cid: chain.active_policy_cid().clone(),
        seq,
        target_cid: target.clone(),
        prev_head_hash: None,
        history_index: None,
        issued_at: Some(issued),
        valid_until: None,
        publisher_signatures: vec![PublisherSignature {
            public_key: signer.clone(),
            signature: sign(PUB, signer.as_bytes(), &[]),
        }],
    };
    let draft = SignedHead::new(params.clone(), &BOUNDS, DRAFT).unwrap();
    params.publisher_signatures[0].signature = sign(
        PUB,
        signer.as_bytes(),
        &signed_head_signing_transcript(&draft),
    );
    SignedHead::new(params, &BOUNDS, DRAFT).unwrap()
}

struct Frame {
    from: PeerId,
    to: PeerId,
    op: OperationId,
    response: bool,
    bytes: Bytes,
}

#[derive(Clone)]
struct ObservedTransport {
    caller: PeerId,
    inner: SimPeerTransport,
    frames: Arc<Mutex<Vec<Frame>>>,
    sessions: BTreeMap<PeerId, RoutedSession>,
}

impl PeerTransport for ObservedTransport {
    fn scoped_session(
        &self,
        query: collective_transport::SessionQuery<'_>,
    ) -> Option<RoutedSession> {
        self.sessions.get(query.peer)?.scoped_session(query)
    }

    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            self.frames.lock().unwrap().push(Frame {
                from: self.caller.clone(),
                to: peer.clone(),
                op: op.clone(),
                response: false,
                bytes: payload.clone(),
            });
            let bytes = self.inner.request(peer, op.clone(), payload, opts).await?;
            self.frames.lock().unwrap().push(Frame {
                from: peer.clone(),
                to: self.caller.clone(),
                op,
                response: true,
                bytes: bytes.clone(),
            });
            Ok(bytes)
        })
    }

    fn open_stream<'a>(
        &'a self,
        _: &'a PeerId,
        _: OperationId,
        _: Bytes,
        _: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        panic!("collection control calls must not open streams")
    }
}

async fn pull_policy(receiver: &Host, source: &Host) -> VerifiedPolicyChain {
    let fetched = receiver
        .peer_client()
        .get_policy_chain(source.peer_id())
        .await
        .unwrap();
    fetched.accept(receiver, &Verify).await.unwrap();
    fetched.verified
}

async fn pull_head(
    receiver: &Host,
    source: &Host,
    chain: &VerifiedPolicyChain,
) -> Result<HeadOrdering, CollectionStateError> {
    let received = receiver
        .peer_client()
        .get_signed_head(source.peer_id(), chain)
        .await
        .unwrap();
    receiver
        .accept_head(chain.collection_id(), &received, &Verify)
        .await
}

fn endorsement_for<'a>(fork: &'a GovernanceForkConflict, raw: &[u8]) -> &'a PolicyEndorsement {
    fork.endorsements()
        .iter()
        .find(|cert| cert.policy_cid().verify_raw_bytes(raw).is_ok())
        .expect("fork must include the supplied policy")
}

async fn install_successor(host: &Host, raw: &[u8], endorsement: &PolicyEndorsement) {
    host.accept_policy_chain(
        endorsement.collection_id(),
        PolicyChainInput::new(
            GENESIS,
            &[PolicyChainStep {
                raw_policy_bytes: raw,
                endorsement,
            }],
        ),
        &Verify,
    )
    .await
    .unwrap();
}

async fn propagate_fork(
    origin: &Host,
    relay: &Host,
    reader: &Host,
    rival: &Host,
    chain: &VerifiedPolicyChain,
    fork: &GovernanceForkConflict,
) {
    let rival_cert = endorsement_for(fork, POLICY_B);
    install_successor(rival, POLICY_B, rival_cert).await;
    let id = chain.collection_id();
    for overlap in [false, true] {
        if overlap {
            // A later signature on B from A's steward escalates the same fork.
            let key = &endorsement_for(fork, POLICY_A).governance_signatures()[0].public_key;
            let cid = rival_cert.policy_cid();
            let transcript = policy_endorsement_signing_transcript(id, 1, cid);
            let cert = PolicyEndorsement::new(
                EndorsementVersion::DRAFT_V1,
                id.clone(),
                1,
                cid.clone(),
                vec![GovernanceSignature {
                    public_key: key.clone(),
                    signature: sign(GOV, key.as_bytes(), &transcript),
                }],
                &BOUNDS,
                DRAFT,
            )
            .unwrap();
            install_successor(rival, POLICY_B, &cert).await;
        }
        let competing = origin
            .peer_client()
            .get_policy_chain(rival.peer_id())
            .await
            .unwrap();
        assert_eq!(
            competing.accept(origin, &Verify).await,
            Err(CollectionStateError::GovernanceFrozen)
        );
        for (from, to) in [(origin, relay), (relay, reader)] {
            let evidence = to
                .peer_client()
                .get_governance_conflict(from.peer_id(), chain, 1)
                .await
                .unwrap();
            match &evidence {
                FetchedGovernanceConflict::Fork { conflict, .. } => {
                    assert!(!overlap);
                    assert_eq!(conflict, fork);
                }
                FetchedGovernanceConflict::Equivocation { proof, .. } => {
                    assert!(overlap);
                    assert_eq!(proof.overlapping_signers().len(), 1);
                }
            }
            evidence.accept(to, &Verify).await.unwrap();
            let state = to.collection_state(id, &Verify).await.unwrap();
            assert_eq!(state.policy_chain, *chain);
            assert_eq!(state.quarantined_governors.len(), usize::from(overlap));
            assert!(matches!(
                (overlap, state.governance_conflict.unwrap()),
                (false, PolicyConflictClassification::GovernanceFork { .. })
                    | (true, PolicyConflictClassification::Equivocation { .. })
            ));
            let blocked = head(
                chain,
                2,
                state.latest_verified_head.unwrap().target_cid(),
                105,
            );
            assert_eq!(
                to.accept_head(id, &blocked, &Verify).await,
                Err(CollectionStateError::GovernanceFrozen)
            );
        }
    }
}

async fn exercise(
    [origin, relay, reader, stale, outsider]: [Arc<Host>; 5],
    id: CollectionId,
    private: bool,
) -> (Vec<ObjectKey>, SignedHead) {
    origin
        .accept_policy_chain(&id, PolicyChainInput::genesis_only(GENESIS), &Verify)
        .await
        .unwrap();
    origin
        .set_collection_petname(LOCAL_LABEL, &id)
        .await
        .unwrap();
    let chain = pull_policy(&relay, &origin).await;
    pull_policy(&reader, &relay).await;
    pull_policy(&stale, &origin).await;

    let mut keys = Vec::new();
    let mut options = CommitOptions::new()
        .with_pin_roots(true)
        .with_local_tip_key(LOCAL_LABEL);
    let encryption = if private {
        let recipient = ObjectKey::from_array([0x5a; ObjectKey::RECOMMENDED_LEN]);
        options = options.with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            recipient.clone(),
        ]));
        keys.push(recipient);
        ObjectEncryption::Keyed
    } else {
        ObjectEncryption::Public
    };
    let data = origin
        .write_object(&[], b"an edition", CompressionCodec::NONE, encryption, true)
        .await
        .unwrap();
    let commit = origin
        .commit_edition(vec![], data.object_ref, "offline message", &options)
        .await
        .unwrap();
    if private {
        keys.push(commit.commit_ref.key().unwrap().clone());
        keys.push(commit.commit.data_root().key().unwrap().clone());
        assert_ne!(commit.target_cid(), commit.commit_ref.cid());
    }
    let target = commit.target_cid();
    let first = head(&chain, 1, target, 100);
    origin.accept_head(&id, &first, &Verify).await.unwrap();
    for (from, to) in [(&origin, &stale), (&origin, &relay), (&relay, &reader)] {
        assert_eq!(
            pull_head(to, from, &chain).await,
            Ok(HeadOrdering::Advances)
        );
    }
    assert!(origin.store().is_pinned(target).await.unwrap());
    assert!(!relay.store().is_pinned(target).await.unwrap());
    let latest = head(&chain, u64::MAX, target, 101);
    origin.accept_head(&id, &latest, &Verify).await.unwrap();
    assert_eq!(
        pull_head(&reader, &origin, &chain).await,
        Ok(HeadOrdering::Advances)
    );
    assert_eq!(
        pull_head(&reader, &stale, &chain).await,
        Err(CollectionStateError::Head(HeadRejection::Rollback {
            incoming: first.position(),
            floor: latest.position(),
        }))
    );
    let state = reader.collection_state(&id, &Verify).await.unwrap();
    assert_eq!(state.latest_verified_head.as_ref(), Some(&latest));
    assert!(state.active_readable_head.is_none());
    assert!(reader.tracked_roots().is_empty());
    assert_eq!(
        reader
            .resolve_collection_petname(LOCAL_LABEL)
            .await
            .unwrap(),
        None
    );

    let other = head(&chain, u64::MAX, target, 102);
    assert_eq!(
        origin.accept_head(&id, &other, &Verify).await,
        Err(CollectionStateError::Head(HeadRejection::Conflict))
    );
    // The relay never accepted either competing head at this position.
    for (from, to) in [(&origin, &relay), (&relay, &reader)] {
        let proof = to
            .peer_client()
            .get_equivocation_proof(from.peer_id(), &chain, latest.position())
            .await
            .unwrap();
        to.accept_equivocation_proof(&id, &proof, &Verify)
            .await
            .unwrap();
        assert_eq!(
            to.collection_state(&id, &Verify)
                .await
                .unwrap()
                .quarantined_publishers
                .len(),
            1
        );
    }
    assert_eq!(
        pull_head(&relay, &origin, &chain).await,
        Err(CollectionStateError::Head(HeadRejection::EpochFrozen))
    );

    // Policy A removes the third (equivocating) publisher.
    let fork =
        decode_governance_fork_conflict(FORK, &BOUNDS, &ConflictBounds::DRAFT_DEFAULT, DRAFT)
            .unwrap();
    install_successor(&origin, POLICY_A, endorsement_for(&fork, POLICY_A)).await;
    let rotated = pull_policy(&relay, &origin).await;
    let clean = head(&rotated, 1, target, 103);
    origin.accept_head(&id, &clean, &Verify).await.unwrap();
    assert_eq!(
        pull_head(&relay, &origin, &rotated).await,
        Ok(HeadOrdering::Advances)
    );
    assert_eq!(pull_policy(&reader, &relay).await, rotated);
    assert_eq!(
        pull_head(&reader, &relay, &rotated).await,
        Ok(HeadOrdering::Advances)
    );
    let old = reader
        .peer_client()
        .get_policy_chain(stale.peer_id())
        .await
        .unwrap();
    assert!(matches!(
        old.accept(&reader, &Verify).await,
        Err(CollectionStateError::Verification(
            CollectionError::PolicyRollback { .. }
        ))
    ));
    let state = reader.collection_state(&id, &Verify).await.unwrap();
    assert_eq!(state.latest_verified_head, Some(clean));
    assert!(state.quarantined_publishers.is_empty());

    propagate_fork(&origin, &relay, &reader, &stale, &rotated, &fork).await;

    // Even a probe with a known private ID and valid context cannot use a
    // Public Commons identity. Members must also refuse the reverse dial.
    let probe = outsider
        .peer_client()
        .get_policy_chain(origin.peer_id())
        .await;
    if private {
        let denied = CollectionPeerError::Transport(TransportError::Rejected);
        assert_eq!(probe.unwrap_err(), denied);
        for (local, remote) in [(&outsider, &origin), (&reader, &outsider)] {
            let client = local.peer_client();
            let peer = remote.peer_id();
            assert_eq!(
                client.get_signed_head(peer, &rotated).await.unwrap_err(),
                denied
            );
            assert_eq!(
                client
                    .get_equivocation_proof(peer, &rotated, latest.position())
                    .await
                    .unwrap_err(),
                denied
            );
            assert_eq!(
                client
                    .get_governance_conflict(peer, &rotated, 1)
                    .await
                    .unwrap_err(),
                denied
            );
        }
    } else {
        assert_eq!(probe.unwrap().verified, rotated);
    }
    (keys, first)
}

fn run(private: bool) -> TraceFingerprint {
    let (profile, reachability) = if private {
        (
            NetworkProfile::tor(LinkProfile::home_broadband(), TorCircuitProfile::default()),
            ReachabilityMode::TorEnabled,
        )
    } else {
        (
            NetworkProfile::institutional_fiber(),
            ReachabilityMode::PublicDirect,
        )
    };
    let mut sim = Simulator::new(SimConfig::new(101).with_default_network_profile(profile));
    let id = CollectionId::from_genesis_policy_bytes(
        CollectionIdVersion::DRAFT_V1,
        HashAlgorithm::DRAFT_SHA256,
        GENESIS,
        DRAFT,
    )
    .unwrap();
    let pool: BTreeSet<_> = (0..4).map(|i| HostId::new(i).to_peer_id()).collect();
    let frames = Arc::new(Mutex::new(Vec::new()));
    let endpoints: [_; 5] = std::array::from_fn(|i| {
        let ctx = sim
            .add_host(
                SimHostConfig::new(4 * 1024 * 1024)
                    .with_network_profile(profile)
                    .with_reachability(reachability),
            )
            .unwrap();
        let scope = if private && i < 4 {
            ContactScope::Private(7)
        } else {
            ContactScope::PublicDirect
        };
        let server = ScopedPeer {
            scope,
            role: ServingRole::Server,
            peer_id: ctx.peer_id().clone(),
        };
        let service = sessions::Service::new(ctx.clock_arc(), server);
        (ctx, service)
    });
    let log = frames.clone();
    let (keys, first) = sim
        .block_on(async move {
            let mut hosts = Vec::new();
            for (ctx, service) in &endpoints {
                let pool = service.listener.server().scope;
                let mut transport = ObservedTransport {
                    caller: ctx.peer_id().clone(),
                    inner: ctx.transport().clone(),
                    frames: log.clone(),
                    sessions: BTreeMap::new(),
                };
                let wire = Arc::new(transport.clone());
                for (remote, other) in &endpoints {
                    if ctx.peer_id() != remote.peer_id() && other.listener.server().scope == pool {
                        let channel = other
                            .connect(
                                Some(ctx.peer_id().clone()),
                                id.as_canonical_bytes(),
                                wire.clone(),
                                true,
                            )
                            .await
                            .unwrap();
                        transport.sessions.insert(remote.peer_id().clone(), channel);
                    }
                }
                let scope = CollectionScope::new(id.clone(), pool)
                    .with_share(
                        service.listener.clone(),
                        ShareLimits {
                            max_request_bytes: 4096,
                            max_response_bytes: 4 * 1024 * 1024,
                            max_stream_bytes: 0,
                            max_concurrent: 1,
                        },
                        |request| {
                            matches!(request.resource, ShareResource::Collection(_)).then(|| {
                                Permission {
                                    until: InstantNs(DurationNs::from_hours(1).0),
                                    revoked: CancellationToken::new(),
                                }
                            })
                        },
                    )
                    .unwrap();
                let host = Host::new_for_collection(
                    HostConfig::new(ctx.peer_id().clone())
                        .with_known_peers((0..5).map(|i| HostId::new(i).to_peer_id())),
                    HostCapabilities::new(
                        ctx.clock_arc(),
                        ctx.rng_source_arc(),
                        ctx.tasks().child_group(),
                        Arc::new(transport),
                        ctx.store_arc(),
                    ),
                    scope,
                    Arc::new(Verify),
                )
                .unwrap();
                assert!(ctx.register_handler(service.handler(host.peer_handler())));
                hosts.push(host);
            }
            exercise(hosts.try_into().unwrap(), id, private).await
        })
        .unwrap();
    let frames = frames.lock().unwrap();
    let mut seen = BTreeSet::new();
    let mut first_sources = BTreeSet::new();
    let mut expected_first = vec![0x81];
    expected_first.extend(encode_signed_head(&first, &BOUNDS, DRAFT).unwrap());
    let mut outsider_private_leak_count = 0;
    let mut wire_key_or_pin_leak_count = 0;
    for frame in frames.iter() {
        assert!(is_collection_control_operation(&frame.op) && is_control_operation(&frame.op));
        assert!(!is_payload_operation(&frame.op));
        seen.insert(frame.op.clone());
        if private && pool.contains(&frame.from) && !pool.contains(&frame.to) {
            outsider_private_leak_count += 1;
        }
        let contains = |value: &[u8]| frame.bytes.windows(value.len()).any(|w| w == value);
        if keys.iter().any(|key| contains(key.as_bytes())) || contains(LOCAL_LABEL.as_bytes()) {
            wire_key_or_pin_leak_count += 1;
        }
        // A pinned origin and a relay without the target must serve an
        // identical head, with no extra local pin or retention flags.
        if frame.op == OP_GET_SIGNED_HEAD && frame.response && frame.bytes == expected_first {
            first_sources.insert(frame.from.clone());
        }
    }
    for i in [0, 1] {
        if !first_sources.contains(&HostId::new(i).to_peer_id()) {
            wire_key_or_pin_leak_count += 1;
        }
    }
    assert_eq!(seen.len(), 4);
    assert_eq!(outsider_private_leak_count, 0);
    assert_eq!(wire_key_or_pin_leak_count, 0);
    let transmitted: u64 = (0..5)
        .map(|i| sim.host_network_telemetry(HostId::new(i)).unwrap().tx_bytes)
        .sum();
    assert_eq!(
        frames.iter().map(|f| f.bytes.len() as u64).sum::<u64>(),
        transmitted
    );
    if private {
        let outsider = sim.host_network_telemetry(HostId::new(4)).unwrap();
        assert_eq!(outsider.requests_received, 0);
        assert_eq!(outsider.rx_bytes, 0);
    }
    sim.trace_fingerprint()
}

#[test]
fn public_heads_proofs_and_rotation_replay_on_direct_links() {
    assert_eq!(run(false), run(false));
}

#[test]
fn private_pool_replays_on_tor_without_outsider_or_key_leaks() {
    assert_eq!(run(true), run(true));
}
