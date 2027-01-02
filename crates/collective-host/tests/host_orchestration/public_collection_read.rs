//! The same byte transcripts run through the Rust peer client and the
//! independent public-collection-read-v1 verifier.

use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use collective_host::{
    HostConfig, HostPeerHandler, MAX_PUBLIC_RELEASE_REQUEST_BYTES, OP_ANNOUNCE_ROOT, OP_GET_OBJECT,
    OP_GET_POLICY_CHAIN, OP_GET_PUBLIC_RELEASE, OP_GET_SHARD_OBJECTS, OP_GET_SIGNED_HEAD,
    OP_HAS_OBJECT, OP_LIST_ROOTS, PeerClient, PeerClientError, PublicRelease, PublicReleaseError,
    PublicReleasePage, PublicReleaseReader, ShareLimits, ShareResource, is_control_operation,
    is_payload_operation,
};
use collective_object::public_collection::{
    Error, Failure, Outcome, Reader, Step, collection_id, decode_collection_id,
};
use collective_object::{
    Cid, CidVersion, CollectionId, FormatPolicy::DurableOnly, HashAlgorithm, HeadPosition,
    ObjectBounds, verify_and_decode_envelope,
};
use collective_runtime::{BoxFuture, CancellationToken, InstantNs};
use collective_storage::MemoryLocalStore;
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ClientRole, ContactScope, OperationId, PeerContext,
    PeerHandler, PeerId, PeerTransport, Permission, ScopedPeer, ServingRole, StreamOptions,
    TransportError, TransportKind,
};
use serde_json::Value;

use crate::harness::{ControllableStore, TestNet, block_on_ready, fixture, public_store};
use crate::sessions::Service;

const SUITE: &str = "public-collection-read-v1";
const LIMITS: ShareLimits = ShareLimits {
    max_request_bytes: 1024,
    max_response_bytes: ObjectBounds::PUBLIC_V1.max_raw_object_bytes,
    max_stream_bytes: 0,
    max_concurrent: 1,
};

fn manifest() -> Value {
    serde_json::from_slice(&fixture(SUITE, "manifest.json")).unwrap()
}

fn packet(group: &str, name: &str) -> Bytes {
    fixture(SUITE, &format!("{group}/{name}.bin"))
}

fn record(name: &str) -> Bytes {
    fixture("public-collection-v1", &format!("valid/{name}.bin"))
}

fn id() -> CollectionId {
    decode_collection_id(&record("binary-id"), DurableOnly).unwrap()
}

fn cid(raw: &[u8]) -> Cid {
    Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, raw).unwrap()
}

fn service(net: &TestNet, peer: &PeerId) -> Arc<Service> {
    Service::new(
        net.clock.clone(),
        ScopedPeer {
            scope: ContactScope::PublicDirect,
            role: ServingRole::Server,
            peer_id: peer.clone(),
        },
    )
}

struct Call {
    op: OperationId,
    request: Bytes,
    limit: usize,
    response: Result<Bytes, TransportError>,
}

impl Call {
    fn from_fixture(suite: &Value, name: &str) -> Self {
        let row = &suite["replies"][name];
        let key = row["request"].as_str().unwrap();
        let request = packet("requests", key);
        let (op, limit) = match suite["requests"][key]["tag"].as_u64() {
            Some(tag) => (
                OP_GET_PUBLIC_RELEASE,
                suite["bounds"]["replies"][tag as usize].as_u64().unwrap() as usize,
            ),
            None => (OP_GET_OBJECT, ObjectBounds::PUBLIC_V1.max_raw_object_bytes),
        };
        let response = match row["error"].as_str() {
            Some("NotFound") => Err(TransportError::NotFound),
            Some("Rejected") => Err(TransportError::Rejected),
            Some("Cancelled") => Err(TransportError::Cancelled),
            Some("Unreachable") => Err(TransportError::Unreachable),
            Some("Overloaded") => Err(TransportError::Overloaded),
            Some("TimedOut") => Err(TransportError::TimedOut),
            Some(other) => panic!("unexpected transport error: {other}"),
            None => Ok(row["object"]
                .as_str()
                .map_or_else(|| packet("replies", name), record)),
        };
        Self {
            op,
            request,
            limit,
            response,
        }
    }
}

#[derive(Default)]
struct Transcript(Mutex<VecDeque<Call>>);

impl PeerTransport for Transcript {
    fn request<'a>(
        &'a self,
        _: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        let call = self
            .0
            .lock()
            .unwrap()
            .pop_front()
            .expect("unsolicited request");
        assert_eq!(op, call.op);
        assert_eq!(payload, call.request);
        assert_eq!(opts.max_response_bytes, call.limit);
        assert!(opts.idempotent);
        Box::pin(async move { call.response })
    }

    fn open_stream<'a>(
        &'a self,
        _: &'a PeerId,
        _: OperationId,
        _: Bytes,
        _: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        panic!("public proofs do not use streams")
    }
}

fn result_label(result: &Result<Outcome, PublicReleaseError>) -> String {
    match result {
        Ok(outcome) => format!("{outcome:?}"),
        Err(PublicReleaseError::Conflict(outcome)) => format!("Conflict/{outcome:?}"),
        Err(PublicReleaseError::Proof(Failure(Step::Pin, Error::UnsupportedSchema(_)))) => {
            "PolicyGap/UnsupportedSchema".into()
        }
        Err(PublicReleaseError::Proof(failure)) => format!("{:?}/{:?}", failure.fault(), failure.1),
        Err(PublicReleaseError::Transport(error)) => format!("{error:?}"),
        Err(PublicReleaseError::UnsupportedVersion(_)) => "UnsupportedVersion".into(),
        Err(PublicReleaseError::Target(PeerClientError::IntegrityMismatch { .. })) => {
            "IntegrityMismatch".into()
        }
        Err(error) => panic!("{error}"),
    }
}

#[test]
fn independent_transcripts_check_every_request_outcome_floor_and_citation() {
    let suite = manifest();
    assert_eq!(suite["operation"], OP_GET_PUBLIC_RELEASE.as_str());
    assert!(is_control_operation(&OP_GET_PUBLIC_RELEASE));
    assert!(!is_payload_operation(&OP_GET_PUBLIC_RELEASE));
    let net = TestNet::new();
    let peer = PeerId::new("archive");
    for trace in suite["traces"].as_array().unwrap() {
        let name = &trace["id"];
        let collection = match trace["collection"].as_str().unwrap() {
            "genesis" => id(),
            "future-schema" => collection_id(
                &fixture("public-collection-v1", "boundary/future-schema.bin"),
                DurableOnly,
            )
            .unwrap(),
            other => collection_id(&record(other), DurableOnly).unwrap(),
        };
        let script = Arc::new(Transcript::default());
        let server = service(&net, &peer);
        let channel = block_on_ready(server.connect(
            None,
            collection.as_canonical_bytes(),
            script.clone(),
            false,
        ))
        .unwrap();
        let client = PeerClient::new(channel).with_policy(DurableOnly);
        let budget = trace["budget"].as_u64().unwrap_or(1 << 20) as usize;
        let mut reader = PublicReleaseReader::new(collection, budget).unwrap();
        for check in trace["checks"].as_array().unwrap() {
            script.0.lock().unwrap().extend(
                check["receive"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|key| Call::from_fixture(&suite, key.as_str().unwrap())),
            );
            let now = check["now"].as_str().unwrap_or("0").parse().unwrap();
            let minimum = check["minimum"].as_str().map(|text| {
                let (epoch, seq) = text.split_once(':').unwrap();
                HeadPosition::new(epoch.parse().unwrap(), seq.parse().unwrap())
            });
            let result = block_on_ready(client.get_public_release(
                &peer,
                &mut reader,
                now,
                minimum,
                &CancellationToken::new(),
            ));
            let label = result_label(&result);
            assert_eq!(check["expect"], label, "{name}: {check}");
            if let Err(error) = result {
                assert_eq!(
                    error.should_penalize_peer(),
                    label.starts_with("Peer/")
                        || matches!(label.as_str(), "MalformedResponse" | "IntegrityMismatch"),
                    "{name}: {check}"
                );
            }
            assert!(script.0.lock().unwrap().is_empty(), "{name}: {check}");
            let floor = reader
                .proof()
                .and_then(Reader::floor)
                .map(|p| format!("{}:{}", p.policy_seq, p.seq));
            assert_eq!(floor.as_deref(), check["floor"].as_str(), "{name}");
            let proven = reader.proof().and_then(Reader::proven);
            assert_eq!(
                proven.map(|h| Bytes::from(h.encode(DurableOnly).unwrap())),
                check["proven"].as_str().map(record),
                "{name}"
            );
            let root = reader.proof().and_then(Reader::proven_root);
            if let Some(head) = proven {
                let year = if head.publication_number == 1 {
                    1890
                } else {
                    1891
                };
                let directory =
                    fixture("public-history-v1", &format!("valid/directory-{year}.bin"));
                verify_and_decode_envelope(
                    root.unwrap(),
                    &directory,
                    &ObjectBounds::PUBLIC_V1,
                    DurableOnly,
                )
                .unwrap();
            } else {
                assert!(root.is_none());
            }
        }
    }
}

fn release(count: usize) -> PublicRelease {
    let steps = [
        (record("h1"), Some(record("p1"))),
        (record("h2"), Some(record("p2"))),
        (record("rotated"), None),
    ];
    let policies = [(record("rotate"), record("daily"))];
    PublicRelease::verify(
        id(),
        &record("genesis"),
        &policies[..usize::from(count == 3)],
        &steps[..count],
    )
    .unwrap()
}

#[test]
fn separately_confirmed_snapshots_serve_exact_pages_and_never_select_a_tree() {
    let suite = manifest();
    let net = TestNet::new();
    let peer = PeerId::new("publisher");
    let owner = public_store(31);
    let p1 = record("p1");
    let p2 = record("p2");
    let old = fixture("public-history-v1", "valid/directory-1890.bin");
    let new = fixture("public-history-v1", "valid/directory-1891.bin");
    let mut reader = PublicReleaseReader::new(id(), 1 << 20).unwrap();
    let cancel = CancellationToken::new();
    block_on_ready(async {
        for raw in [&p1, &p2, &old, &new] {
            owner
                .store()
                .put_object(&cid(raw), Arc::from(raw.as_ref()))
                .await
                .unwrap();
        }
        for (i, (responses, expected)) in [
            (&["base", "h1"][..], Outcome::Advance),
            (&["base", "h2", "prior-one"], Outcome::Advance),
            (
                &["more", "rotation", "rotated", "prior-two", "prior-one"],
                Outcome::Refresh,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let server = service(&net, &peer);
            let snapshot = release(i + 1);
            let approved = snapshot.head_hash().clone();
            let expected_id = snapshot.collection_id().clone();
            let calls: Vec<_> = responses
                .iter()
                .map(|name| Call::from_fixture(&suite, name))
                .collect();
            let pages: BTreeSet<_> = calls
                .iter()
                .map(|call| PublicReleasePage::decode(&call.request).unwrap().1)
                .collect();
            let objects = if i == 0 {
                vec![cid(&p1), cid(&old)]
            } else {
                vec![cid(&p1), cid(&p2)]
            };
            let host = net
                .host(
                    HostConfig::new(peer.clone()).with_policy(DurableOnly),
                    1,
                    owner.store(),
                )
                .with_public_release_share(server.listener.clone(), LIMITS, snapshot, move |call| {
                    assert!(call.caller.is_none());
                    assert_eq!(call.role, ClientRole::Reader);
                    let allowed = match call.resource {
                        ShareResource::PublicRelease {
                            collection,
                            head,
                            page,
                        } => {
                            call.operation == &OP_GET_PUBLIC_RELEASE
                                && collection == expected_id
                                && head == approved
                                && pages.contains(&page)
                        }
                        ShareResource::Object(key) => {
                            call.operation == &OP_GET_OBJECT && objects.contains(&key)
                        }
                        _ => false,
                    };
                    allowed.then(|| Permission {
                        until: InstantNs::MAX,
                        revoked: CancellationToken::new(),
                    })
                })
                .unwrap();
            net.transport
                .register_peer(peer.clone(), server.handler(host.peer_handler()));
            let channel = server
                .connect(
                    None,
                    id().as_canonical_bytes(),
                    net.transport.clone(),
                    false,
                )
                .await
                .unwrap();
            for call in calls {
                assert_eq!(
                    channel
                        .request(&peer, call.op, call.request, CallOptions::default())
                        .await,
                    call.response
                );
            }
            let client = PeerClient::new(channel).with_policy(DurableOnly);
            assert_eq!(
                client
                    .get_public_release(&peer, &mut reader, 0, None, &cancel)
                    .await,
                Ok(expected)
            );
            let root = reader.proof().unwrap().proven_root().unwrap();
            if i == 0 {
                assert_eq!(client.get_object(&peer, root).await.unwrap(), old);
            } else {
                assert_eq!(root, &cid(&new));
                assert_eq!(
                    client.get_object(&peer, root).await,
                    Err(PeerClientError::Transport(TransportError::Rejected))
                );
            }
            if i == 2 {
                let mut late = PublicReleaseReader::new(id(), 1 << 20).unwrap();
                assert_eq!(
                    client
                        .get_public_release(&peer, &mut late, 0, None, &cancel)
                        .await,
                    Ok(Outcome::Refresh)
                );
                assert_eq!(late.proof().unwrap().proven_root(), Some(root));
            }
            server.listener.withdraw();
        }
        assert_eq!(
            owner.store().get_object(&cid(&old)).await.unwrap().as_ref(),
            old.as_ref()
        );
    });
}

#[test]
fn exact_grants_isolate_pages_objects_and_other_operations_on_reuse() {
    let net = TestNet::new();
    let peer = PeerId::new("share");
    let server = service(&net, &peer);
    let store = Arc::new(ControllableStore::new(Arc::new(
        MemoryLocalStore::unlimited(),
    )));
    let denied = store.gate_get(cid(&record("p1")));
    let revoked = CancellationToken::new();
    let grant = Permission {
        until: InstantNs::MAX,
        revoked: revoked.clone(),
    };
    let host = net
        .host(
            HostConfig::new(peer.clone()).with_policy(DurableOnly),
            1,
            store,
        )
        .with_public_release_share(server.listener.clone(), LIMITS, release(2), move |call| {
            match call.resource {
                ShareResource::PublicRelease {
                    page: PublicReleasePage::Predecessor { .. },
                    ..
                } => None,
                ShareResource::PublicRelease { .. } => Some(grant.clone()),
                _ => None,
            }
        })
        .unwrap();
    let handler = server.handler(host.peer_handler());
    net.transport.register_peer(peer.clone(), handler.clone());
    let initial = packet("requests", "start");
    let ctx = PeerContext::new(TransportKind::Sim, CancellationToken::new());
    block_on_ready(async {
        let channel = server
            .connect(
                None,
                id().as_canonical_bytes(),
                net.transport.clone(),
                false,
            )
            .await
            .unwrap();
        let call = |op, request| channel.request(&peer, op, request, CallOptions::default());
        let rejected = Err(TransportError::Rejected);
        for name in manifest()["malformed"].as_object().unwrap().keys() {
            let bytes = packet("malformed", name);
            assert!(PublicReleasePage::decode(&bytes).is_err(), "{name}");
            assert_eq!(call(OP_GET_PUBLIC_RELEASE, bytes).await, rejected, "{name}");
        }
        assert_eq!(
            packet("requests", "last").len(),
            MAX_PUBLIC_RELEASE_REQUEST_BYTES
        );
        for name in ["multi", "next", "last", "rotated", "prior-one", "prior-two"] {
            let frame = packet("requests", name);
            let (collection, page) = PublicReleasePage::decode(&frame).unwrap();
            assert_eq!(page.encode(&collection).unwrap(), frame);
            assert_eq!(call(OP_GET_PUBLIC_RELEASE, frame).await, rejected, "{name}");
        }
        for op in [
            OP_GET_POLICY_CHAIN,
            OP_GET_SIGNED_HEAD,
            OP_HAS_OBJECT,
            OP_LIST_ROOTS,
            OP_ANNOUNCE_ROOT,
            OP_GET_SHARD_OBJECTS,
            OperationId::from_static("v1.object.put"),
        ] {
            assert_eq!(call(op, initial.clone()).await, rejected);
        }
        assert_eq!(
            channel
                .open_stream(
                    &peer,
                    OP_GET_PUBLIC_RELEASE,
                    initial.clone(),
                    StreamOptions::default()
                )
                .await
                .unwrap_err(),
            TransportError::Rejected
        );
        assert_eq!(
            call(OP_GET_OBJECT, packet("requests", "p1")).await,
            rejected
        );
        assert!(!denied.is_entered());
        let mut reader = PublicReleaseReader::new(id(), 1 << 20).unwrap();
        let client = PeerClient::new(channel.clone()).with_policy(DurableOnly);
        assert_eq!(
            client
                .get_public_release(&peer, &mut reader, 0, None, &CancellationToken::new())
                .await,
            Err(PublicReleaseError::Transport(TransportError::Rejected))
        );
        assert_eq!(
            reader.proof().unwrap().floor(),
            Some(HeadPosition::new(0, 2))
        );
        assert!(reader.proof().unwrap().proven().is_none());

        let held = handler
            .handle_request_reply(&ctx, OP_GET_PUBLIC_RELEASE, initial.clone())
            .await
            .unwrap();
        assert_eq!(
            call(OP_GET_PUBLIC_RELEASE, initial.clone()).await,
            Err(TransportError::Overloaded)
        );
        revoked.cancel();
        assert_eq!(held.check(), Err(TransportError::Cancelled));
        drop(held);
        assert!(channel.verified().check().is_ok());
        assert_eq!(
            call(OP_GET_PUBLIC_RELEASE, initial.clone()).await,
            Err(TransportError::Cancelled)
        );
    });
}

#[test]
fn no_address_only_draft_wrong_window_named_or_object_only_access() {
    let net = TestNet::new();
    let peer = PeerId::new("object-only");
    let server = service(&net, &peer);
    let owner = public_store(11);
    let host = net
        .host(
            HostConfig::new(peer.clone()).with_policy(DurableOnly),
            1,
            owner.store(),
        )
        .with_public_object_share(server.listener.clone(), LIMITS, |_| {
            panic!("not a CID request")
        })
        .unwrap();
    net.transport
        .register_peer(peer.clone(), server.handler(host.peer_handler()));
    let initial = packet("requests", "start");
    let mut reader = PublicReleaseReader::new(id(), 1 << 20).unwrap();
    let cancel = CancellationToken::new();
    let rejected = Err(PublicReleaseError::Transport(TransportError::Rejected));
    block_on_ready(async {
        assert_eq!(
            PeerClient::new(net.transport.clone())
                .with_policy(DurableOnly)
                .get_public_release(&peer, &mut reader, 0, None, &cancel)
                .await,
            rejected
        );
        let collection = id();
        let window = collection.as_canonical_bytes();
        for (tag, named) in [(b"other".as_slice(), false), (window, true)] {
            let channel = server
                .connect(None, tag, net.transport.clone(), named)
                .await
                .unwrap();
            let client = PeerClient::new(channel).with_policy(DurableOnly);
            assert_eq!(
                client
                    .get_public_release(&peer, &mut reader, 0, None, &cancel)
                    .await,
                rejected
            );
        }
        let channel = server
            .connect(None, window, net.transport.clone(), false)
            .await
            .unwrap();
        let draft = PeerClient::new(channel.clone());
        assert_eq!(
            draft
                .get_public_release(&peer, &mut reader, 0, None, &cancel)
                .await,
            rejected
        );
        let client = draft.with_policy(DurableOnly);
        cancel.cancel();
        assert_eq!(
            client
                .get_public_release(&peer, &mut reader, 0, None, &cancel)
                .await,
            Err(PublicReleaseError::Transport(TransportError::Cancelled))
        );
        assert!(net.transport.recorded_calls().is_empty());
        assert_eq!(
            channel
                .request(
                    &peer,
                    OP_GET_PUBLIC_RELEASE,
                    initial.clone(),
                    CallOptions::default()
                )
                .await,
            Err(TransportError::Rejected)
        );
        let preview = HostPeerHandler::new(MemoryLocalStore::unlimited());
        let ctx = PeerContext::new(TransportKind::Sim, CancellationToken::new());
        assert_eq!(
            preview
                .handle_request(&ctx, OP_GET_PUBLIC_RELEASE, initial)
                .await,
            Err(TransportError::Rejected)
        );
    });
}

#[test]
fn a_share_cannot_be_built_from_unsigned_gapped_or_local_only_records() {
    let one = record("p1");
    let wrong = fixture("public-collection-v1", "contextual/changed-target.bin");
    let local = fixture("public-history-v1", "valid/first.bin");
    for (raw, target, failure) in [
        (
            wrong,
            one,
            Failure(Step::Publisher, Error::InvalidSignature),
        ),
        (
            record("h2"),
            record("p2"),
            Failure(Step::Continuity, Error::MissingHead),
        ),
        (
            record("h1"),
            local,
            Failure(Step::Target, Error::CidMismatch),
        ),
    ] {
        assert_eq!(
            PublicRelease::verify(id(), &record("genesis"), &[], &[(raw, Some(target))]).err(),
            Some(PublicReleaseError::Proof(failure))
        );
    }
}
