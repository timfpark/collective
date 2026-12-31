//! Public object read v1 through the host, session and in-memory transport contracts.

#[path = "../../../collective-transport/tests/support/sessions.rs"]
mod sessions;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::recovery::{OP_GET_RECOVERY_FRAGMENT, OP_GET_RECOVERY_RECORD};
use collective_host::{
    FetchAndStoreError, GetObjectRequest, Host, HostCapabilities, HostConfig, HostPeerHandler,
    MAX_GET_OBJECT_REQUEST_BYTES, MIN_GET_OBJECT_REQUEST_BYTES, OP_ANNOUNCE_ROOT, OP_GET_OBJECT,
    OP_GET_POLICY_CHAIN, OP_GET_SHARD_OBJECTS, OP_GET_SIGNED_HEAD, OP_HAS_OBJECT, OP_LIST_ROOTS,
    PEER_WIRE_VERSION_PUBLIC_V1, PeerClient, PeerClientError, PeerWireError, ShareLimits,
    ShareResource, encode_get_object_request_with_policy,
};
use collective_object::{Cid, FormatPolicy, ObjectBounds};
use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20RngSource, DurationNs, InstantNs, TaskGroup,
};
use collective_storage::protection::scripted::{ScriptedEntropy, ScriptedKeyProvider};
use collective_storage::{LocalStore, MemoryLocalStore, ProtectedMemoryStore};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ContactScope, FaultAction, OperationId, PeerContext,
    PeerHandler, PeerId, PeerTransport, Permission, RoutedSession, ScopedPeer, ServingRole,
    StreamOptions, TransportError, TransportKind,
};
use serde_json::Value;

use crate::harness::{ControllableStore, TestNet, block_on_ready};

const DURABLE: FormatPolicy = FormatPolicy::DurableOnly;
const SUITE: &str = "public-object-read-v1";

fn fixture(suite: &str, file: &str) -> Bytes {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/vectors")
        .join(suite)
        .join(file);
    fs::read(path).expect(file).into()
}

fn manifest() -> Value {
    serde_json::from_slice(&fixture(SUITE, "manifest.json")).unwrap()
}

fn target(row: &Value) -> Cid {
    Cid::from_text_with_policy(row["cid"].as_str().unwrap(), DURABLE).unwrap()
}

fn public_store(seed: u64) -> ProtectedMemoryStore {
    let keys = Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(seed)));
    let owner = ProtectedMemoryStore::with_policy(8 << 20, keys, DURABLE);
    owner.create().unwrap();
    owner
}

fn share(
    net: &TestNet,
    store: Arc<dyn LocalStore>,
    approved: BTreeSet<Cid>,
    revoked: CancellationToken,
) -> (Host, RoutedSession) {
    let peer = PeerId::new("archive");
    let service = sessions::Service::new(
        net.clock.clone(),
        ScopedPeer {
            scope: ContactScope::PublicDirect,
            role: ServingRole::Server,
            peer_id: peer.clone(),
        },
    );
    let limits = ShareLimits {
        max_request_bytes: 1024,
        max_response_bytes: ObjectBounds::PUBLIC_V1.max_raw_object_bytes,
        max_stream_bytes: 0,
        max_concurrent: 1,
    };
    let grant = Permission {
        until: InstantNs(1_000_000_000),
        revoked,
    };
    let host = net
        .host(HostConfig::new(peer.clone()).with_policy(DURABLE), 1, store)
        .with_public_object_share(service.listener.clone(), limits, move |call| {
            assert!(call.caller.is_none());
            assert_eq!(call.operation, &OP_GET_OBJECT);
            let ShareResource::Object(cid) = call.resource else {
                panic!("not an object read")
            };
            approved.contains(&cid).then(|| grant.clone())
        })
        .unwrap();
    net.transport
        .register_peer(peer, service.handler(host.peer_handler()));
    let channel =
        block_on_ready(service.connect(None, b"test-window", net.transport.clone(), false))
            .unwrap();
    (host, channel)
}

#[test]
fn public_frames_fetch_exact_frozen_bytes_then_hit_only_the_local_cache() {
    let suite = manifest();
    assert_eq!(suite["operation"], OP_GET_OBJECT.as_str());
    assert_eq!(
        suite["wire_version"],
        format!("{PEER_WIRE_VERSION_PUBLIC_V1:02x}")
    );
    assert_eq!(
        suite["bounds"],
        serde_json::json!({
            "min_request_bytes": MIN_GET_OBJECT_REQUEST_BYTES,
            "max_request_bytes": MAX_GET_OBJECT_REQUEST_BYTES,
            "max_response_bytes": ObjectBounds::PUBLIC_V1.max_raw_object_bytes,
            "max_links": ObjectBounds::PUBLIC_V1.max_links,
        })
    );
    let cases = suite["valid"]
        .as_array()
        .unwrap()
        .iter()
        .chain(suite["boundary"].as_array().unwrap());
    let net = TestNet::new();
    let archive = public_store(1);
    let cache = public_store(2);
    let (server, channel) = share(
        &net,
        archive.store(),
        cases.clone().map(target).collect(),
        CancellationToken::new(),
    );
    let peer = server.peer_id();
    let reader = Host::new(
        HostConfig::new(PeerId::new("reader"))
            .with_policy(DURABLE)
            .with_known_peers([peer.clone()]),
        HostCapabilities::new(
            net.clock.clone(),
            Arc::new(ChaCha20RngSource::new(2)),
            TaskGroup::new(net.spawner.clone()),
            Arc::new(channel.clone()),
            cache.store(),
        ),
    );
    block_on_ready(async {
        for row in cases {
            let file = row["file"].as_str().unwrap();
            let frame = fixture(SUITE, file);
            let cid = target(row);
            let request = GetObjectRequest::decode_with_policy(&frame, DURABLE).unwrap();
            assert_eq!(request.cid(), &cid, "{file}");
            assert_eq!(
                encode_get_object_request_with_policy(&request, DURABLE).unwrap(),
                frame,
                "{file}"
            );
            assert!(GetObjectRequest::decode(&frame).is_err(), "{file}");
            if row["expected_error"] == "NotFound" {
                assert_eq!(
                    channel
                        .request(peer, OP_GET_OBJECT, frame, CallOptions::default())
                        .await,
                    Err(TransportError::NotFound),
                    "{file}"
                );
                let calls = net.calls_for(peer);
                assert!(matches!(
                    reader.peer_client().get_object(peer, &cid).await,
                    Err(PeerClientError::UnverifiableCid(_))
                ));
                assert_eq!(net.calls_for(peer), calls);
                continue;
            }
            let raw = fixture("public-object-v1", row["response"].as_str().unwrap());
            server
                .store()
                .put_object(&cid, Arc::from(raw.as_ref()))
                .await
                .unwrap();
            let calls = net.calls_for(peer);
            let remote = reader.fetch_object_bytes(&cid).await.unwrap();
            assert_eq!(remote.telemetry.remote_fetches, 1);
            assert_eq!(remote.raw_bytes(), raw.as_ref(), "{file}");
            let local = reader.fetch_object_bytes(&cid).await.unwrap();
            assert_eq!(local.telemetry.local_hits, 1);
            assert_eq!(local.raw_bytes(), raw.as_ref(), "{file}");
            assert_eq!(local.links(), remote.links());
            assert_eq!(net.calls_for(peer), calls + 1);
        }
    });
}

#[test]
fn malformed_frames_other_operations_and_mixed_profiles_are_rejected() {
    let net = TestNet::new();
    let owner = public_store(1);
    let suite = manifest();
    let cid = target(&suite["valid"][0]);
    let (host, channel) = share(
        &net,
        owner.store(),
        BTreeSet::from([cid.clone()]),
        CancellationToken::new(),
    );
    let peer = host.peer_id();
    let frame = fixture(SUITE, "valid/leaf.bin");
    let draft = fixture(SUITE, "malformed/draft-frame.bin");
    assert!(GetObjectRequest::decode(&draft).is_ok());
    let mixed = GetObjectRequest::new(cid);
    assert!(GetObjectRequest::decode(&mixed.encode()).is_err());
    assert!(encode_get_object_request_with_policy(&mixed, FormatPolicy::AllowDraft).is_err());

    let ctx = PeerContext::new(TransportKind::Sim, CancellationToken::new());
    let preview = HostPeerHandler::new(MemoryLocalStore::unlimited());
    let unshared = HostPeerHandler::new(owner.store()).with_policy(DURABLE);
    block_on_ready(async {
        for handler in [
            &preview as &dyn PeerHandler,
            &unshared,
            host.peer_handler().as_ref(),
        ] {
            assert_eq!(
                handler
                    .handle_request(&ctx, OP_GET_OBJECT, frame.clone())
                    .await,
                Err(TransportError::Rejected)
            );
        }
        for row in suite["malformed"].as_array().unwrap() {
            let file = row["file"].as_str().unwrap();
            let bytes = fixture(SUITE, file);
            let code = match GetObjectRequest::decode_with_policy(&bytes, DURABLE).unwrap_err() {
                PeerWireError::TooLarge { .. } => "TooLarge",
                PeerWireError::UnsupportedVersion { .. } => "UnsupportedVersion",
                PeerWireError::DraftNotAllowed { .. } => "DraftNotAllowed",
                PeerWireError::MalformedEncoding { .. } => "MalformedEncoding",
            };
            assert_eq!(row["expected_error"], code, "{file}");
            assert_eq!(
                channel
                    .request(peer, OP_GET_OBJECT, bytes, CallOptions::default())
                    .await,
                Err(TransportError::Rejected),
                "{file}"
            );
        }
        for op in [
            OP_HAS_OBJECT,
            OP_LIST_ROOTS,
            OP_ANNOUNCE_ROOT,
            OP_GET_POLICY_CHAIN,
            OP_GET_SIGNED_HEAD,
            OP_GET_RECOVERY_RECORD,
            OP_GET_RECOVERY_FRAGMENT,
            OperationId::from_static("v1.object.put"),
        ] {
            assert_eq!(
                channel
                    .request(peer, op, frame.clone(), CallOptions::default())
                    .await,
                Err(TransportError::Rejected)
            );
        }
        for op in [OP_GET_OBJECT, OP_GET_SHARD_OBJECTS] {
            assert_eq!(
                channel
                    .open_stream(peer, op, frame.clone(), StreamOptions::default())
                    .await
                    .unwrap_err(),
                TransportError::Rejected
            );
        }
        assert!(host.store().list_object_cids().await.unwrap().is_empty());
    });
}

#[test]
fn reject_bad_replies_before_caching_and_distinguish_peer_from_post_cid_faults() {
    let net = TestNet::new();
    let cache = public_store(2);
    let peer = PeerId::new("bad-reply");
    let client = PeerClient::new(net.transport.clone()).with_policy(DURABLE);
    block_on_ready(async {
        for row in manifest()["invalid_responses"].as_array().unwrap() {
            let file = row["response"].as_str().unwrap();
            let raw = fixture("public-object-v1", file);
            net.transport.inject_next_fault(
                Some(peer.clone()),
                Some(OP_GET_OBJECT),
                FaultAction::ReturnBytes(raw),
            );
            let err = client
                .get_object_into_store(&cache.store(), &peer, &target(row))
                .await
                .unwrap_err();
            let FetchAndStoreError::Peer(error) = err else {
                panic!("reached storage: {file}")
            };
            let code = match error {
                PeerClientError::IntegrityMismatch { .. } => "IntegrityMismatch",
                PeerClientError::Transport(TransportError::MalformedResponse) => {
                    "MalformedResponse"
                }
                PeerClientError::UnknownEnvelopeVersion { .. } => "UnknownEnvelopeVersion",
                PeerClientError::InvalidEnvelope(_) => "InvalidEnvelope",
                _ => panic!("{file}: {error:?}"),
            };
            assert_eq!(row["expected_error"], code, "{file}");
            assert_eq!(
                error.should_penalize_peer(),
                row["fault"] == "Peer",
                "{file}"
            );
            assert_eq!(
                error.is_post_cid_error(),
                row["fault"] == "PostCid",
                "{file}"
            );
            assert!(cache.store().list_object_cids().await.unwrap().is_empty());
        }
    });
}

#[test]
fn check_the_exact_grant_before_lookup_and_interrupt_pending_reads_on_reuse() {
    let net = TestNet::new();
    let store = Arc::new(ControllableStore::new(Arc::new(
        MemoryLocalStore::unlimited(),
    )));
    let suite = manifest();
    let allowed = target(&suite["valid"][0]);
    let denied = target(&suite["valid"][1]);
    let denied_lookup = store.gate_get(denied.clone());
    let revoked = CancellationToken::new();
    let (host, channel) = share(
        &net,
        store.clone(),
        BTreeSet::from([allowed.clone()]),
        revoked.clone(),
    );
    let peer = host.peer_id();
    let client = PeerClient::new(channel).with_policy(DURABLE);
    let get = |cid| client.get_object(peer, cid);
    assert_eq!(
        block_on_ready(get(&denied)),
        Err(PeerClientError::Transport(TransportError::Rejected))
    );
    assert!(!denied_lookup.is_entered());

    store.override_get(allowed.clone(), Arc::from(b"wrong local bytes".as_slice()));
    assert_eq!(
        block_on_ready(get(&allowed)),
        Err(PeerClientError::Transport(TransportError::NotFound))
    );
    let mut cx = Context::from_waker(Waker::noop());
    let timeout = DurationNs::from_millis(10);
    let opts = client.default_call_options().with_timeout(timeout);
    let first = store.gate_get(allowed.clone());
    let mut timed = pin!(client.get_object_with_options(peer, &allowed, opts));
    assert!(timed.as_mut().poll(&mut cx).is_pending());
    assert!(first.is_entered());
    net.clock.advance(timeout);
    assert_eq!(
        timed.as_mut().poll(&mut cx),
        Poll::Ready(Err(PeerClientError::Transport(TransportError::TimedOut)))
    );

    let second = store.gate_get(allowed.clone());
    let mut next = pin!(get(&allowed));
    assert!(next.as_mut().poll(&mut cx).is_pending());
    assert!(second.is_entered());
    assert_eq!(
        block_on_ready(get(&allowed)),
        Err(PeerClientError::Transport(TransportError::Overloaded))
    );
    revoked.cancel();
    let cancelled = Err(PeerClientError::Transport(TransportError::Cancelled));
    assert_eq!(next.as_mut().poll(&mut cx), Poll::Ready(cancelled.clone()));
    assert_eq!(block_on_ready(get(&allowed)), cancelled);
}

struct BackpressuredTransport {
    peer: PeerId,
    handler: Arc<dyn PeerHandler>,
    pause_next: Mutex<Option<CancellationToken>>,
    delivered: Arc<Mutex<Vec<u8>>>,
}

impl PeerTransport for BackpressuredTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if peer != &self.peer {
                return Err(TransportError::Unreachable);
            }
            let ctx = PeerContext::new(TransportKind::DirectTcp, opts.cancel.child_token());
            let reply = self.handler.handle_request_reply(&ctx, op, payload).await?;
            let pause = self.pause_next.lock().unwrap().take();
            let deliver = async {
                let bytes = reply.bytes();
                let split = pause
                    .as_ref()
                    .map_or(bytes.len(), |_| bytes.len().saturating_sub(1).max(1));
                reply.check()?;
                self.delivered
                    .lock()
                    .unwrap()
                    .extend_from_slice(&bytes[..split]);
                if let Some(release) = pause {
                    release.cancelled().await;
                }
                if split < bytes.len() {
                    reply.check()?;
                    self.delivered
                        .lock()
                        .unwrap()
                        .extend_from_slice(&bytes[split..]);
                }
                Ok(bytes.clone())
            };
            let result = match reply.validity() {
                Some(validity) => validity.guard(deliver).await,
                None => deliver.await,
            };
            drop(reply);
            result
        })
    }

    fn open_stream<'a>(
        &'a self,
        _: &'a PeerId,
        _: OperationId,
        _: Bytes,
        _: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}

#[test]
fn backpressured_reply_holds_slot_and_stops_on_cid_grant_revocation() {
    let net = TestNet::new();
    let archive = public_store(3);
    let suite = manifest();
    let first_row = &suite["valid"][0];
    let second_row = &suite["valid"][1];
    let first_cid = target(first_row);
    let second_cid = target(second_row);
    let first_raw = fixture("public-object-v1", first_row["response"].as_str().unwrap());
    let second_raw = fixture("public-object-v1", second_row["response"].as_str().unwrap());
    assert!(first_raw.len() > 1);
    block_on_ready(async {
        archive
            .store()
            .put_object(&first_cid, Arc::from(first_raw.as_ref()))
            .await
            .unwrap();
        archive
            .store()
            .put_object(&second_cid, Arc::from(second_raw.as_ref()))
            .await
            .unwrap();
    });

    let peer = PeerId::new("archive");
    let service = sessions::Service::new(
        net.clock.clone(),
        ScopedPeer {
            scope: ContactScope::PublicDirect,
            role: ServingRole::Server,
            peer_id: peer.clone(),
        },
    );
    let limits = ShareLimits {
        max_request_bytes: 1024,
        max_response_bytes: ObjectBounds::PUBLIC_V1.max_raw_object_bytes,
        max_stream_bytes: 0,
        max_concurrent: 1,
    };
    let first_revoked = CancellationToken::new();
    let second_revoked = CancellationToken::new();
    let grants = BTreeMap::from([
        (first_cid.clone(), first_revoked.clone()),
        (second_cid.clone(), second_revoked),
    ]);
    let host = net
        .host(
            HostConfig::new(peer.clone()).with_policy(DURABLE),
            1,
            archive.store(),
        )
        .with_public_object_share(service.listener.clone(), limits, move |call| {
            let ShareResource::Object(cid) = call.resource else {
                panic!("not an object read")
            };
            grants.get(&cid).map(|revoked| Permission {
                until: InstantNs(1_000_000_000),
                revoked: revoked.clone(),
            })
        })
        .unwrap();

    let delivered = Arc::new(Mutex::new(Vec::new()));
    let pause = CancellationToken::new();
    let transport = Arc::new(BackpressuredTransport {
        peer: peer.clone(),
        handler: service.handler(host.peer_handler()),
        pause_next: Mutex::new(Some(pause.clone())),
        delivered: Arc::clone(&delivered),
    });
    let channel =
        block_on_ready(service.connect(None, b"backpressure-window", transport, false)).unwrap();
    let client = PeerClient::new(channel.clone()).with_policy(DURABLE);

    let mut cx = Context::from_waker(Waker::noop());
    let mut first = pin!(client.get_object(&peer, &first_cid));
    assert!(first.as_mut().poll(&mut cx).is_pending());

    // Lookup completed and a partial prefix was delivered, but the last byte
    // is still blocked on backpressure while the single concurrency slot stays held.
    let delivered_before_revoke = delivered.lock().unwrap().len();
    assert!(delivered_before_revoke > 0);
    assert!(delivered_before_revoke < first_raw.len());
    assert_eq!(
        block_on_ready(client.get_object(&peer, &second_cid)),
        Err(PeerClientError::Transport(TransportError::Overloaded))
    );

    // Revoke only the first CID's grant while keeping the verified session alive.
    first_revoked.cancel();
    assert!(channel.verified().check().is_ok());
    assert_eq!(
        first.as_mut().poll(&mut cx),
        Poll::Ready(Err(PeerClientError::Transport(TransportError::Cancelled)))
    );

    // Clearing backpressure delivers no additional bytes for the revoked reply.
    pause.cancel();
    assert_eq!(delivered.lock().unwrap().len(), delivered_before_revoke);

    // The single concurrency slot is released and the still-valid session can
    // fetch another permitted CID, while the revoked CID stays cancelled.
    assert_eq!(
        block_on_ready(client.get_object(&peer, &second_cid)),
        Ok(second_raw)
    );
    assert_eq!(
        block_on_ready(client.get_object(&peer, &first_cid)),
        Err(PeerClientError::Transport(TransportError::Cancelled))
    );
}
