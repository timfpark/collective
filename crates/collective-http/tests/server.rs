use std::collections::BTreeMap;
use std::sync::Arc;
use std::task::Poll;

use collective_http::{serve_connection, wire};
use collective_runtime::{
    BoxFuture, CancellationToken, DurationNs, InstantNs, ManualClock, Semaphore,
};
use collective_transport::{
    AcceptedStream, BoxChunkStream, Bytes, ChannelBinding, ClientIdentity, ClientRole, ContactBody,
    ContactEndpoint, ContactLimits, ContactPurpose, ContactRecord, ContactRevision, ContactRoutes,
    ContactScope, ContactTimeNs, ContactVerifier, DEFAULT_CALL_TIMEOUT, DEFAULT_MAX_REQUEST_BYTES,
    DEFAULT_MAX_RESPONSE_BYTES, EndpointDescriptor, Freshness, OperationId, PeerContext,
    PeerHandler, PeerId, Permission, ProofDirection, RequestReply, RoutingPolicy, ScopedPeer,
    ServingRole, SessionAcceptor, SessionBinding, SessionPolicy, SessionProofs, SessionVerifier,
    TransportError, TransportKind, box_async_stream,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio_util::compat::TokioAsyncReadCompatExt;

mod support;
use support::{Endpoint, Reply, poll};

const FRAME: &[u8] = b"\x0dv1.object.get\x81\x00\xff\r\n\r\n";
const CLOSE: &str = "Connection: close\r\n";
const HEAD: &str =
    "POST /v1/request HTTP/1.1\r\nHost: peer\r\nContent-Type: application/octet-stream\r\n";

fn post(body: &[u8], headers: &str) -> Vec<u8> {
    let head = format!("{HEAD}{headers}Content-Length: {}\r\n\r\n", body.len());
    [head.as_bytes(), body].concat()
}

fn pair(capacity: usize) -> (DuplexStream, AcceptedStream) {
    let (client, stream) = duplex(capacity);
    let stream = AcceptedStream::new(box_async_stream(stream.compat()), TransportKind::DirectTcp);
    (client, stream)
}

impl Endpoint {
    async fn check_error(&self, request: &[u8], status: u16, error: TransportError) {
        let (mut client, stream) = pair(request.len().max(512));
        client.write_all(request).await.unwrap();
        let mut server = self.serve(stream);
        assert_eq!(poll(&mut server), Poll::Ready(Err(error)));
        assert_reply(&read_closed(client).await, status, &[], "close");
        self.assert_idle();
    }
}

async fn read_closed(mut client: DuplexStream) -> Vec<u8> {
    let mut bytes = Vec::new();
    client.read_to_end(&mut bytes).await.unwrap();
    bytes
}

fn assert_reply(bytes: &[u8], status: u16, body: &[u8], connection: &str) {
    let mut fields = [httparse::EMPTY_HEADER; 8];
    let mut response = httparse::Response::new(&mut fields);
    let end = response.parse(bytes).unwrap().unwrap();
    assert_eq!(response.version, Some(1));
    assert_eq!(response.code, Some(status));
    let field = |name: &str| {
        response
            .headers
            .iter()
            .find(|h| h.name.eq_ignore_ascii_case(name))
            .unwrap()
            .value
    };
    assert_eq!(field("Content-Type"), b"application/octet-stream");
    assert_eq!(field("Content-Length"), body.len().to_string().as_bytes());
    assert_eq!(field("Connection"), connection.as_bytes());
    assert_eq!(&bytes[end..], body);
}

#[tokio::test]
async fn sequential_requests_preserve_binary_frames_without_trusting_headers() {
    let endpoint = Endpoint::new(Reply::Echo);
    let (mut client, stream) = duplex(1024);
    let mut server = endpoint.serve(AcceptedStream::new(
        box_async_stream(stream.compat()),
        TransportKind::Custom(7),
    ));
    client
        .write_all(&post(FRAME, "X-Peer-Id: forged\r\n"))
        .await
        .unwrap();
    assert!(poll(&mut server).is_pending());
    let mut first = [0; 1024];
    let n = client.read(&mut first).await.unwrap();
    assert_reply(&first[..n], 200, b"\x81\x00\xff\r\n\r\n", "keep-alive");

    let op = OperationId::from_static("v1.roots.list");
    let body = wire::encode_request_body(&op, b"\x81").unwrap();
    client.write_all(&post(&body, CLOSE)).await.unwrap();
    server.await.unwrap();
    assert_reply(&read_closed(client).await, 200, b"\x81", "close");
    let calls = endpoint.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0.as_str(), "v1.object.get");
    assert_eq!(calls[1].0, op);
    for (_, ctx) in calls.iter() {
        assert_eq!(ctx.peer_id(), None);
        assert_eq!(ctx.transport(), TransportKind::Custom(7));
        assert!(!ctx.is_cancelled());
    }
    endpoint.assert_idle();
}

#[tokio::test]
async fn public_object_get_uses_the_same_route_without_reframing_the_payload() {
    let request = include_bytes!("../../../spec/vectors/public-object-read-v1/valid/leaf.bin");
    let raw = include_bytes!("../../../spec/vectors/public-object-v1/valid/leaf.bin");
    let op = OperationId::from_static("v1.object.get");
    let body = wire::encode_request_body(&op, request).unwrap();
    assert_eq!(body, [b"\x0dv1.object.get".as_slice(), request].concat());
    for (reply, expected) in [
        (Reply::Echo, request.as_slice()),
        (Reply::Fixed(Ok(Bytes::from_static(raw))), raw.as_slice()),
    ] {
        let endpoint = Endpoint::new(reply);
        let (mut client, stream) = pair(512);
        client.write_all(&post(&body, CLOSE)).await.unwrap();
        endpoint.serve(stream).await.unwrap();
        assert_reply(&read_closed(client).await, 200, expected, "close");
        assert_eq!(endpoint.calls.lock().unwrap()[0].0, op);
        endpoint.assert_idle();
    }
}

#[tokio::test]
async fn maximum_payload_crosses_small_buffers_without_authenticating_http_claims() {
    let endpoint = Endpoint::new(Reply::Echo);
    let (mut client, stream) = pair(127);
    let op = OperationId::from_static("v1.shard.manifest_page.get");
    let payload = vec![0xfe; DEFAULT_MAX_REQUEST_BYTES];
    let frame = wire::encode_request_body(&op, &payload).unwrap();
    let request = post(
        &frame,
        "Authorization: forged\r\nX-Collective-Peer-Id: 42\r\nConnection: close\r\n",
    );
    let (served, response) = tokio::join!(endpoint.serve(stream), async {
        client.write_all(&request).await.unwrap();
        read_closed(client).await
    });
    served.unwrap();
    assert_reply(&response, 200, &payload, "close");
    let calls = endpoint.calls.lock().unwrap();
    assert_eq!(calls[0].0, op);
    assert_eq!(calls[0].1.peer_id(), None);
    assert_eq!(calls[0].1.transport(), TransportKind::DirectTcp);
    endpoint.assert_idle();
}

#[tokio::test]
async fn malformed_ambiguous_local_and_bulk_requests_never_reach_the_handler() {
    let endpoint = Endpoint::new(Reply::Echo);
    let valid = post(FRAME, CLOSE);
    for (request, status) in [
        (
            b"GET /files/books HTTP/1.1\r\nHost: peer\r\n\r\n".to_vec(),
            405,
        ),
        (
            b"POST /admin/shutdown HTTP/1.1\r\nHost: peer\r\n\r\n".to_vec(),
            403,
        ),
        (
            b"POST /v1/stream HTTP/1.1\r\nHost: peer\r\n\r\n".to_vec(),
            403,
        ),
        (b"POST /v1/request HTTP/1.0\r\n\r\n".to_vec(), 400),
        (b"POST /v1/request HTTP/1.1\nHost: peer\n\n".to_vec(), 400),
        (format!("{HEAD}\r\n").into_bytes(), 411),
        (
            format!("{HEAD}Content-Length: +1\r\n\r\n").into_bytes(),
            400,
        ),
        (post(FRAME, "hOSt: other\r\n"), 400),
        (post(FRAME, "content-length: 0\r\n"), 400),
        (post(FRAME, "Transfer-Encoding: chunked\r\n"), 400),
        (post(FRAME, "Content-Encoding: gzip\r\n"), 415),
        (post(b"", CLOSE), 400),
        (post(b"\x00x", CLOSE), 400),
        (post(b"\x04abc", CLOSE), 400),
        (post(b"\x02\x00\xff", CLOSE), 403),
        (post(b"\x11v1.admin.shutdown", CLOSE), 403),
        (post(b"\x14v1.shard.objects.get", CLOSE), 403),
        ([valid.as_slice(), &valid].concat(), 400),
    ] {
        endpoint
            .check_error(&request, status, TransportError::Rejected)
            .await;
    }
    assert!(endpoint.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rejects_oversized_headers_declared_lengths_and_actual_payloads_before_dispatch() {
    let endpoint = Endpoint::new(Reply::Echo);
    let long_line = vec![b'a'; wire::MAX_HEADER_BYTES];
    let fields = "X-Field: v\r\n".repeat(wire::MAX_HEADERS);
    let huge_length = format!("{HEAD}Content-Length: 18446744073709551616\r\n\r\n");
    let declared = format!("{HEAD}Content-Length: 1000000\r\n\r\n");
    let mut body = b"\x0dv1.object.get".to_vec();
    let prefix_only = format!(
        "{HEAD}Content-Length: {}\r\n\r\n\x0d",
        body.len() + DEFAULT_MAX_REQUEST_BYTES + 1
    );
    body.resize(body.len() + DEFAULT_MAX_REQUEST_BYTES + 1, 0);
    for (request, status) in [
        (long_line, 431),
        (post(FRAME, &fields), 431),
        (huge_length.into_bytes(), 413),
        (declared.into_bytes(), 413),
        (prefix_only.into_bytes(), 413),
        (post(&body, CLOSE), 413),
    ] {
        endpoint
            .check_error(&request, status, TransportError::Rejected)
            .await;
    }
    assert!(endpoint.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn handler_failures_and_oversized_replies_send_only_the_mapped_status() {
    use TransportError::*;
    let request = post(FRAME, CLOSE);
    for (cause, status, observed) in [
        (NotFound, 404, NotFound),
        (Rejected, 403, Rejected),
        (Overloaded, 429, Overloaded),
        (TimedOut, 504, TimedOut),
        (Unreachable, 503, Overloaded),
        (Cancelled, 503, Overloaded),
        (MalformedResponse, 500, MalformedResponse),
    ] {
        Endpoint::new(Reply::Fixed(Err(cause)))
            .check_error(&request, status, observed)
            .await;
    }
    let oversized = Bytes::from(vec![0; DEFAULT_MAX_RESPONSE_BYTES + 1]);
    Endpoint::new(Reply::Fixed(Ok(oversized)))
        .check_error(&request, 500, MalformedResponse)
        .await;
}

#[tokio::test]
async fn trickling_headers_body_and_handler_share_one_deadline() {
    let request = post(FRAME, CLOSE);
    for (n, status) in [(4, 408), (request.len() - 1, 408), (request.len(), 504)] {
        let endpoint = Endpoint::new(Reply::Stall);
        let (mut client, stream) = pair(512);
        let mut server = endpoint.serve(stream);
        assert!(poll(&mut server).is_pending());
        endpoint
            .clock
            .advance(DEFAULT_CALL_TIMEOUT.saturating_sub(DurationNs::from_secs(1)));
        client.write_all(&request[..n]).await.unwrap();
        assert!(poll(&mut server).is_pending());
        endpoint.clock.advance(DurationNs::from_secs(1));
        assert_eq!(
            poll(&mut server),
            Poll::Ready(Err(TransportError::TimedOut))
        );
        assert_reply(&read_closed(client).await, status, &[], "close");
        let calls = endpoint.calls.lock().unwrap();
        if status == 504 {
            assert!(calls[0].1.is_cancelled());
        } else {
            assert!(calls.is_empty());
        }
        endpoint.assert_idle();
    }
}

#[tokio::test]
async fn saturation_shutdown_and_future_drop_release_the_connection_slot() {
    let endpoint = Endpoint::new(Reply::Stall);
    let (mut client, stream) = pair(512);
    let mut server = endpoint.serve(stream);
    assert!(poll(&mut server).is_pending());
    assert_eq!(
        endpoint.serve(pair(512).1).await,
        Err(TransportError::Overloaded)
    );
    client.write_all(&post(FRAME, CLOSE)).await.unwrap();
    assert!(poll(&mut server).is_pending());
    drop(server);
    assert!(endpoint.calls.lock().unwrap()[0].1.is_cancelled());
    assert!(!endpoint.stop.is_cancelled());
    assert!(read_closed(client).await.is_empty());
    endpoint.assert_idle();

    let (mut client, stream) = pair(512);
    client.write_all(&post(FRAME, CLOSE)).await.unwrap();
    let mut server = endpoint.serve(stream);
    assert!(poll(&mut server).is_pending());
    endpoint.stop.cancel();
    assert_eq!(server.await, Err(TransportError::Cancelled));
    assert!(endpoint.calls.lock().unwrap()[1].1.is_cancelled());
    assert!(read_closed(client).await.is_empty());
    assert_eq!(
        endpoint.serve(pair(512).1).await,
        Err(TransportError::Cancelled)
    );
    endpoint.assert_idle();
}

#[tokio::test]
async fn idle_eof_is_clean_but_disconnect_aborts_a_partial_body_or_pending_call() {
    let endpoint = Endpoint::new(Reply::Stall);
    let (client, stream) = pair(512);
    drop(client);
    endpoint.serve(stream).await.unwrap();
    endpoint.assert_idle();
    let request = post(FRAME, CLOSE);
    for n in [request.len() - 1, request.len()] {
        let (mut client, stream) = pair(512);
        client.write_all(&request[..n]).await.unwrap();
        let mut server = endpoint.serve(stream);
        assert!(poll(&mut server).is_pending());
        drop(client);
        assert_eq!(
            poll(&mut server),
            Poll::Ready(Err(TransportError::Unreachable))
        );
        endpoint.assert_idle();
    }
    let calls = endpoint.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].1.is_cancelled());
}

#[tokio::test]
async fn stalled_response_write_has_a_deadline_and_holds_the_permit_until_abort() {
    let endpoint = Endpoint::new(Reply::Fixed(Ok(Bytes::from(vec![7; 1024]))));
    let (mut client, stream) = pair(256);
    client.write_all(&post(FRAME, CLOSE)).await.unwrap();
    let mut server = endpoint.serve(stream);
    assert!(poll(&mut server).is_pending());
    assert_eq!(endpoint.connections.available_permits(), 0);
    endpoint.clock.advance(DEFAULT_CALL_TIMEOUT);
    assert_eq!(
        poll(&mut server),
        Poll::Ready(Err(TransportError::TimedOut))
    );
    assert!(endpoint.calls.lock().unwrap()[0].1.is_cancelled());
    endpoint.assert_idle();
}

#[tokio::test]
async fn stalled_response_stops_on_cid_grant_revocation_and_releases_slot() {
    struct PublicSession {
        contact: ContactBody,
        grant: Permission,
    }

    impl ContactVerifier for PublicSession {
        fn active_key(&self, peer: &ScopedPeer, key: &[u8]) -> bool {
            peer == &self.contact.subject && key == self.contact.verification_key
        }

        fn adapter_matches(&self, _: &ScopedPeer, endpoint: &ContactEndpoint) -> bool {
            self.contact.endpoints.contains(endpoint)
        }

        fn verify_owner(&self, body: &ContactBody, signature: &[u8]) -> Option<Bytes> {
            (body == &self.contact && signature == b"owner").then_some(Bytes::from_static(b"body"))
        }

        fn independently_confirmed(
            &self,
            _: &ScopedPeer,
            _: &ContactRecord,
            _: &ContactRevision,
        ) -> bool {
            false
        }
    }

    impl SessionVerifier for PublicSession {
        fn verify(
            &self,
            binding: &SessionBinding,
            direction: ProofDirection,
            proof: &[u8],
        ) -> Option<Permission> {
            (direction == ProofDirection::ServerToClient
                && binding.target.server == self.contact.subject
                && proof == b"server")
                .then(|| self.grant.clone())
        }
    }

    struct GrantHandler {
        listener: SessionAcceptor,
        slots: Arc<Semaphore>,
        objects: BTreeMap<Bytes, (Bytes, Permission)>,
    }

    impl PeerHandler for GrantHandler {
        fn handle_request<'a>(
            &'a self,
            ctx: &'a PeerContext,
            op: OperationId,
            payload: Bytes,
        ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
            Box::pin(async move {
                self.handle_request_reply(ctx, op, payload)
                    .await?
                    .into_bytes()
            })
        }

        fn handle_request_reply<'a>(
            &'a self,
            ctx: &'a PeerContext,
            _op: OperationId,
            payload: Bytes,
        ) -> BoxFuture<'a, Result<RequestReply, TransportError>> {
            Box::pin(async move {
                let session = ctx.admitted_by(&self.listener)?;
                let (bytes, grant) = self
                    .objects
                    .get(&payload)
                    .cloned()
                    .ok_or(TransportError::Rejected)?;
                let validity = session
                    .for_call()?
                    .cancelled_by(ctx.cancel().clone())
                    .limited_by(grant);
                validity.check()?;
                let slot = self
                    .slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| TransportError::Overloaded)?;
                Ok(RequestReply::new(bytes)
                    .with_validity(validity)
                    .with_guard(slot))
            })
        }

        fn handle_stream<'a>(
            &'a self,
            _: &'a PeerContext,
            _: OperationId,
            _: Bytes,
        ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
            Box::pin(async { Err(TransportError::Rejected) })
        }
    }

    let clock = Arc::new(ManualClock::new());
    let life = DurationNs::from_secs(60);
    let server_peer = ScopedPeer {
        scope: ContactScope::PublicDirect,
        role: ServingRole::Server,
        peer_id: PeerId::new("archive"),
    };
    let endpoint = ContactEndpoint {
        descriptor: EndpointDescriptor::from_static(TransportKind::DirectTcp, b"public-direct"),
        adapter_id: None,
    };
    let verifier = Arc::new(PublicSession {
        contact: ContactBody {
            purpose: ContactPurpose::Contact,
            subject: server_peer.clone(),
            verification_key: Bytes::from_static(b"archive-key"),
            revision: 1,
            issued_at: ContactTimeNs(1),
            expires_at: ContactTimeNs(1 + life.0),
            endpoints: vec![endpoint.clone()],
        },
        grant: Permission {
            until: InstantNs(life.0),
            revoked: CancellationToken::new(),
        },
    });
    let mut routes = ContactRoutes::new(
        RoutingPolicy::new([TransportKind::DirectTcp]),
        ContactLimits {
            max_endpoints: 1,
            max_bytes: 1024,
            max_lifetime: life,
        },
        verifier.clone(),
    );
    let now = Freshness::Trusted(ContactTimeNs(1));
    let _ = routes
        .update(&server_peer, verifier.contact.clone(), b"owner", now)
        .unwrap();
    let route = routes
        .session_route(&server_peer, now, clock.clone())
        .unwrap();
    let listener = SessionAcceptor::new(route, 0, SessionPolicy::new(verifier)).unwrap();

    let authenticate = |capacity: usize, tag: &'static [u8]| {
        let (client, stream) = duplex(capacity);
        let accepted =
            AcceptedStream::new(box_async_stream(stream.compat()), TransportKind::DirectTcp)
                .authenticate(
                    &listener,
                    ClientIdentity {
                        peer_id: PeerId::from_static(b"reader"),
                        role: ClientRole::Reader,
                    },
                    &ChannelBinding {
                        endpoint: endpoint.clone(),
                        connection: Bytes::from_static(tag),
                        disconnected: CancellationToken::new(),
                    },
                    &SessionProofs {
                        server_proof: Bytes::from_static(b"server"),
                        caller_proof: None,
                    },
                )
                .unwrap();
        (client, accepted)
    };

    let op = OperationId::from_static("v1.object.get");
    let first_req = Bytes::from_static(include_bytes!(
        "../../../spec/vectors/public-object-read-v1/valid/leaf.bin"
    ));
    let second_req = Bytes::from_static(include_bytes!(
        "../../../spec/vectors/public-object-read-v1/valid/unknown-application.bin"
    ));
    let first_body = Bytes::from(vec![0x5a; 1024]);
    let second_body = Bytes::from(vec![0x3c; 64]);
    let first_revoked = CancellationToken::new();
    let second_revoked = CancellationToken::new();

    let slots = Arc::new(Semaphore::new(1));
    let handler = GrantHandler {
        listener: listener.clone(),
        slots: slots.clone(),
        objects: BTreeMap::from([
            (
                first_req.clone(),
                (
                    first_body.clone(),
                    Permission {
                        until: InstantNs(life.0),
                        revoked: first_revoked.clone(),
                    },
                ),
            ),
            (
                second_req.clone(),
                (
                    second_body.clone(),
                    Permission {
                        until: InstantNs(life.0),
                        revoked: second_revoked,
                    },
                ),
            ),
        ]),
    };

    let connections = Semaphore::new(2);
    let stop = CancellationToken::new();
    let first_http = post(&wire::encode_request_body(&op, &first_req).unwrap(), CLOSE);
    let second_http = post(&wire::encode_request_body(&op, &second_req).unwrap(), CLOSE);

    // 1. Pause after handler lookup while writing the 1024-byte reply into a 256-byte buffer.
    let (mut client_one, stream_one) = authenticate(256, b"conn-1");
    let session_ctx = stream_one.peer_context(stop.clone());
    client_one.write_all(&first_http).await.unwrap();
    let mut serve_one: BoxFuture<'_, Result<(), TransportError>> = Box::pin(serve_connection(
        stream_one,
        &handler,
        clock.as_ref(),
        &connections,
        &stop,
    ));
    assert!(poll(&mut serve_one).is_pending());
    assert_eq!(slots.available_permits(), 0);
    assert_eq!(connections.available_permits(), 1);

    // 2. While the first reply is paused before its last byte, a second request is overloaded.
    let (mut client_two, stream_two) = authenticate(512, b"conn-2");
    client_two.write_all(&second_http).await.unwrap();
    let mut serve_two: BoxFuture<'_, Result<(), TransportError>> = Box::pin(serve_connection(
        stream_two,
        &handler,
        clock.as_ref(),
        &connections,
        &stop,
    ));
    assert_eq!(
        poll(&mut serve_two),
        Poll::Ready(Err(TransportError::Overloaded))
    );
    assert_reply(&read_closed(client_two).await, 429, &[], "close");
    assert_eq!(slots.available_permits(), 0);

    // 3. Revoke only the first CID's grant while the verified session remains valid.
    first_revoked.cancel();
    assert!(session_ctx.session().unwrap().check().is_ok());
    assert_eq!(
        poll(&mut serve_one),
        Poll::Ready(Err(TransportError::Cancelled))
    );
    drop(serve_one);

    // No further bytes are delivered beyond what was buffered before revocation,
    // and the stream closes cleanly short of the declared 1024-byte body.
    let partial = read_closed(client_one).await;
    assert!(!partial.is_empty());
    assert!(partial.len() < first_body.len());
    assert_eq!(slots.available_permits(), 1);
    assert_eq!(connections.available_permits(), 2);

    // 4. With the slot released and the session still valid, another permitted CID succeeds.
    let (mut client_three, stream_three) = authenticate(512, b"conn-3");
    client_three.write_all(&second_http).await.unwrap();
    serve_connection(stream_three, &handler, clock.as_ref(), &connections, &stop)
        .await
        .unwrap();
    assert_reply(&read_closed(client_three).await, 200, &second_body, "close");
    assert_eq!(slots.available_permits(), 1);
    assert_eq!(connections.available_permits(), 2);
}
