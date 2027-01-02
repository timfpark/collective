use std::collections::VecDeque;
use std::future::{pending, ready};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use collective_http::{HttpPeerTransport, wire};
use collective_object::{Cid, ObjectError};
use collective_runtime::{BoxFuture, CancellationToken, DurationNs, ManualClock};
use collective_transport::{
    AcceptedStream, BoxAsyncStream, Bytes, CallOptions, DEFAULT_MAX_REQUEST_BYTES,
    DEFAULT_MAX_RESPONSE_BYTES, EndpointDescriptor, EndpointTransport, OperationId, PeerId,
    PeerTransport, StreamDialer, StreamOptions, TransportError, TransportKind, TransportRouter,
    box_async_stream,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio_util::compat::TokioAsyncReadCompatExt;

mod support;
use support::{Endpoint, Reply, poll};

#[path = "client/scoped.rs"]
mod scoped;
#[path = "client/streams.rs"]
mod streams;

const GET: OperationId = OperationId::from_static("v1.object.get");
static ADDRESS: EndpointDescriptor =
    EndpointDescriptor::from_static(TransportKind::Tor, b"\xffopaque\r\naddress");
const OK: &str = "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\n";
const SECOND: DurationNs = DurationNs::from_secs(1);

type Dial = BoxFuture<'static, Result<BoxAsyncStream, TransportError>>;

#[derive(Default)]
struct Dialer {
    attempts: Mutex<Vec<(EndpointDescriptor, CancellationToken)>>,
    queued: Mutex<VecDeque<Dial>>,
}

impl Dialer {
    fn pair(&self, capacity: usize) -> DuplexStream {
        let (client, server) = duplex(capacity);
        self.queued
            .lock()
            .unwrap()
            .push_back(Box::pin(ready(Ok(box_async_stream(client.compat())))));
        server
    }
}

impl StreamDialer for Dialer {
    fn kind(&self) -> TransportKind {
        ADDRESS.kind
    }

    fn dial<'a>(
        &'a self,
        endpoint: &'a EndpointDescriptor,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        self.attempts
            .lock()
            .unwrap()
            .push((endpoint.clone(), cancel));
        self.queued
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Box::pin(ready(Err(TransportError::Unreachable))))
    }
}

fn accepted(stream: DuplexStream) -> AcceptedStream {
    AcceptedStream::new(box_async_stream(stream.compat()), ADDRESS.kind)
}

struct Fixture {
    client: HttpPeerTransport<Arc<Dialer>>,
    dialer: Arc<Dialer>,
    clock: Arc<ManualClock>,
    peer: PeerId,
}

impl Fixture {
    fn new(total: usize, per_peer: usize) -> Self {
        let dialer = Arc::new(Dialer::default());
        let clock = Arc::new(ManualClock::new());
        Self {
            client: HttpPeerTransport::new(dialer.clone(), clock.clone(), total, per_peer),
            dialer,
            clock,
            peer: PeerId::from_u64(1),
        }
    }

    fn request(&self, opts: CallOptions) -> BoxFuture<'_, Result<Bytes, TransportError>> {
        self.client
            .request_endpoint(&self.peer, &ADDRESS, GET, Bytes::new(), opts)
    }
}

#[tokio::test]
async fn router_round_trips_binary_calls_over_one_backpressured_connection() {
    let f = Fixture::new(1, 1);
    let endpoint = Endpoint::new(Reply::Echo);
    let stream = accepted(f.dialer.pair(17));
    let router = TransportRouter::tor_only(f.clock.clone());
    router.register_backend(Arc::new(f.client)).unwrap();
    router.add_peer_endpoint(f.peer.clone(), ADDRESS.clone());
    let list = OperationId::from_static("v1.roots.list");
    let (served, ()) = tokio::join!(endpoint.serve(stream), async {
        for (op, payload) in [
            (GET, Bytes::from_static(b"\x81\x00\xff\r\n\r\n")),
            (list.clone(), Bytes::from(vec![0x81; 8193])),
        ] {
            let opts = CallOptions::default().with_max_response_bytes(payload.len());
            let result = router.request(&f.peer, op, payload.clone(), opts).await;
            assert_eq!(result, Ok(payload));
        }
        drop(router);
    });
    served.unwrap();
    endpoint.assert_idle();
    let calls = endpoint.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, GET);
    assert_eq!(calls[1].0, list);
    let attempts = f.dialer.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].0, ADDRESS);
    assert_eq!(f.clock.pending_timers(), 0);
}

#[tokio::test]
async fn exact_http_frames_leave_cid_mismatch_to_the_caller() {
    let f = Fixture::new(1, 1);
    let cid = Cid::from_draft_sha256(b"\x81\x00\xffA");
    let payload = [b"\x81".as_slice(), cid.as_canonical_bytes()].concat();
    let wrong = Bytes::from_static(b"\x81\x00\xff@");
    let endpoint = Endpoint::new(Reply::Fixed(Ok(wrong.clone())));
    // Relay the two frames explicitly to inspect the exact bytes in each direction.
    let mut from_client = f.dialer.pair(512);
    let (mut from_server, server) = duplex(512);
    let mut serving = endpoint.serve(accepted(server));
    let mut call = f.client.request_endpoint(
        &f.peer,
        &ADDRESS,
        GET,
        payload.clone().into(),
        CallOptions::default(),
    );
    assert!(poll(&mut call).is_pending());
    let mut buf = [0; 512];
    let n = from_client.read(&mut buf).await.unwrap();
    let prefix = b"POST /v1/request HTTP/1.1\r\nHost: peer\r\n\
        Content-Type: application/octet-stream\r\nContent-Length: 50\r\n\
        Connection: keep-alive\r\n\r\n\x0dv1.object.get";
    assert_eq!(&buf[..n], [prefix.as_slice(), &payload].concat());
    from_server.write_all(&buf[..n]).await.unwrap();
    assert!(poll(&mut serving).is_pending());
    let n = from_server.read(&mut buf).await.unwrap();
    assert_eq!(
        &buf[..n],
        b"HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\n\
        Content-Length: 4\r\nConnection: keep-alive\r\n\r\n\x81\x00\xff@"
    );
    from_client.write_all(&buf[..n]).await.unwrap();
    let bytes = call.await.unwrap();
    assert_eq!(bytes, wrong);
    assert!(matches!(
        cid.verify_raw_bytes(&bytes),
        Err(ObjectError::CidMismatch { .. })
    ));
    drop(from_server);
    serving.await.unwrap();
    endpoint.assert_idle();
}

#[tokio::test]
async fn handler_statuses_cross_the_real_http_boundary() {
    use TransportError::*;
    let f = Fixture::new(1, 1);
    for (cause, expected) in [
        (NotFound, NotFound),
        (Overloaded, Overloaded),
        (Rejected, Rejected),
        (TimedOut, TimedOut),
        (Cancelled, Overloaded),
        (Unreachable, Overloaded),
        (MalformedResponse, MalformedResponse),
    ] {
        let endpoint = Endpoint::new(Reply::Fixed(Err(cause)));
        let stream = accepted(f.dialer.pair(64));
        let (served, response) =
            tokio::join!(endpoint.serve(stream), f.request(CallOptions::default()));
        assert_eq!(served, Err(expected));
        assert_eq!(response, Err(expected));
        endpoint.assert_idle();
    }
    assert_eq!(f.clock.pending_timers(), 0);
}

#[tokio::test]
async fn invalid_calls_cancelled_calls_and_stream_opens_do_not_dial() {
    use TransportError::*;
    let f = Fixture::new(1, 1);
    let direct = EndpointDescriptor::from_static(TransportKind::DirectTcp, b"other");
    for (address, op, body) in [
        (&direct, GET, Bytes::new()),
        (
            &ADDRESS,
            OperationId::from_static("v1.shard.objects.get"),
            Bytes::new(),
        ),
        (
            &ADDRESS,
            GET,
            Bytes::from(vec![0; DEFAULT_MAX_REQUEST_BYTES + 1]),
        ),
    ] {
        assert_eq!(
            f.client
                .request_endpoint(&f.peer, address, op, body, CallOptions::default())
                .await,
            Err(Rejected)
        );
    }
    let opened = f
        .client
        .open_stream_endpoint(
            &f.peer,
            &ADDRESS,
            GET,
            Bytes::new(),
            StreamOptions::default(),
        )
        .await;
    assert!(matches!(opened, Err(Rejected)));
    let opts = CallOptions::default();
    opts.cancel.cancel();
    assert_eq!(f.request(opts).await, Err(Cancelled));
    assert_eq!(
        f.request(CallOptions::new(DurationNs::ZERO, 10)).await,
        Err(TimedOut)
    );
    assert!(f.dialer.attempts.lock().unwrap().is_empty());
    assert_eq!(f.clock.pending_timers(), 0);
}

#[tokio::test]
async fn busy_limits_include_pending_dials_across_endpoints_and_free_on_abort() {
    use TransportError::*;
    let f = Fixture::new(2, 1);
    let other = PeerId::from_u64(2);
    let third = PeerId::from_u64(3);
    let alternate = EndpointDescriptor::from_static(ADDRESS.kind, b"alternate");
    let request = |peer, address| {
        f.client
            .request_endpoint(peer, address, GET, Bytes::new(), CallOptions::default())
    };
    f.dialer
        .queued
        .lock()
        .unwrap()
        .push_back(Box::pin(pending()));
    let mut dialing = f.request(CallOptions::new(SECOND, 10));
    assert!(poll(&mut dialing).is_pending());
    assert_eq!(request(&f.peer, &alternate).await, Err(Overloaded));
    let _server = f.dialer.pair(512);
    let mut reading = request(&other, &ADDRESS);
    assert!(poll(&mut reading).is_pending());
    assert_eq!(request(&third, &ADDRESS).await, Err(Overloaded));
    assert_eq!(f.dialer.attempts.lock().unwrap().len(), 2);
    f.clock.advance(SECOND);
    assert_eq!(poll(&mut dialing), Poll::Ready(Err(TimedOut)));
    assert!(f.dialer.attempts.lock().unwrap()[0].1.is_cancelled());
    drop(reading);
    assert_eq!(f.clock.pending_timers(), 0);
    assert_eq!(request(&f.peer, &alternate).await, Err(Unreachable));
    assert_eq!(request(&other, &ADDRESS).await, Err(Unreachable));
}

#[tokio::test]
async fn idle_slots_never_cross_peers_or_addresses_or_consume_unsolicited_replies() {
    let f = Fixture::new(1, 1);
    let other = PeerId::from_u64(2);
    let alternate = EndpointDescriptor::from_static(ADDRESS.kind, b"alternate");
    let mut previous: Option<DuplexStream> = None;
    for (peer, address) in [
        (&f.peer, &ADDRESS),
        (&f.peer, &alternate),
        (&other, &alternate),
        (&other, &alternate),
    ] {
        let mut server = f.dialer.pair(512);
        let mut call =
            f.client
                .request_endpoint(peer, address, GET, Bytes::new(), CallOptions::default());
        assert!(poll(&mut call).is_pending());
        if let Some(mut old) = previous.take() {
            assert!(old.write_all(b"x").await.is_err());
        }
        let mut request = [0; 512];
        assert!(server.read(&mut request).await.unwrap() > 0);
        server
            .write_all(format!("{OK}Content-Length: 0\r\n\r\n").as_bytes())
            .await
            .unwrap();
        assert_eq!(call.await, Ok(Bytes::new()));
        if peer == &other {
            server.write_all(b"unsolicited").await.unwrap();
        }
        previous = Some(server);
    }
    assert_eq!(f.dialer.attempts.lock().unwrap().len(), 4);
    drop(f);
    assert!(previous.unwrap().write_all(b"x").await.is_err());
}

#[tokio::test]
async fn explicit_close_retires_a_fixed_length_connection_without_waiting_for_eof() {
    let f = Fixture::new(1, 1);
    let mut server = f.dialer.pair(512);
    let mut call = f.request(CallOptions::new(SECOND, 1));
    assert!(poll(&mut call).is_pending());
    let reply = format!("{OK}Content-Length: 1\r\nConnection: close\r\n\r\nx");
    server.write_all(reply.as_bytes()).await.unwrap();
    assert_eq!(poll(&mut call), Poll::Ready(Ok(Bytes::from_static(b"x"))));
    assert!(server.write_all(b"y").await.is_err());
}

#[tokio::test]
async fn cancellation_and_future_drop_abort_a_pending_server_handler() {
    let f = Fixture::new(1, 1);
    for cancel in [true, false] {
        let endpoint = Endpoint::new(Reply::Stall);
        let mut serving = endpoint.serve(accepted(f.dialer.pair(512)));
        let token = CancellationToken::new();
        let mut call = f.request(CallOptions::default().with_cancel(token.clone()));
        assert!(poll(&mut call).is_pending());
        assert!(poll(&mut serving).is_pending());
        if cancel {
            token.cancel();
            assert_eq!(poll(&mut call), Poll::Ready(Err(TransportError::Cancelled)));
        } else {
            drop(call);
            assert!(!token.is_cancelled());
        }
        assert_eq!(
            poll(&mut serving),
            Poll::Ready(Err(TransportError::Unreachable))
        );
        assert!(endpoint.calls.lock().unwrap()[0].1.is_cancelled());
        endpoint.assert_idle();
        assert_eq!(f.clock.pending_timers(), 0);
    }
}

#[tokio::test]
async fn a_dial_finishing_at_the_deadline_cannot_send_a_request() {
    let f = Fixture::new(1, 1);
    let clock = f.clock.clone();
    let (client, mut server) = duplex(512);
    f.dialer
        .queued
        .lock()
        .unwrap()
        .push_back(Box::pin(async move {
            clock.advance(SECOND);
            Ok(box_async_stream(client.compat()))
        }));
    let mut call = f.request(CallOptions::new(SECOND, 10));
    assert_eq!(poll(&mut call), Poll::Ready(Err(TransportError::TimedOut)));
    assert_eq!(server.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn blocked_writes_and_trickling_replies_cannot_extend_the_deadline() {
    let f = Fixture::new(1, 1);
    for capacity in [1, 512] {
        let mut server = f.dialer.pair(capacity);
        let mut call = f.request(CallOptions::new(DurationNs::from_secs(3), 2));
        assert!(poll(&mut call).is_pending());
        if capacity > 1 {
            f.clock.advance(SECOND);
            server.write_all(OK.as_bytes()).await.unwrap();
            assert!(poll(&mut call).is_pending());
            f.clock.advance(SECOND);
            server
                .write_all(b"Content-Length: 2\r\n\r\na")
                .await
                .unwrap();
            assert!(poll(&mut call).is_pending());
        } else {
            f.clock.advance(DurationNs::from_secs(2));
        }
        f.clock.advance(SECOND);
        assert_eq!(poll(&mut call), Poll::Ready(Err(TransportError::TimedOut)));
        assert!(server.write_all(b"b").await.is_err());
        assert_eq!(f.clock.pending_timers(), 0);
    }
}

#[tokio::test]
async fn refused_or_lost_connections_are_not_malformed_replies() {
    use TransportError::*;
    let f = Fixture::new(1, 1);
    assert_eq!(f.request(CallOptions::default()).await, Err(Unreachable));
    let server = f.dialer.pair(1);
    let mut writing = f.request(CallOptions::default());
    assert!(poll(&mut writing).is_pending());
    drop(server);
    assert_eq!(writing.await, Err(Unreachable));
    for (reply, expected) in [
        (String::new(), Unreachable),
        (OK.to_string(), MalformedResponse),
        (format!("{OK}Content-Length: 2\r\n\r\nx"), MalformedResponse),
    ] {
        let mut server = f.dialer.pair(512);
        let mut call = f.request(CallOptions::default());
        assert!(poll(&mut call).is_pending());
        server.write_all(reply.as_bytes()).await.unwrap();
        drop(server);
        assert_eq!(call.await, Err(expected));
    }
}

#[tokio::test]
async fn malformed_or_oversized_replies_fail_without_waiting_for_eof() {
    use TransportError::*;
    let f = Fixture::new(1, 1);
    for reply in [
        "not HTTP\r\n\r\n".to_string(),
        format!("{OK}Content-Length: 0\r\n\r\n").replace("1.1", "1.0"),
        format!("{OK}Content-Length: 0\r\n\r\n").replace("\r\n", "\n"),
        "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n".to_string(),
        "HTTP/1.1 404 Not Found\r\nContent-Length: 1\r\n\r\nx".to_string(),
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 0\r\n\r\n".to_string(),
        "x".repeat(wire::MAX_HEADER_BYTES),
        format!(
            "{OK}{}Content-Length: 0\r\n\r\n",
            "X: x\r\n".repeat(wire::MAX_HEADERS)
        ),
        format!("{OK}Connection: keep-alive\r\n\r\n"),
        format!("{OK}Content-Length: +1\r\n\r\nx"),
        format!("{OK}Content-Length: 0\r\ncontent-length: 0\r\n\r\n"),
        format!("{OK}Transfer-Encoding: chunked\r\nContent-Length: 0\r\n\r\n"),
        format!("{OK}Content-Encoding: gzip\r\nContent-Length: 0\r\n\r\n"),
        format!("{OK}Content-Length: 18446744073709551616\r\n\r\n"),
        format!("{OK}Content-Length: 0\r\n\r\nx"),
        format!("{OK}Content-Length: 1\r\n\r\nxy"),
        format!("{OK}Content-Length: 3\r\n\r\n"),
    ] {
        let mut server = f.dialer.pair(wire::MAX_HEADER_BYTES);
        let mut call = f.request(CallOptions::new(SECOND, 2));
        assert!(poll(&mut call).is_pending());
        server.write_all(reply.as_bytes()).await.unwrap();
        assert_eq!(poll(&mut call), Poll::Ready(Err(MalformedResponse)));
        assert!(server.write_all(b"x").await.is_err());
    }
    let mut server = f.dialer.pair(512);
    let mut call = f.request(CallOptions::new(SECOND, usize::MAX));
    assert!(poll(&mut call).is_pending());
    let huge = format!(
        "{OK}Content-Length: {}\r\n\r\n",
        DEFAULT_MAX_RESPONSE_BYTES + 1
    );
    server.write_all(huge.as_bytes()).await.unwrap();
    assert_eq!(poll(&mut call), Poll::Ready(Err(MalformedResponse)));
}

#[tokio::test]
async fn close_delimited_replies_are_capped_incrementally_and_never_pooled() {
    let f = Fixture::new(1, 1);
    for overflow in [false, true] {
        let mut server = f.dialer.pair(512);
        let mut call = f.request(CallOptions::new(SECOND, 3));
        assert!(poll(&mut call).is_pending());
        server
            .write_all(format!("{OK}Connection: close\r\n\r\nab").as_bytes())
            .await
            .unwrap();
        assert!(poll(&mut call).is_pending());
        server.write_all(b"c").await.unwrap();
        assert!(poll(&mut call).is_pending());
        if overflow {
            server.write_all(b"d").await.unwrap();
            assert_eq!(
                poll(&mut call),
                Poll::Ready(Err(TransportError::MalformedResponse))
            );
        } else {
            server.shutdown().await.unwrap();
            assert_eq!(call.await, Ok(Bytes::from_static(b"abc")));
        }
        assert_eq!(f.clock.pending_timers(), 0);
    }
}
