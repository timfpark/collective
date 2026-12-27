use std::io;

use collective_http::{serve_connection_with_bulk_streams, wire::bulk};
use collective_runtime::{Sender, bounded_channel};
use collective_transport::{
    BoxChunkStream, DEFAULT_STREAM_IDLE_CHUNK_TIMEOUT, DEFAULT_STREAM_OPEN_TIMEOUT, PeerContext,
    PeerHandler, TransportError::*,
};
use futures_util::FutureExt;
use futures_util::io::AllowStdIo;

use super::*;

const BULK: OperationId = OperationId::from_static("v1.shard.objects.get");
const OPEN: &[u8] = b"POST /v1/stream HTTP/1.1\r\nHost: peer\r\n\
    Content-Type: application/octet-stream\r\nContent-Length: 21\r\n\
    Connection: close\r\n\r\n\x14v1.shard.objects.get";
const ACCEPT: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Type: application/vnd.collective.stream\r\n\
    Connection: close\r\n\r\n";
const ONE: &[u8] = b"\x01\x00\x00\x00\x01x";
const END: &[u8] = b"\x00\x00\xc8";

impl Fixture {
    fn bulk() -> Self {
        let mut f = Self::new(1, 1);
        f.client = f.client.with_bulk_streams();
        f
    }

    fn open(&self, opts: StreamOptions) -> BoxFuture<'_, Result<BoxChunkStream, TransportError>> {
        self.client
            .open_stream_endpoint(&self.peer, &ADDRESS, BULK, Bytes::new(), opts)
    }

    async fn raw(&self, opts: StreamOptions) -> (DuplexStream, BoxChunkStream) {
        let mut server = self.dialer.pair(512);
        let mut open = self.open(opts);
        assert!(poll(&mut open).is_pending());
        server.write_all(ACCEPT).await.unwrap();
        (server, open.await.unwrap())
    }
}

type Open = BoxFuture<'static, Result<BoxChunkStream, TransportError>>;

struct Provider {
    http: Endpoint,
    received: Mutex<Option<(OperationId, Bytes, PeerContext)>>,
    open: Mutex<Option<Open>>,
}

impl Provider {
    fn new(
        open: impl Future<Output = Result<BoxChunkStream, TransportError>> + Send + 'static,
    ) -> Self {
        Self {
            http: Endpoint::new(Reply::Echo),
            received: Mutex::default(),
            open: Mutex::new(Some(Box::pin(open))),
        }
    }

    fn stream(chunks: BoxChunkStream) -> Self {
        Self::new(ready(Ok(chunks)))
    }

    fn channel() -> (
        Self,
        Sender<Result<Bytes, TransportError>>,
        CancellationToken,
    ) {
        let (tx, rx) = bounded_channel(3);
        let cancel = CancellationToken::new();
        let chunks = BoxChunkStream::from_channel(rx, cancel.clone());
        (Self::stream(chunks), tx, cancel)
    }

    fn serve(&self, stream: AcceptedStream) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(serve_connection_with_bulk_streams(
            stream,
            self,
            &self.http.clock,
            &self.http.connections,
            &self.http.stop,
        ))
    }

    fn context(&self) -> PeerContext {
        self.received.lock().unwrap().as_ref().unwrap().2.clone()
    }
}

impl PeerHandler for Provider {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.http.handle_request(ctx, op, payload)
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        *self.received.lock().unwrap() = Some((op, payload, ctx.clone()));
        self.open.lock().unwrap().take().unwrap()
    }
}

#[tokio::test]
async fn both_ends_require_opt_in_and_exact_route_operation_pairs() {
    let mut f = Fixture::new(1, 1);
    assert_eq!(
        f.open(StreamOptions::default()).await.unwrap_err(),
        Rejected
    );
    f.client = f.client.with_bulk_streams();
    let direct = EndpointDescriptor::from_static(TransportKind::DirectTcp, b"other");
    for (endpoint, op, payload) in [
        (&direct, BULK, Bytes::new()),
        (&ADDRESS, GET, Bytes::new()),
        (
            &ADDRESS,
            OperationId::from_static("v1.admin.shutdown"),
            Bytes::new(),
        ),
        (
            &ADDRESS,
            BULK,
            Bytes::from(vec![0; DEFAULT_MAX_REQUEST_BYTES + 1]),
        ),
    ] {
        let result = f
            .client
            .open_stream_endpoint(&f.peer, endpoint, op, payload, StreamOptions::default())
            .await;
        assert_eq!(result.unwrap_err(), Rejected);
    }
    assert_eq!(
        f.client
            .request_endpoint(
                &f.peer,
                &ADDRESS,
                BULK,
                Bytes::new(),
                CallOptions::default()
            )
            .await,
        Err(Rejected)
    );
    let opts = StreamOptions::default();
    opts.cancel.cancel();
    assert_eq!(f.open(opts).await.unwrap_err(), Cancelled);
    assert!(f.dialer.attempts.lock().unwrap().is_empty());

    let p = Provider::new(pending());
    let (mut client, server) = duplex(512);
    client.write_all(OPEN).await.unwrap();
    assert_eq!(p.http.serve(accepted(server)).await, Err(Rejected));
    for (target, status, body_len, body) in [
        (
            "/v1/request",
            403,
            21,
            b"\x14v1.shard.objects.get".as_slice(),
        ),
        ("/v1/stream", 403, 14, b"\x0dv1.object.get"),
        ("/v1/stream", 403, 18, b"\x11v1.admin.shutdown"),
        ("/files/a", 403, 21, b"\x14v1.shard.objects.get"),
        ("/admin/shutdown", 403, 21, b"\x14v1.shard.objects.get"),
        ("/v1/stream", 413, DEFAULT_MAX_REQUEST_BYTES + 22, b"\x14"),
    ] {
        let (mut client, server) = duplex(512);
        let head = format!(
            "POST {target} HTTP/1.1\r\nHost: peer\r\n\
            Content-Type: application/octet-stream\r\nContent-Length: {body_len}\r\n\r\n"
        );
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        assert_eq!(
            p.serve(accepted(server)).now_or_never(),
            Some(Err(Rejected))
        );
        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();
        assert!(response.starts_with(format!("HTTP/1.1 {status} ").as_bytes()));
    }
    assert!(p.received.lock().unwrap().is_none());
    assert!(p.http.calls.lock().unwrap().is_empty());
    p.http.assert_idle();
}

#[tokio::test]
async fn exact_wire_records_cannot_confuse_payload_with_end_or_claim_a_caller() {
    let f = Fixture::bulk();
    let mut from_client = f.dialer.pair(512);
    let mut open = f.open(StreamOptions::default());
    assert!(poll(&mut open).is_pending());
    let mut buf = [0; 512];
    let n = from_client.read(&mut buf).await.unwrap();
    assert_eq!(&buf[..n], OPEN);

    let p = Provider::stream(BoxChunkStream::from_chunks([Ok(Bytes::from_static(END))]));
    let (mut client, server) = duplex(512);
    let forged = str::from_utf8(OPEN)
        .unwrap()
        .replace("Host: peer", "Host: peer\r\nX-Peer-Id: forged");
    client.write_all(forged.as_bytes()).await.unwrap();
    p.serve(accepted(server)).await.unwrap();
    assert_eq!(p.context().peer_id(), None);
    let mut reply = Vec::new();
    client.read_to_end(&mut reply).await.unwrap();
    assert_eq!(reply, [ACCEPT, b"\x01\x00\x00\x00\x03", END, END].concat());
    from_client.write_all(&reply).await.unwrap();
    let mut stream = open.await.unwrap();
    assert_eq!(stream.next_chunk().await, Some(Ok(Bytes::from_static(END))));
    assert!(stream.next_chunk().now_or_never().is_none());
    from_client.shutdown().await.unwrap();
    assert_eq!(stream.next_chunk().await, None);
    p.http.assert_idle();
}

#[tokio::test]
async fn router_preserves_opaque_chunks_and_applies_backpressure_before_the_next_pull() {
    let f = Fixture::bulk();
    let router = TransportRouter::tor_only(f.clock.clone());
    router.register_backend(Arc::new(f.client)).unwrap();
    router.add_peer_endpoint(f.peer.clone(), ADDRESS.clone());
    let caller = PeerId::from_u64(42);
    let accepted = accepted(f.dialer.pair(512)).with_peer_id(Some(caller.clone()));
    let (p, tx, producer) = Provider::channel();
    let chunks = [
        Bytes::from(vec![0x81; 8193]),
        Bytes::new(),
        Bytes::from_static(b"\x00\xff\r\n\r\n"),
    ];
    for chunk in &chunks {
        tx.try_send(Ok(chunk.clone())).unwrap();
    }
    let payload = Bytes::from(vec![0xfe; DEFAULT_MAX_REQUEST_BYTES]);
    let opts = StreamOptions::default()
        .with_max_chunk_bytes(8193)
        .with_max_total_bytes(Some(8199));
    let (served, ()) = tokio::join!(p.serve(accepted), async {
        let mut reader = router
            .open_stream(&f.peer, BULK, payload.clone(), opts)
            .await
            .unwrap();
        assert_eq!(tx.len(), 2, "writer may hold just the first blocked chunk");
        drop(tx);
        for chunk in chunks {
            assert_eq!(reader.next_chunk().await, Some(Ok(chunk)));
        }
        assert_eq!(reader.next_chunk().await, None);
    });
    served.unwrap();
    let (op, request, ctx) = p.received.lock().unwrap().take().unwrap();
    assert_eq!((op, request), (BULK, payload));
    assert_eq!(ctx.peer_id(), Some(&caller));
    assert_eq!(ctx.transport(), ADDRESS.kind);
    assert!(!ctx.is_cancelled() && !producer.is_cancelled());
    assert!(!f.dialer.attempts.lock().unwrap()[0].1.is_cancelled());
    assert_eq!(f.clock.pending_timers(), 0);
    p.http.assert_idle();
}

#[tokio::test]
async fn open_and_terminal_errors_use_the_same_mapping_and_never_signal_success() {
    let f = Fixture::bulk();
    for (cause, expected) in [
        (NotFound, NotFound),
        (TimedOut, TimedOut),
        (Rejected, Rejected),
        (Overloaded, Overloaded),
        (Cancelled, Overloaded),
        (Unreachable, Overloaded),
        (MalformedResponse, MalformedResponse),
    ] {
        let p = Provider::new(ready(Err(cause)));
        let (served, opened) = tokio::join!(
            p.serve(accepted(f.dialer.pair(256))),
            f.open(StreamOptions::default())
        );
        assert_eq!(served, Err(expected));
        assert_eq!(opened.unwrap_err(), expected);
        p.http.assert_idle();

        let first = Bytes::from_static(b"first");
        let p = Provider::stream(BoxChunkStream::from_chunks([Ok(first.clone()), Err(cause)]));
        let (served, opened) = tokio::join!(
            p.serve(accepted(f.dialer.pair(256))),
            f.open(StreamOptions::default())
        );
        assert_eq!(served, Err(expected));
        let mut reader = opened.unwrap();
        assert_eq!(reader.next_chunk().await, Some(Ok(first)));
        assert_eq!(reader.next_chunk().await, Some(Err(expected)));
        assert_eq!(reader.next_chunk().await, None);
        p.http.assert_idle();
    }
    assert_eq!(f.clock.pending_timers(), 0);
}

#[tokio::test]
async fn ambiguous_heads_truncation_bad_markers_and_trailing_data_fail_closed() {
    let f = Fixture::bulk();
    let head = "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.collective.stream\r\n";
    for response in [
        format!("{OK}Connection: close\r\n\r\n"),
        format!("{head}Connection: keep-alive\r\n\r\n"),
        format!("{head}Connection: close\r\nContent-Length: 0\r\n\r\n"),
        format!("{head}Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n"),
        format!("{head}Connection: close\r\nConnection: close\r\n\r\n"),
        "HTTP/1.1 404 Not Found\r\nContent-Length: 1\r\n\r\nx".to_string(),
        "x".repeat(wire::MAX_HEADER_BYTES),
    ] {
        let mut server = f.dialer.pair(wire::MAX_HEADER_BYTES);
        let mut open = f.open(StreamOptions::default());
        assert!(poll(&mut open).is_pending());
        server.write_all(response.as_bytes()).await.unwrap();
        assert_eq!(open.now_or_never().unwrap().unwrap_err(), MalformedResponse);
    }
    for suffix in [
        b"".as_slice(),
        b"\x02",
        b"\x00\x00",
        b"\x00\x00\xcc",
        b"\x00\x00\xc8x",
        b"\x01\x00",
        b"\x01\x00\x00\x00\x02a",
    ] {
        let (mut server, mut reader) = f.raw(StreamOptions::default()).await;
        server.write_all(ONE).await.unwrap();
        server.write_all(suffix).await.unwrap();
        server.shutdown().await.unwrap();
        assert_eq!(
            reader.next_chunk().await,
            Some(Ok(Bytes::from_static(b"x")))
        );
        assert_eq!(reader.next_chunk().await, Some(Err(MalformedResponse)));
        assert_eq!(reader.next_chunk().await, None);
    }
    assert_eq!(f.clock.pending_timers(), 0);
}

struct ResetAfter(Vec<u8>);

impl io::Read for ResetAfter {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.0.is_empty() {
            return Err(io::ErrorKind::ConnectionReset.into());
        }
        let n = buf.len().min(self.0.len());
        buf[..n].copy_from_slice(&self.0[..n]);
        self.0.drain(..n);
        Ok(n)
    }
}

impl io::Write for ResetAfter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn reset_inside_a_second_chunk_is_connection_loss_not_bad_framing() {
    let f = Fixture::bulk();
    let broken = ResetAfter([ACCEPT, ONE, b"\x01\x00\x00\x00\x02a"].concat());
    let connection = box_async_stream(AllowStdIo::new(broken));
    f.dialer
        .queued
        .lock()
        .unwrap()
        .push_back(Box::pin(ready(Ok(connection))));
    let mut reader = f.open(StreamOptions::default()).await.unwrap();
    assert_eq!(
        reader.next_chunk().await,
        Some(Ok(Bytes::from_static(b"x")))
    );
    assert_eq!(reader.next_chunk().await, Some(Err(Unreachable)));
    assert_eq!(f.request(CallOptions::default()).await, Err(Unreachable));
    assert_eq!(f.dialer.attempts.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn rejects_excess_lengths_before_waiting_for_payload_even_with_no_caller_cap() {
    let f = Fixture::bulk();
    for (chunk, total, declared) in [
        (1, None, 2_u32),
        (2, Some(2), 2),
        (usize::MAX, None, u32::MAX),
    ] {
        let opts = StreamOptions::default()
            .with_max_chunk_bytes(chunk)
            .with_max_total_bytes(total);
        let (mut server, mut reader) = f.raw(opts).await;
        server.write_all(ONE).await.unwrap();
        assert_eq!(
            reader.next_chunk().await,
            Some(Ok(Bytes::from_static(b"x")))
        );
        server.write_all(b"\x01").await.unwrap();
        server.write_all(&declared.to_be_bytes()).await.unwrap();
        assert_eq!(
            reader.next_chunk().now_or_never(),
            Some(Some(Err(MalformedResponse)))
        );
        assert!(server.write_all(b"x").await.is_err());
        assert_eq!(f.clock.pending_timers(), 0);
    }
}

#[tokio::test]
async fn producer_limits_bound_single_chunks_total_bytes_and_empty_chunk_runs() {
    let f = Fixture::bulk();
    for (size, allowed) in [
        (bulk::MAX_CHUNK_BYTES + 1, 0),
        (
            bulk::MAX_CHUNK_BYTES,
            bulk::MAX_TOTAL_BYTES as usize / bulk::MAX_CHUNK_BYTES,
        ),
        (0, bulk::MAX_CHUNKS),
    ] {
        let chunk = Bytes::from(vec![7; size]);
        let items = std::iter::repeat_n(Ok(chunk), allowed + 1);
        let p = Provider::stream(BoxChunkStream::from_chunks(items));
        let (served, ()) = tokio::join!(p.serve(accepted(f.dialer.pair(65536))), async {
            let mut reader = f
                .open(StreamOptions::default().with_max_chunk_bytes(usize::MAX))
                .await
                .unwrap();
            for _ in 0..allowed {
                assert_eq!(reader.next_chunk().await.unwrap().unwrap().len(), size);
            }
            assert_eq!(reader.next_chunk().await, Some(Err(MalformedResponse)));
        });
        assert_eq!(served, Err(MalformedResponse));
        assert!(p.context().is_cancelled());
        p.http.assert_idle();
    }
}

#[tokio::test]
async fn drop_or_cancel_retires_a_previously_pooled_connection_and_wakes_the_producer() {
    for cancel in [false, true] {
        let mut f = if cancel {
            Fixture::new(1, 2)
        } else {
            Fixture::new(2, 1)
        };
        f.client = f.client.with_bulk_streams();
        let (p, tx, producer) = Provider::channel();
        let mut server = p.serve(accepted(f.dialer.pair(512)));
        let mut request = f.request(CallOptions::default());
        assert!(poll(&mut request).is_pending());
        assert!(poll(&mut server).is_pending());
        assert_eq!(request.await, Ok(Bytes::new()));

        let parent = CancellationToken::new();
        let mut open = f.open(StreamOptions::default().with_cancel(parent.clone()));
        assert!(poll(&mut open).is_pending());
        tx.try_send(Ok(Bytes::from_static(b"x"))).unwrap();
        assert!(poll(&mut server).is_pending());
        let mut reader = open.await.unwrap();
        assert_eq!(
            reader.next_chunk().await,
            Some(Ok(Bytes::from_static(b"x")))
        );
        assert!(reader.next_chunk().now_or_never().is_none());
        let peer = if cancel {
            PeerId::from_u64(2)
        } else {
            f.peer.clone()
        };
        assert_eq!(
            f.client
                .request_endpoint(&peer, &ADDRESS, GET, Bytes::new(), CallOptions::default())
                .await,
            Err(Overloaded)
        );
        assert_eq!(f.dialer.attempts.lock().unwrap().len(), 1);
        assert_eq!(p.serve(accepted(duplex(1).1)).await, Err(Overloaded));
        if cancel {
            parent.cancel();
            assert_eq!(reader.next_chunk().await, Some(Err(Cancelled)));
        } else {
            drop(reader);
            assert!(!parent.is_cancelled());
        }
        // No new dial is queued. The next request must neither reuse the
        // unfinished exchange nor find its old slot busy.
        assert_eq!(
            f.request(CallOptions::default()).now_or_never(),
            Some(Err(Unreachable))
        );
        assert_eq!(f.dialer.attempts.lock().unwrap().len(), 2);
        assert_eq!(poll(&mut server), Poll::Ready(Err(Unreachable)));
        assert!(producer.is_cancelled() && tx.is_closed() && p.context().is_cancelled());
        assert_eq!(f.clock.pending_timers(), 0);
        p.http.assert_idle();
    }
}

#[tokio::test]
async fn open_deadline_covers_dial_writes_and_incomplete_acceptance() {
    let f = Fixture::bulk();
    f.dialer
        .queued
        .lock()
        .unwrap()
        .push_back(Box::pin(pending()));
    let opts = StreamOptions::default().with_open_timeout(SECOND);
    let mut dialing = f.open(opts.clone());
    assert!(poll(&mut dialing).is_pending());
    assert_eq!(f.open(opts.clone()).await.unwrap_err(), Overloaded);
    f.clock.advance(SECOND);
    assert_eq!(dialing.await.unwrap_err(), TimedOut);
    for capacity in [1, 512] {
        let mut server = f.dialer.pair(capacity);
        let mut open = f.open(opts.clone());
        assert!(poll(&mut open).is_pending());
        if capacity > 1 {
            server.write_all(&ACCEPT[..ACCEPT.len() - 1]).await.unwrap();
            assert!(poll(&mut open).is_pending());
        }
        f.clock.advance(SECOND);
        assert_eq!(open.await.unwrap_err(), TimedOut);
        assert!(server.write_all(b"x").await.is_err());
    }
    assert!(
        f.dialer
            .attempts
            .lock()
            .unwrap()
            .iter()
            .all(|(_, cancel)| cancel.is_cancelled())
    );
    assert!(!opts.cancel.is_cancelled());
    assert_eq!(f.clock.pending_timers(), 0);
}

#[tokio::test]
async fn dropping_an_open_or_timing_out_the_handler_cancels_the_server_call() {
    let f = Fixture::bulk();
    for expire in [false, true] {
        let p = Provider::new(pending());
        let mut server = p.serve(accepted(f.dialer.pair(512)));
        let mut open = f.open(StreamOptions::default());
        assert!(poll(&mut open).is_pending());
        assert!(poll(&mut server).is_pending());
        if expire {
            p.http.clock.advance(DEFAULT_STREAM_OPEN_TIMEOUT);
            assert_eq!(server.await, Err(TimedOut));
            assert_eq!(open.await.unwrap_err(), TimedOut);
        } else {
            drop(open);
            assert_eq!(poll(&mut server), Poll::Ready(Err(Unreachable)));
        }
        assert!(p.context().is_cancelled());
        p.http.assert_idle();
        assert_eq!(f.clock.pending_timers(), 0);
    }
}

#[tokio::test]
async fn partial_record_progress_cannot_restart_idle_time_or_extend_the_absolute_lifetime() {
    let f = Fixture::bulk();
    let opts = StreamOptions::default().with_idle_chunk_timeout(DurationNs::from_secs(3));
    let (mut server, mut reader) = f.raw(opts).await;
    for byte in &ONE[..3] {
        server.write_all(&[*byte]).await.unwrap();
        assert!(reader.next_chunk().now_or_never().is_none());
        f.clock.advance(SECOND);
    }
    server.write_all(&ONE[3..]).await.unwrap();
    assert_eq!(reader.next_chunk().await, Some(Err(TimedOut)));
    assert!(server.write_all(END).await.is_err());

    let opts = StreamOptions::default().with_idle_chunk_timeout(bulk::MAX_DURATION);
    let (mut server, mut reader) = f.raw(opts).await;
    let half = bulk::MAX_DURATION.checked_div(2).unwrap();
    assert!(reader.next_chunk().now_or_never().is_none());
    f.clock.advance(half);
    server.write_all(ONE).await.unwrap();
    assert_eq!(
        reader.next_chunk().await,
        Some(Ok(Bytes::from_static(b"x")))
    );
    assert!(reader.next_chunk().now_or_never().is_none());
    f.clock.advance(half);
    assert_eq!(reader.next_chunk().await, Some(Err(TimedOut)));
    assert_eq!(f.clock.pending_timers(), 0);
    assert!(server.write_all(END).await.is_err());
    assert_eq!(f.request(CallOptions::default()).await, Err(Unreachable));
}

#[tokio::test]
async fn shutdown_and_stalls_in_production_or_writes_release_both_sides() {
    let f = Fixture::bulk();
    for (shutdown, blocked_write) in [(true, false), (false, false), (false, true)] {
        let (p, tx, producer) = Provider::channel();
        let mut server = p.serve(accepted(f.dialer.pair(512)));
        let mut open = f.open(StreamOptions::default().with_cancel(p.http.stop.clone()));
        assert!(poll(&mut open).is_pending());
        assert!(poll(&mut server).is_pending());
        let mut reader = open.await.unwrap();
        assert!(reader.next_chunk().now_or_never().is_none());
        if blocked_write {
            tx.try_send(Ok(Bytes::from(vec![1; 1024]))).unwrap();
            assert!(poll(&mut server).is_pending());
            assert!(tx.is_empty());
        }
        if shutdown {
            p.http.stop.cancel();
            assert_eq!(server.await, Err(Cancelled));
            assert_eq!(reader.next_chunk().await, Some(Err(Cancelled)));
        } else {
            p.http.clock.advance(DEFAULT_STREAM_IDLE_CHUNK_TIMEOUT);
            assert_eq!(server.await, Err(TimedOut));
            // Once a write is partial, only a premature EOF can reach the reader.
            let observed = if blocked_write {
                MalformedResponse
            } else {
                TimedOut
            };
            assert_eq!(reader.next_chunk().await, Some(Err(observed)));
        }
        assert!(producer.is_cancelled() && tx.is_closed() && p.context().is_cancelled());
        p.http.assert_idle();
        assert_eq!(f.clock.pending_timers(), 0);
    }
}

#[tokio::test]
async fn timely_small_chunks_do_not_keep_a_server_permit_forever() {
    let (p, tx, producer) = Provider::channel();
    let (mut client, server) = duplex(1024);
    client.write_all(OPEN).await.unwrap();
    let mut serving = p.serve(accepted(server));
    assert!(poll(&mut serving).is_pending());
    let mut remaining = bulk::MAX_DURATION;
    let step = DEFAULT_STREAM_IDLE_CHUNK_TIMEOUT.saturating_sub(SECOND);
    while remaining > step {
        p.http.clock.advance(step);
        remaining = remaining.saturating_sub(step);
        tx.try_send(Ok(Bytes::from_static(b"x"))).unwrap();
        assert!(poll(&mut serving).is_pending());
        assert!(tx.is_empty());
    }
    p.http.clock.advance(remaining);
    assert_eq!(poll(&mut serving), Poll::Ready(Err(TimedOut)));
    assert!(producer.is_cancelled() && tx.is_closed() && p.context().is_cancelled());
    p.http.assert_idle();
}
