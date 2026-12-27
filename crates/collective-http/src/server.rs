use std::io;

use collective_runtime::{
    CancellationToken, Clock, InstantNs, Semaphore, TryAcquireError, select_biased,
};
use collective_transport::{
    AcceptedStream, BoxAsyncStream, BoxChunkStream, Bytes, DEFAULT_CALL_TIMEOUT,
    DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_STREAM_OPEN_TIMEOUT, OperationId, PeerContext, PeerHandler,
    TransportError,
};
use futures_util::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use http::StatusCode;

use crate::wire::{self, HeadError, Route};

mod stream;

const MAX_REQUESTS_PER_CONNECTION: usize = 64;

/// Serve sequential bounded calls on one accepted stream, without spawning tasks.
///
/// Share `connections` across accepts. Saturation drops the stream immediately
/// with `Overloaded`, without queuing a reader or a blocked rejection writer.
/// A closed semaphore stops admission; cancelling `shutdown` also interrupts
/// active work. Dropping this future cancels the current call and releases its
/// permit. Only `accepted` supplies authentication and the transport kind.
/// Stream opens are rejected before dispatch.
///
/// Each request has one absolute [`DEFAULT_CALL_TIMEOUT`] for headers, body
/// and handler together, then one for writing, flushing and closing. Progress
/// never resets either deadline. The server closes after 64 requests, on
/// `Connection: close`, or on any failure. Clean EOF between calls succeeds.
/// A sent error returns its [`wire::classify_status`] result; connection loss,
/// shutdown and stalled writes return `Unreachable`, `Cancelled` and `TimedOut`
/// respectively, without attempting another response.
pub async fn serve_connection(
    accepted: AcceptedStream,
    handler: &dyn PeerHandler,
    clock: &dyn Clock,
    connections: &Semaphore,
    shutdown: &CancellationToken,
) -> Result<(), TransportError> {
    serve(accepted, handler, clock, connections, shutdown, false).await
}

/// Like [`serve_connection`], but also admit experimental [`wire::STREAM_OPERATIONS`].
///
/// One [`DEFAULT_STREAM_OPEN_TIMEOUT`] covers the request, handler and
/// successful response head. Each subsequent pull, write and flush together
/// get one [`collective_transport::DEFAULT_STREAM_IDLE_CHUNK_TIMEOUT`], within
/// the absolute [`wire::bulk::MAX_DURATION`]. Keep the connection permit and
/// observe peer disconnect and shutdown through the final record and close.
pub async fn serve_connection_with_bulk_streams(
    accepted: AcceptedStream,
    handler: &dyn PeerHandler,
    clock: &dyn Clock,
    connections: &Semaphore,
    shutdown: &CancellationToken,
) -> Result<(), TransportError> {
    serve(accepted, handler, clock, connections, shutdown, true).await
}

async fn serve(
    accepted: AcceptedStream,
    handler: &dyn PeerHandler,
    clock: &dyn Clock,
    connections: &Semaphore,
    shutdown: &CancellationToken,
    allow_bulk: bool,
) -> Result<(), TransportError> {
    if shutdown.is_cancelled() {
        return Err(TransportError::Cancelled);
    }
    let _permit = connections.try_acquire().map_err(|err| match err {
        TryAcquireError::Closed => TransportError::Cancelled,
        TryAcquireError::NoPermits => TransportError::Overloaded,
    })?;
    let connection = accepted.peer_context(shutdown.clone());
    let work = serve_requests(
        accepted.into_stream(),
        &connection,
        handler,
        clock,
        allow_bulk,
    );
    match connection.session() {
        Some(session) => session.validity().guard(work).await,
        None => work.await,
    }
}

async fn serve_requests(
    mut stream: BoxAsyncStream,
    connection: &PeerContext,
    handler: &dyn PeerHandler,
    clock: &dyn Clock,
    allow_bulk: bool,
) -> Result<(), TransportError> {
    for turn in 1..=MAX_REQUESTS_PER_CONNECTION {
        connection.check()?;
        let ctx = connection.child();
        let guard = ctx.cancel().drop_guard();
        let start = clock.now();
        let result = select_biased! {
            () = ctx.cancel().cancelled() => return Err(TransportError::Cancelled),
            result = exchange(&mut stream, handler, &ctx, clock, start, allow_bulk) => result,
        };
        connection.check()?;
        let (status, bytes, close) = match result {
            Ok(None) => return Ok(()),
            Ok(Some(Reply::Stream(chunks))) => {
                stream::send(&mut stream, chunks, clock, start, ctx.cancel()).await?;
                let _ = guard.disarm();
                return Ok(());
            }
            Ok(Some(Reply::Body(bytes, close))) => (
                StatusCode::OK,
                bytes,
                close || turn == MAX_REQUESTS_PER_CONNECTION,
            ),
            Err(Failure::Disconnected) => return Err(TransportError::Unreachable),
            Err(Failure::Reply(status)) => {
                ctx.cancel().cancel();
                (status, Bytes::new(), true)
            }
        };
        select_biased! {
            () = connection.cancel().cancelled() => return Err(TransportError::Cancelled),
            () = clock.sleep(DEFAULT_CALL_TIMEOUT) => return Err(TransportError::TimedOut),
            sent = send(&mut stream, status, &bytes, close) =>
                sent.map_err(|_| TransportError::Unreachable)?,
        }
        let _ = guard.disarm();
        if close {
            return wire::classify_status(status);
        }
    }
    Ok(())
}

enum Failure {
    Disconnected,
    Reply(StatusCode),
}

impl From<io::Error> for Failure {
    fn from(_: io::Error) -> Self {
        Self::Disconnected
    }
}

impl From<StatusCode> for Failure {
    fn from(status: StatusCode) -> Self {
        Self::Reply(status)
    }
}

struct Request {
    route: Route,
    op: OperationId,
    payload: Bytes,
    close: bool,
}

enum Reply {
    Body(Bytes, bool),
    Stream(BoxChunkStream),
}

impl Request {
    async fn dispatch(
        self,
        handler: &dyn PeerHandler,
        ctx: &PeerContext,
    ) -> Result<Reply, TransportError> {
        match self.route {
            Route::Request => {
                let bytes = handler.handle_request(ctx, self.op, self.payload).await?;
                if bytes.len() > DEFAULT_MAX_RESPONSE_BYTES {
                    return Err(TransportError::MalformedResponse);
                }
                Ok(Reply::Body(bytes, self.close))
            }
            Route::Stream => handler
                .handle_stream(ctx, self.op, self.payload)
                .await
                .map(Reply::Stream),
        }
    }
}

async fn receive(
    input: &mut BufReader<&mut BoxAsyncStream>,
    allow_bulk: bool,
) -> Result<Option<Request>, Failure> {
    let bytes = match wire::read_head(input).await {
        Ok(None) => return Ok(None),
        Ok(Some(bytes)) => bytes,
        Err(HeadError::Io(_) | HeadError::Truncated) => return Err(Failure::Disconnected),
        Err(HeadError::Invalid(status)) => return Err(Failure::Reply(status)),
    };
    let head = wire::parse_request_head(&bytes, allow_bulk)?;
    let mut prefix = [0];
    input.read_exact(&mut prefix).await?;
    let (name_len, payload_len) = head.body_lengths(prefix[0])?;
    let mut name = [0; OperationId::MAX_LEN];
    input.read_exact(&mut name[..name_len]).await?;
    let op = head.route.decode_operation(&name[..name_len])?;
    let mut payload = vec![0; payload_len];
    input.read_exact(&mut payload).await?;
    Ok(Some(Request {
        route: head.route,
        op,
        payload: payload.into(),
        close: head.close,
    }))
}

async fn exchange(
    stream: &mut BoxAsyncStream,
    handler: &dyn PeerHandler,
    ctx: &PeerContext,
    clock: &dyn Clock,
    start: InstantNs,
    allow_bulk: bool,
) -> Result<Option<Reply>, Failure> {
    let mut input = BufReader::new(stream);
    let deadline = start.saturating_add(DEFAULT_CALL_TIMEOUT);
    let request = select_biased! {
        () = clock.sleep_until(deadline) => return Err(StatusCode::REQUEST_TIMEOUT.into()),
        request = receive(&mut input, allow_bulk) => request?,
    };
    let Some(request) = request else {
        return Ok(None);
    };

    // One outstanding call: EOF cancels a pending handler, and any additional
    // bytes before its reply are an unsupported pipelined request.
    let deadline = match request.route {
        Route::Request => deadline,
        Route::Stream => start.saturating_add(DEFAULT_STREAM_OPEN_TIMEOUT),
    };
    let result = select_biased! {
        () = clock.sleep_until(deadline) => return Err(StatusCode::GATEWAY_TIMEOUT.into()),
        next = input.fill_buf() => return Err(if next?.is_empty() {
            Failure::Disconnected
        } else {
            Failure::Reply(StatusCode::BAD_REQUEST)
        }),
        result = request.dispatch(handler, ctx) => result,
    };
    Ok(Some(result.map_err(wire::handler_status)?))
}

async fn send(
    stream: &mut BoxAsyncStream,
    status: StatusCode,
    bytes: &[u8],
    close: bool,
) -> io::Result<()> {
    let head = wire::response_head(status, bytes.len(), close);
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(bytes).await?;
    stream.flush().await?;
    if close {
        stream.close().await?;
    }
    Ok(())
}
