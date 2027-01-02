use std::io;

use collective_runtime::{
    CancellationToken, Clock, InstantNs, Semaphore, TryAcquireError, select_biased,
};
use collective_transport::{
    AcceptedStream, BoxAsyncStream, BoxChunkStream, Bytes, DEFAULT_CALL_TIMEOUT,
    DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_STREAM_OPEN_TIMEOUT, OperationId, PeerContext, PeerHandler,
    RequestReply, SessionValidity, TransportError, VerifiedSession,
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
/// On a verified connection, refresh admission after receiving each request
/// and guard dispatch and response writes with both that operation's session
/// lease and any narrower [`RequestReply`] grant and resource permit returned
/// by `handler`.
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
        let mut input = BufReader::new(&mut stream);
        let request = select_biased! {
            () = ctx.cancel().cancelled() => return Err(TransportError::Cancelled),
            () = clock.sleep_until(start.saturating_add(DEFAULT_CALL_TIMEOUT)) =>
                Err(Failure::Reply(StatusCode::REQUEST_TIMEOUT)),
            result = receive(&mut input, allow_bulk) => result,
        };
        connection.check()?;
        let Some(request) = request.transpose() else {
            return Ok(());
        };
        // Refresh admission after waiting for this request, not when the
        // previous response finished. Keep that grant through the last byte.
        let validity = ctx.session().map(VerifiedSession::for_call).transpose()?;
        let respond = async {
            let result = match request {
                Ok(request) => {
                    let dispatch = exchange(
                        request,
                        &mut input,
                        handler,
                        &ctx,
                        validity.as_ref(),
                        clock,
                        start,
                    );
                    select_biased! {
                        () = ctx.cancel().cancelled() => return Err(TransportError::Cancelled),
                        result = dispatch => result,
                    }
                }
                Err(error) => Err(error),
            };
            connection.check()?;
            if let Some(call) = &validity {
                call.check()?;
            }
            let stream = input.into_inner();
            let (status, reply, close) = match result {
                Ok(Reply::Stream(chunks)) => {
                    stream::send(stream, chunks, clock, start, ctx.cancel()).await?;
                    return Ok(true);
                }
                Ok(Reply::Body(reply, close)) => (
                    StatusCode::OK,
                    reply,
                    close || turn == MAX_REQUESTS_PER_CONNECTION,
                ),
                Err(Failure::Disconnected) => return Err(TransportError::Unreachable),
                Err(Failure::Reply(status)) => {
                    ctx.cancel().cancel();
                    (status, RequestReply::new(Bytes::new()), true)
                }
            };
            let write = async {
                select_biased! {
                    () = connection.cancel().cancelled() => return Err(TransportError::Cancelled),
                    () = clock.sleep(DEFAULT_CALL_TIMEOUT) => return Err(TransportError::TimedOut),
                    sent = send(
                        stream,
                        status,
                        reply.bytes(),
                        close,
                        validity.as_ref(),
                        reply.validity(),
                    ) => sent?,
                }
                Ok(())
            };
            match reply.validity() {
                Some(reply_validity) => reply_validity.guard(write).await?,
                None => write.await?,
            }
            drop(reply);
            wire::classify_status(status)?;
            Ok(close)
        };
        let close = match &validity {
            Some(call) => call.guard(respond).await?,
            None => respond.await?,
        };
        let _ = guard.disarm();
        if close {
            return Ok(());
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
    Body(RequestReply, bool),
    Stream(BoxChunkStream),
}

impl Request {
    async fn dispatch(
        self,
        handler: &dyn PeerHandler,
        ctx: &PeerContext,
        validity: Option<&SessionValidity>,
    ) -> Result<Reply, TransportError> {
        ctx.check()?;
        if let Some(call) = validity {
            call.check()?;
        }
        match self.route {
            Route::Request => {
                let reply = handler
                    .handle_request_reply(ctx, self.op, self.payload)
                    .await?;
                reply.check()?;
                if reply.bytes().len() > DEFAULT_MAX_RESPONSE_BYTES {
                    return Err(TransportError::MalformedResponse);
                }
                Ok(Reply::Body(reply, self.close))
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
    request: Request,
    input: &mut BufReader<&mut BoxAsyncStream>,
    handler: &dyn PeerHandler,
    ctx: &PeerContext,
    validity: Option<&SessionValidity>,
    clock: &dyn Clock,
    start: InstantNs,
) -> Result<Reply, Failure> {
    // One outstanding call: EOF cancels a pending handler, and any additional
    // bytes before its reply are an unsupported pipelined request.
    let deadline = match request.route {
        Route::Request => start.saturating_add(DEFAULT_CALL_TIMEOUT),
        Route::Stream => start.saturating_add(DEFAULT_STREAM_OPEN_TIMEOUT),
    };
    let result = select_biased! {
        () = clock.sleep_until(deadline) => return Err(StatusCode::GATEWAY_TIMEOUT.into()),
        next = input.fill_buf() => return Err(if next?.is_empty() {
            Failure::Disconnected
        } else {
            Failure::Reply(StatusCode::BAD_REQUEST)
        }),
        result = request.dispatch(handler, ctx, validity) => result,
    };
    Ok(result.map_err(wire::handler_status)?)
}

async fn send(
    stream: &mut BoxAsyncStream,
    status: StatusCode,
    bytes: &[u8],
    close: bool,
    validity: Option<&SessionValidity>,
    reply_validity: Option<&SessionValidity>,
) -> Result<(), TransportError> {
    let lost = |_| TransportError::Unreachable;
    let check = || -> Result<(), TransportError> {
        if let Some(call) = validity {
            call.check()?;
        }
        if let Some(reply) = reply_validity {
            reply.check()?;
        }
        Ok(())
    };
    let head = wire::response_head(status, bytes.len(), close);
    for mut part in [head.as_bytes(), bytes] {
        while !part.is_empty() {
            // A short write can withdraw a grant without yielding.
            check()?;
            let n = stream.write(part).await.map_err(lost)?;
            if n == 0 {
                return Err(TransportError::Unreachable);
            }
            part = &part[n..];
        }
    }
    check()?;
    stream.flush().await.map_err(lost)?;
    if close {
        check()?;
        stream.close().await.map_err(lost)?;
    }
    Ok(())
}
