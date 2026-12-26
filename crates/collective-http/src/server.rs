use std::io;

use collective_runtime::{CancellationToken, Clock, Semaphore, TryAcquireError, select_biased};
use collective_transport::{
    AcceptedStream, BoxAsyncStream, Bytes, DEFAULT_CALL_TIMEOUT, DEFAULT_MAX_RESPONSE_BYTES,
    OperationId, PeerContext, PeerHandler, TransportError,
};
use futures_util::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use http::StatusCode;

use crate::wire::{self, MAX_HEADER_BYTES};

const MAX_REQUESTS_PER_CONNECTION: usize = 64;

/// Serve sequential bounded calls on one accepted stream, without spawning tasks.
///
/// Share `connections` across accepts. Saturation drops the stream immediately
/// with `Overloaded`, without queuing a reader or a blocked rejection writer.
/// A closed semaphore stops admission; cancelling `shutdown` also interrupts
/// active work. Dropping this future cancels the current call and releases its
/// permit. Only `accepted` supplies authentication and the transport kind.
///
/// Each request has one absolute [`DEFAULT_CALL_TIMEOUT`] for headers, body
/// and handler together, then one for writing, flushing and closing. Progress
/// never resets either deadline. The server closes after 64 requests, on
/// `Connection: close`, or on any failure. Clean EOF between calls succeeds.
/// A sent error returns its [`wire::classify_status`] result; connection loss,
/// shutdown and stalled writes return `Unreachable`, `Cancelled` and `TimedOut`
/// respectively, without attempting another response.
pub async fn serve_connection(
    mut accepted: AcceptedStream,
    handler: &dyn PeerHandler,
    clock: &dyn Clock,
    connections: &Semaphore,
    shutdown: &CancellationToken,
) -> Result<(), TransportError> {
    if shutdown.is_cancelled() {
        return Err(TransportError::Cancelled);
    }
    let _permit = connections.try_acquire().map_err(|err| match err {
        TryAcquireError::Closed => TransportError::Cancelled,
        TryAcquireError::NoPermits => TransportError::Overloaded,
    })?;
    for turn in 1..=MAX_REQUESTS_PER_CONNECTION {
        let ctx = accepted.peer_context(shutdown.child_token());
        let guard = ctx.cancel().drop_guard();
        let result = select_biased! {
            () = ctx.cancel().cancelled() => return Err(TransportError::Cancelled),
            result = exchange(&mut accepted.stream, handler, &ctx, clock) => result,
        };
        let (status, bytes, close) = match result {
            Ok(None) => return Ok(()),
            Ok(Some((bytes, close))) => (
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
            () = shutdown.cancelled() => return Err(TransportError::Cancelled),
            () = clock.sleep(DEFAULT_CALL_TIMEOUT) => return Err(TransportError::TimedOut),
            sent = send(&mut accepted.stream, status, &bytes, close) =>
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
    op: OperationId,
    payload: Bytes,
    close: bool,
}

async fn receive(input: &mut BufReader<&mut BoxAsyncStream>) -> Result<Option<Request>, Failure> {
    // Limit the reader itself: even an unterminated first line is bounded.
    let mut limited = (&mut *input).take(MAX_HEADER_BYTES as u64);
    let mut bytes = Vec::new();
    loop {
        let n = limited.read_until(b'\n', &mut bytes).await?;
        if n == 0 {
            return if bytes.is_empty() {
                Ok(None)
            } else {
                Err(Failure::Disconnected)
            };
        }
        if n == 2 && bytes.ends_with(b"\r\n") {
            break;
        }
        if bytes.len() == MAX_HEADER_BYTES {
            return Err(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE.into());
        }
        if !bytes.ends_with(b"\r\n") {
            return Err(StatusCode::BAD_REQUEST.into());
        }
    }
    let head = wire::parse_head(&bytes)?;
    let mut prefix = [0];
    input.read_exact(&mut prefix).await?;
    let (name_len, payload_len) = head.body_lengths(prefix[0])?;
    let mut name = [0; OperationId::MAX_LEN];
    input.read_exact(&mut name[..name_len]).await?;
    let op = wire::decode_operation(&name[..name_len])?;
    let mut payload = vec![0; payload_len];
    input.read_exact(&mut payload).await?;
    Ok(Some(Request {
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
) -> Result<Option<(Bytes, bool)>, Failure> {
    let mut input = BufReader::new(stream);
    let deadline = clock.now().saturating_add(DEFAULT_CALL_TIMEOUT);
    let request = select_biased! {
        () = clock.sleep_until(deadline) => return Err(StatusCode::REQUEST_TIMEOUT.into()),
        request = receive(&mut input) => request?,
    };
    let Some(request) = request else {
        return Ok(None);
    };

    // One outstanding call: EOF cancels a pending handler, and any additional
    // bytes before its reply are an unsupported pipelined request.
    let result = select_biased! {
        () = clock.sleep_until(deadline) => return Err(StatusCode::GATEWAY_TIMEOUT.into()),
        next = input.fill_buf() => return Err(if next?.is_empty() {
            Failure::Disconnected
        } else {
            Failure::Reply(StatusCode::BAD_REQUEST)
        }),
        result = async { handler.handle_request(ctx, request.op, request.payload).await } => result,
    };
    let bytes = result.map_err(wire::handler_status)?;
    if bytes.len() > DEFAULT_MAX_RESPONSE_BYTES {
        return Err(StatusCode::INTERNAL_SERVER_ERROR.into());
    }
    Ok(Some((bytes, request.close)))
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
