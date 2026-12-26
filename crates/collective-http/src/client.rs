use std::io;
use std::sync::Arc;

use collective_runtime::{BoxFuture, Clock, select_biased};
use collective_transport::{
    BoxAsyncStream, BoxChunkStream, Bytes, CallOptions, DEFAULT_MAX_RESPONSE_BYTES,
    EndpointDescriptor, EndpointTransport, OperationId, PeerId, StreamDialer, StreamOptions,
    TransportError, TransportKind,
};
use futures_util::FutureExt;
use futures_util::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::wire::{self, HeadError};

mod pool;

/// HTTP/1.1 backend for [`collective_transport::TransportRouter`].
///
/// The router chooses the endpoint and owns failover. This backend never
/// retries a request. It sends one bounded POST at a time per connection and
/// returns unverified bytes. Bulk stream opens are rejected without dialing.
///
/// One [`CallOptions::timeout`] covers the dial, write, flush and entire reply.
/// Cancellation, future drop or failure discards the connection and releases
/// its slot. Only a complete successful reply can leave a reusable connection.
/// A lost connection is `Unreachable`; a clean EOF inside a frame, invalid
/// HTTP or an oversized body is `MalformedResponse`.
pub struct HttpPeerTransport<D> {
    dialer: D,
    clock: Arc<dyn Clock>,
    pool: pool::Pool,
}

impl<D: StreamDialer> HttpPeerTransport<D> {
    /// Count dialing, busy and idle connections against both limits. Reuse
    /// requires the same peer and exact endpoint. Evict idle connections
    /// before returning [`TransportError::Overloaded`] without waiting.
    /// A zero limit disables admission. Dropping the backend closes the pool.
    #[must_use]
    pub fn new(
        dialer: D,
        clock: Arc<dyn Clock>,
        max_connections: usize,
        max_connections_per_peer: usize,
    ) -> Self {
        Self {
            dialer,
            clock,
            pool: pool::Pool::new(max_connections, max_connections_per_peer),
        }
    }
}

impl<D: StreamDialer> EndpointTransport for HttpPeerTransport<D> {
    fn kind(&self) -> TransportKind {
        self.dialer.kind()
    }

    fn request_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let cancel = opts.cancel.child_token();
            let guard = cancel.drop_guard();
            let deadline = self.clock.now().saturating_add(opts.timeout);
            // A dial or exchange can finish without yielding to the timer.
            let check_deadline = || {
                if cancel.is_cancelled() {
                    Err(TransportError::Cancelled)
                } else if self.clock.now() >= deadline {
                    Err(TransportError::TimedOut)
                } else {
                    Ok(())
                }
            };
            let call = async {
                if endpoint.kind != self.kind() {
                    return Err(TransportError::Rejected);
                }
                let body = wire::encode_request_body(&op, &payload)?;
                let mut slot = self.pool.checkout(peer, endpoint)?;
                let mut stream = match slot.stream.take() {
                    Some(stream) => stream,
                    None => self.dialer.dial(endpoint, cancel.clone()).await?,
                };
                check_deadline()?;
                let (bytes, close) = exchange(&mut stream, &body, opts.max_response_bytes).await?;
                check_deadline()?;
                if !close {
                    slot.stream = Some(stream);
                }
                Ok(bytes)
            };
            let bytes = select_biased! {
                () = cancel.cancelled() => return Err(TransportError::Cancelled),
                () = self.clock.sleep_until(deadline) => return Err(TransportError::TimedOut),
                result = call => result?,
            };
            let _ = guard.disarm();
            Ok(bytes)
        })
    }

    fn open_stream_endpoint<'a>(
        &'a self,
        _: &'a PeerId,
        _: &'a EndpointDescriptor,
        _: OperationId,
        _: Bytes,
        _: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}

fn io_error(error: io::Error) -> TransportError {
    match error.kind() {
        io::ErrorKind::TimedOut => TransportError::TimedOut,
        _ => TransportError::Unreachable,
    }
}

async fn exchange(
    stream: &mut BoxAsyncStream,
    body: &[u8],
    max_response_bytes: usize,
) -> Result<(Bytes, bool), TransportError> {
    use TransportError::MalformedResponse;

    let head = wire::request_head(body.len());
    stream.write_all(head.as_bytes()).await.map_err(io_error)?;
    stream.write_all(body).await.map_err(io_error)?;
    stream.flush().await.map_err(io_error)?;

    let mut input = BufReader::new(stream);
    let bytes = match wire::read_head(&mut input).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return Err(TransportError::Unreachable),
        Err(HeadError::Io(error)) => return Err(io_error(error)),
        Err(HeadError::Truncated | HeadError::Invalid(_)) => return Err(MalformedResponse),
    };
    let head = wire::parse_response_head(&bytes)?;
    let status = wire::classify_status(head.status);
    let cap = match status {
        Ok(()) => max_response_bytes.min(DEFAULT_MAX_RESPONSE_BYTES),
        Err(MalformedResponse) => return Err(MalformedResponse),
        Err(_) => 0,
    };
    let limit = head.length.unwrap_or(cap);
    if limit > cap {
        return Err(MalformedResponse);
    }

    let mut reply = Vec::new();
    while head.length != Some(reply.len()) {
        let chunk = input.fill_buf().await.map_err(io_error)?;
        if chunk.is_empty() {
            if head.length.is_some() {
                return Err(MalformedResponse);
            }
            break;
        }
        if chunk.len() > limit - reply.len() {
            return Err(MalformedResponse);
        }
        reply.extend_from_slice(chunk);
        let n = chunk.len();
        input.consume_unpin(n);
    }
    // No pipelining: any trailing bytes violate the frame. EOF or a reset
    // after the complete reply only prevents reuse; don't wait for either.
    let mut close = head.close;
    if head.length.is_some()
        && let Some(next) = input.fill_buf().now_or_never()
    {
        if next.is_ok_and(|bytes| !bytes.is_empty()) {
            return Err(MalformedResponse);
        }
        close = true;
    }
    status?;
    Ok((reply.into(), close))
}
