use std::sync::Arc;

use collective_runtime::{BoxFuture, CancellationToken, Clock, InstantNs, select_biased};
use collective_transport::{
    BoxAsyncStream, BoxChunkStream, Bytes, CallOptions, DEFAULT_MAX_RESPONSE_BYTES,
    EndpointDescriptor, EndpointTransport, OperationId, PeerId, SessionCall, StreamDialer,
    StreamOptions, TransportError, TransportKind,
};
use futures_util::FutureExt;
use futures_util::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

use crate::io_error;
use crate::wire::{self, HeadError, Route};

mod pool;
mod scoped;
mod stream;

#[derive(Clone, Copy)]
enum Destination<'a> {
    Endpoint(&'a PeerId, &'a EndpointDescriptor),
    Session(&'a pool::Slot, &'a SessionCall),
}

/// HTTP/1.1 backend for [`collective_transport::TransportRouter`].
///
/// The router chooses the endpoint and owns failover. This backend never
/// retries a request. It sends one bounded POST at a time per connection and
/// returns unverified bytes. Bulk stream opens are rejected without dialing
/// unless explicitly enabled with [`Self::with_bulk_streams`].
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
    allow_bulk: bool,
}

impl<D: StreamDialer> HttpPeerTransport<D> {
    /// Count dialing, busy and idle connections against both limits. Reuse
    /// requires the same peer and exact endpoint for ordinary calls, or
    /// the original verified channel for [`Self::register_session_dialer`].
    /// Evict idle connections before returning [`TransportError::Overloaded`]
    /// without waiting.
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
            allow_bulk: false,
        }
    }

    /// Enable experimental [`wire::STREAM_OPERATIONS`] on supplied streams.
    /// [`StreamOptions`] can tighten the [`wire::bulk`] limits. The open
    /// deadline covers dialing through acceptance; each pull has one idle
    /// deadline for a complete record. The absolute lifetime includes both.
    /// A stream occupies a normal connection slot until completion, error
    /// or drop, and never returns its connection to the idle pool.
    #[must_use]
    pub fn with_bulk_streams(mut self) -> Self {
        self.allow_bulk = true;
        self
    }

    fn check_active(
        &self,
        cancel: &CancellationToken,
        deadline: InstantNs,
    ) -> Result<(), TransportError> {
        if cancel.is_cancelled() {
            Err(TransportError::Cancelled)
        } else if self.clock.now() >= deadline {
            Err(TransportError::TimedOut)
        } else {
            Ok(())
        }
    }

    async fn post(
        &self,
        destination: Destination<'_>,
        route: Route,
        body: &[u8],
        cancel: &CancellationToken,
        deadline: InstantNs,
    ) -> Result<(pool::Slot, BufReader<BoxAsyncStream>, wire::ResponseHead), TransportError> {
        let (slot, cached) = match destination {
            Destination::Endpoint(peer, endpoint) => {
                if endpoint.kind != self.kind() {
                    return Err(TransportError::Rejected);
                }
                self.pool.reserve(peer, Some(endpoint))?
            }
            Destination::Session(channel, call) => {
                let (slot, stream) = channel.checkout(call)?;
                (slot, Some(stream))
            }
        };
        // Probe for EOF, reset or unsolicited bytes before writing. A
        // verified channel can never substitute another socket, even here.
        let mut stream = if let Some(mut stream) = cached
            && stream.read(&mut [0]).now_or_never().is_none()
        {
            stream
        } else {
            let Destination::Endpoint(_, endpoint) = destination else {
                return Err(TransportError::Unreachable);
            };
            self.dialer.dial(endpoint, cancel.clone()).await?
        };
        // A dial or exchange can finish without yielding to the timer.
        self.check_active(cancel, deadline)?;
        if let Destination::Session(_, call) = destination {
            call.check()?;
        }
        let head = route.request_head(body.len());
        stream.write_all(head.as_bytes()).await.map_err(io_error)?;
        stream.write_all(body).await.map_err(io_error)?;
        stream.flush().await.map_err(io_error)?;

        let mut input = BufReader::new(stream);
        let bytes = match wire::read_head(&mut input).await {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Err(TransportError::Unreachable),
            Err(HeadError::Io(error)) => return Err(io_error(error)),
            Err(HeadError::Truncated | HeadError::Invalid(_)) => {
                return Err(TransportError::MalformedResponse);
            }
        };
        let head = wire::parse_response_head(&bytes, route)?;
        if let Err(error) = wire::classify_status(head.status) {
            if error != TransportError::MalformedResponse {
                read_body(&mut input, &head, 0).await?;
            }
            return Err(error);
        }
        Ok((slot, input, head))
    }

    fn request_on<'a>(
        &'a self,
        destination: Destination<'a>,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let cancel = opts.cancel.child_token();
            let guard = cancel.drop_guard();
            let deadline = self.clock.now().saturating_add(opts.timeout);
            let call = async {
                let body = wire::encode_request_body(&op, &payload)?;
                let (slot, mut input, head) = self
                    .post(destination, Route::Request, &body, &cancel, deadline)
                    .await?;
                let (bytes, close) = read_body(&mut input, &head, opts.max_response_bytes).await?;
                if let Destination::Session(_, call) = destination {
                    call.check()?;
                }
                self.check_active(&cancel, deadline)?;
                if !close {
                    slot.recycle(input.into_inner())?;
                }
                let _ = guard.disarm();
                Ok(bytes)
            };
            select_biased! {
                () = cancel.cancelled() => Err(TransportError::Cancelled),
                () = self.clock.sleep_until(deadline) => Err(TransportError::TimedOut),
                result = call => result,
            }
        })
    }

    fn open_stream_on<'a>(
        &'a self,
        destination: Destination<'a>,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            if !self.allow_bulk {
                return Err(TransportError::Rejected);
            }
            let cancel = opts.cancel.child_token();
            let guard = cancel.drop_guard();
            let start = self.clock.now();
            let expires = start.saturating_add(wire::bulk::MAX_DURATION);
            let deadline = expires.min(start.saturating_add(opts.open_timeout));
            let open = async {
                let body = Route::Stream.encode_body(&op, &payload)?;
                self.post(destination, Route::Stream, &body, &cancel, deadline)
                    .await
            };
            let (slot, input, _) = select_biased! {
                () = cancel.cancelled() => return Err(TransportError::Cancelled),
                () = self.clock.sleep_until(deadline) => return Err(TransportError::TimedOut),
                result = open => result?,
            };
            self.check_active(&cancel, deadline)?;
            Ok(stream::response(
                input,
                slot,
                self.clock.clone(),
                expires,
                &opts,
                guard.disarm(),
            ))
        })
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
        self.request_on(Destination::Endpoint(peer, endpoint), op, payload, opts)
    }

    fn open_stream_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.open_stream_on(Destination::Endpoint(peer, endpoint), op, payload, opts)
    }
}

async fn read_body(
    input: &mut BufReader<BoxAsyncStream>,
    head: &wire::ResponseHead,
    max_response_bytes: usize,
) -> Result<(Bytes, bool), TransportError> {
    use TransportError::MalformedResponse;

    let cap = max_response_bytes.min(DEFAULT_MAX_RESPONSE_BYTES);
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
    Ok((reply.into(), close))
}
