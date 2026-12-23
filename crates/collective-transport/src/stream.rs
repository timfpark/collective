//! Pull-based, backpressured, cancellable chunked byte streams (ADR 0006).
//!
//! [`BoxChunkStream`] yields ordered `Result<Bytes, TransportError>` chunks
//! on demand. Consumers naturally apply backpressure by polling the next chunk
//! only after verifying and storing the previous one, and dropping the stream
//! immediately cancels the underlying transfer and releases permits.

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use collective_runtime::{
    BoxFuture, CancellationToken, CancelledFuture, Clock, DropGuard, DurationNs, Receiver,
    TryRecvError,
};
use futures_core::Stream;

use crate::error::TransportError;
use crate::options::StreamOptions;

/// Low-level pull-based async stream of byte chunks or [`TransportError`]s.
pub trait ChunkStream: Send {
    /// Poll for the next byte chunk from the stream.
    ///
    /// Returning `Poll::Ready(None)` indicates a clean protocol end-of-stream.
    fn poll_next_chunk(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>>;
}

impl<S: ChunkStream + ?Sized> ChunkStream for Pin<Box<S>> {
    fn poll_next_chunk(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        self.get_mut().as_mut().poll_next_chunk(cx)
    }
}

/// Type-erased, pull-based, backpressured byte-chunk stream with synchronous
/// cancellation on early drop (ADR 0006).
///
/// Once the stream reaches clean end-of-stream (`None`) or yields any
/// `Err(TransportError)`, it drops the inner stream immediately and fuses so
/// any further polls return `Poll::Ready(None)`.
pub struct BoxChunkStream {
    // Field drop order is significant: `cancel_guard` drops BEFORE `inner` so
    // any producer woken by `inner` dropping (for example, a closed bounded
    // channel) already observes `stream_cancel.is_cancelled() == true`.
    cancel_guard: Option<DropGuard>,
    cancelled_fut: Option<CancelledFuture>,
    inner: Option<Pin<Box<dyn ChunkStream + Send>>>,
}

impl fmt::Debug for BoxChunkStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoxChunkStream")
            .field("active", &self.inner.is_some())
            .field("has_cancel_guard", &self.cancel_guard.is_some())
            .finish()
    }
}

impl BoxChunkStream {
    /// Wrap any [`ChunkStream`] in a [`BoxChunkStream`].
    #[must_use]
    pub fn new<S>(stream: S) -> Self
    where
        S: ChunkStream + 'static,
    {
        Self {
            cancel_guard: None,
            cancelled_fut: None,
            inner: Some(Box::pin(stream)),
        }
    }

    /// Wrap a [`ChunkStream`] and bind its lifecycle to a stream-scoped
    /// [`CancellationToken`].
    ///
    /// - If `stream_cancel` (or any ancestor token) is cancelled before clean
    ///   end-of-stream, polling yields `Some(Err(TransportError::Cancelled))`
    ///   and drops the inner stream immediately.
    /// - If this [`BoxChunkStream`] is dropped before reaching clean
    ///   end-of-stream (`None`), `stream_cancel` is cancelled synchronously.
    /// - Reaching clean end-of-stream disarms the drop guard without cancelling
    ///   `stream_cancel`.
    ///
    /// Callers passing a shared parent token should pass
    /// `parent.child_token()` so dropping one stream never cancels unrelated
    /// operations.
    #[must_use]
    pub fn with_cancel_token<S>(stream: S, stream_cancel: CancellationToken) -> Self
    where
        S: ChunkStream + 'static,
    {
        let cancelled_fut = stream_cancel.cancelled();
        let cancel_guard = stream_cancel.drop_guard();
        Self {
            cancel_guard: Some(cancel_guard),
            cancelled_fut: Some(cancelled_fut),
            inner: Some(Box::pin(stream)),
        }
    }

    /// Create an empty stream that immediately completes cleanly with `None`.
    #[must_use]
    pub fn empty() -> Self {
        Self::from_chunks(core::iter::empty())
    }

    /// Create a stream yielding a finite sequence of chunk results.
    #[must_use]
    pub fn from_chunks<I>(chunks: I) -> Self
    where
        I: IntoIterator<Item = Result<Bytes, TransportError>>,
    {
        Self::new(VecDequeChunkStream {
            chunks: chunks.into_iter().collect(),
        })
    }

    /// Create a pull-based backpressured stream backed by a bounded
    /// [`collective_runtime::Receiver`] and bound to `stream_cancel`.
    ///
    /// The producer only makes progress as the consumer polls chunks. Dropping
    /// the returned [`BoxChunkStream`] synchronously cancels `stream_cancel`
    /// and closes the channel receiver so any blocked sender wakes immediately.
    #[must_use]
    pub fn from_channel(
        receiver: Receiver<Result<Bytes, TransportError>>,
        stream_cancel: CancellationToken,
    ) -> Self {
        Self::with_cancel_token(ChannelChunkStream::new(receiver), stream_cancel)
    }

    /// Wrap this stream to enforce [`StreamOptions`] byte caps
    /// (`max_chunk_bytes` and `max_total_bytes`) and cancellation on a child
    /// token derived from `opts.cancel`.
    ///
    /// Any chunk exceeding `opts.max_chunk_bytes` or pushing the cumulative
    /// byte count above `opts.max_total_bytes` immediately terminates and drops
    /// the inner stream, cancels the child token, and yields
    /// `Err(TransportError::MalformedResponse)`.
    #[must_use]
    pub fn enforce_options(self, opts: &StreamOptions) -> Self {
        self.enforce_limits(
            opts.max_chunk_bytes,
            opts.max_total_bytes,
            opts.cancel.child_token(),
        )
    }

    /// Wrap this stream to enforce explicit per-chunk and cumulative byte caps
    /// together with a stream-scoped cancellation token.
    #[must_use]
    pub fn enforce_limits(
        self,
        max_chunk_bytes: usize,
        max_total_bytes: Option<u64>,
        stream_cancel: CancellationToken,
    ) -> Self {
        Self::with_cancel_token(
            BoundedChunkStream {
                inner: self,
                max_chunk_bytes,
                max_total_bytes,
                total_bytes: 0,
            },
            stream_cancel,
        )
    }

    /// Wrap this stream to enforce a deterministic per-chunk stall timeout via
    /// an injected [`Clock`] (defending against slow tarpit peers per ADR 0006).
    ///
    /// Whenever polling the inner stream returns `Poll::Pending`, a timer for
    /// `idle_chunk_timeout` is armed on `clock`. If the timer expires before
    /// the next chunk or end-of-stream arrives, the inner stream is dropped
    /// immediately and the stream yields `Err(TransportError::TimedOut)`.
    #[must_use]
    pub fn with_idle_timeout(self, clock: Arc<dyn Clock>, idle_chunk_timeout: DurationNs) -> Self {
        Self::new(IdleTimeoutChunkStream {
            inner: self,
            clock,
            idle_chunk_timeout,
            timer: None,
        })
    }

    /// Poll for the next chunk from this stream.
    pub fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        if self.inner.is_none() {
            return Poll::Ready(None);
        }

        // Priority 1: cancellation always wins deterministically.
        if let Some(cancelled_fut) = self.cancelled_fut.as_mut() {
            if Pin::new(cancelled_fut).poll(cx).is_ready() {
                self.abort_and_fuse();
                return Poll::Ready(Some(Err(TransportError::Cancelled)));
            }
        }

        let Some(inner) = self.inner.as_mut() else {
            return Poll::Ready(None);
        };

        match inner.as_mut().poll_next_chunk(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                // Clean EOF: disarm the cancellation drop guard so producers
                // can distinguish clean completion from early consumer abort.
                self.cancelled_fut = None;
                if let Some(guard) = self.cancel_guard.take() {
                    let _ = guard.disarm();
                }
                self.inner = None;
                Poll::Ready(None)
            }
            Poll::Ready(Some(Ok(chunk))) => Poll::Ready(Some(Ok(chunk))),
            Poll::Ready(Some(Err(err))) => {
                self.abort_and_fuse();
                Poll::Ready(Some(Err(err)))
            }
        }
    }

    /// Return a future resolving to the next chunk (or `None` at clean
    /// end-of-stream).
    pub fn next_chunk(&mut self) -> NextChunkFuture<'_> {
        NextChunkFuture { stream: self }
    }

    /// Consume all remaining chunks into a single [`Bytes`] buffer while
    /// enforcing a hard `max_total_bytes` cap.
    ///
    /// Returns [`TransportError::MalformedResponse`] immediately if the stream
    /// would exceed `max_total_bytes` without allocating past the cap.
    pub async fn collect_bounded(
        mut self,
        max_total_bytes: usize,
    ) -> Result<Bytes, TransportError> {
        let mut buf = BytesMut::new();
        while let Some(item) = self.next_chunk().await {
            let chunk = item?;
            let Some(new_len) = buf.len().checked_add(chunk.len()) else {
                return Err(TransportError::MalformedResponse);
            };
            if new_len > max_total_bytes {
                return Err(TransportError::MalformedResponse);
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(buf.freeze())
    }

    fn abort_and_fuse(&mut self) {
        self.cancelled_fut = None;
        // Cancel before dropping inner so any woken producer sees cancelled.
        drop(self.cancel_guard.take());
        self.inner = None;
    }
}

impl ChunkStream for BoxChunkStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        self.as_mut().get_mut().poll_next(cx)
    }
}

impl Stream for BoxChunkStream {
    type Item = Result<Bytes, TransportError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Self::poll_next(self.get_mut(), cx)
    }
}

/// Future returned by [`BoxChunkStream::next_chunk`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct NextChunkFuture<'a> {
    stream: &'a mut BoxChunkStream,
}

impl Future for NextChunkFuture<'_> {
    type Output = Option<Result<Bytes, TransportError>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.stream.poll_next(cx)
    }
}

struct VecDequeChunkStream {
    chunks: VecDeque<Result<Bytes, TransportError>>,
}

impl ChunkStream for VecDequeChunkStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        Poll::Ready(self.chunks.pop_front())
    }
}

type StreamChunkItem = Result<Bytes, TransportError>;

enum ChannelRecvState {
    Idle(Receiver<StreamChunkItem>),
    Receiving(BoxFuture<'static, (Option<StreamChunkItem>, Receiver<StreamChunkItem>)>),
    Done,
}

struct ChannelChunkStream {
    state: ChannelRecvState,
}

impl ChannelChunkStream {
    fn new(receiver: Receiver<StreamChunkItem>) -> Self {
        Self {
            state: ChannelRecvState::Idle(receiver),
        }
    }
}

impl ChunkStream for ChannelChunkStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<StreamChunkItem>> {
        loop {
            let state = core::mem::replace(&mut self.state, ChannelRecvState::Done);
            match state {
                ChannelRecvState::Done => return Poll::Ready(None),
                ChannelRecvState::Idle(mut rx) => match rx.try_recv() {
                    Ok(item) => {
                        self.state = ChannelRecvState::Idle(rx);
                        return Poll::Ready(Some(item));
                    }
                    Err(TryRecvError::Closed) => {
                        self.state = ChannelRecvState::Done;
                        return Poll::Ready(None);
                    }
                    Err(TryRecvError::Empty) => {
                        let fut = Box::pin(async move {
                            let item = rx.recv().await;
                            (item, rx)
                        });
                        self.state = ChannelRecvState::Receiving(fut);
                    }
                },
                ChannelRecvState::Receiving(mut fut) => match fut.as_mut().poll(cx) {
                    Poll::Pending => {
                        self.state = ChannelRecvState::Receiving(fut);
                        return Poll::Pending;
                    }
                    Poll::Ready((Some(item), rx)) => {
                        self.state = ChannelRecvState::Idle(rx);
                        return Poll::Ready(Some(item));
                    }
                    Poll::Ready((None, _rx)) => {
                        self.state = ChannelRecvState::Done;
                        return Poll::Ready(None);
                    }
                },
            }
        }
    }
}

struct BoundedChunkStream {
    inner: BoxChunkStream,
    max_chunk_bytes: usize,
    max_total_bytes: Option<u64>,
    total_bytes: u64,
}

impl ChunkStream for BoundedChunkStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        match self.inner.poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(err))),
            Poll::Ready(Some(Ok(chunk))) => {
                if chunk.len() > self.max_chunk_bytes {
                    return Poll::Ready(Some(Err(TransportError::MalformedResponse)));
                }
                let Ok(chunk_len_u64) = u64::try_from(chunk.len()) else {
                    return Poll::Ready(Some(Err(TransportError::MalformedResponse)));
                };
                let Some(new_total) = self.total_bytes.checked_add(chunk_len_u64) else {
                    return Poll::Ready(Some(Err(TransportError::MalformedResponse)));
                };
                if let Some(limit) = self.max_total_bytes {
                    if new_total > limit {
                        return Poll::Ready(Some(Err(TransportError::MalformedResponse)));
                    }
                }
                self.total_bytes = new_total;
                Poll::Ready(Some(Ok(chunk)))
            }
        }
    }
}

fn sleep_arc(clock: Arc<dyn Clock>, duration: DurationNs) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        clock.sleep(duration).await;
    })
}

struct IdleTimeoutChunkStream {
    inner: BoxChunkStream,
    clock: Arc<dyn Clock>,
    idle_chunk_timeout: DurationNs,
    timer: Option<BoxFuture<'static, ()>>,
}

impl ChunkStream for IdleTimeoutChunkStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        let this = self.as_mut().get_mut();
        // Check inner stream first (biased priority, matching collective_runtime::timeout):
        // an already-ready chunk is delivered immediately without spuriously timing out.
        match this.inner.poll_next(cx) {
            Poll::Ready(item) => {
                this.timer = None;
                Poll::Ready(item)
            }
            Poll::Pending => {
                let timer = this.timer.get_or_insert_with(|| {
                    sleep_arc(Arc::clone(&this.clock), this.idle_chunk_timeout)
                });
                if timer.as_mut().poll(cx).is_ready() {
                    this.timer = None;
                    Poll::Ready(Some(Err(TransportError::TimedOut)))
                } else {
                    Poll::Pending
                }
            }
        }
    }
}
