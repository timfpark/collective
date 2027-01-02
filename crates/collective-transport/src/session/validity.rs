//! Revocable, process-local deadlines. No task is needed to police a lease:
//! idle consumers check it before reuse, pending consumers wait on it.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use collective_runtime::{
    BoxFuture, CancellationToken, Clock, DurationNs, InstantNs, select_biased, select_biased_all,
};

use crate::{BoxChunkStream, Bytes, ChunkStream, TransportError};

/// A local decision, not a transferable credential. The issuer must cancel
/// `revoked` on withdrawal, replacement or loss of authority.
#[derive(Clone)]
pub struct Permission {
    pub until: InstantNs,
    pub revoked: CancellationToken,
}

impl Permission {
    #[must_use]
    pub fn current(&self, now: InstantNs) -> bool {
        now < self.until && !self.revoked.is_cancelled()
    }
}

#[derive(Clone)]
struct Idle {
    interval: DurationNs,
    until: Arc<Mutex<InstantNs>>,
}

/// The intersection of all deadlines and cancellation signals for this
/// generation. Retain this with any connection, circuit or resumption right;
/// checking a new grant can never revive an old generation.
#[derive(Clone)]
pub struct SessionValidity {
    pub(crate) clock: Arc<dyn Clock>,
    until: InstantNs,
    revoked: Vec<CancellationToken>,
    idle: Option<Idle>,
}

impl SessionValidity {
    /// Watch a local permission through delivery, including on an anonymous
    /// connection. This does not establish a session or authenticate a peer.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>, grant: Permission) -> Self {
        Self {
            clock,
            until: grant.until,
            revoked: vec![grant.revoked],
            idle: None,
        }
    }

    pub(super) fn with_idle(mut self, interval: DurationNs) -> Self {
        self.idle = Some(Idle {
            interval,
            until: Arc::new(Mutex::new(self.clock.now().saturating_add(interval))),
        });
        self
    }

    pub(crate) fn include(&mut self, other: &Self) {
        self.until = self.until.min(other.until);
        self.revoked.extend(other.revoked.iter().cloned());
        self.idle.clone_from(&other.idle);
    }

    /// Narrow this right to one operation or local consent decision.
    #[must_use]
    pub fn limited_by(mut self, grant: Permission) -> Self {
        self.until = self.until.min(grant.until);
        self.revoked.push(grant.revoked);
        self
    }

    #[must_use]
    pub fn cancelled_by(mut self, token: CancellationToken) -> Self {
        self.revoked.push(token);
        self
    }

    /// Exclusive. Only actual reader activity can move an idle deadline,
    /// never beyond the original window, credential or contact deadlines.
    #[must_use]
    pub fn deadline(&self) -> InstantNs {
        self.idle.as_ref().map_or(self.until, |idle| {
            self.until
                .min(*idle.until.lock().expect("reader idle lock poisoned"))
        })
    }

    #[must_use]
    pub fn is_current(&self) -> bool {
        self.clock.now() < self.deadline()
            && !self.revoked.iter().any(CancellationToken::is_cancelled)
    }

    pub(crate) fn activity(&self) -> Result<(), TransportError> {
        self.check()?;
        if let Some(idle) = &self.idle {
            let mut until = idle.until.lock().expect("reader idle lock poisoned");
            let now = self.clock.now();
            if now >= *until {
                return Err(TransportError::Cancelled);
            }
            *until = now.saturating_add(idle.interval);
        }
        Ok(())
    }

    pub fn check(&self) -> Result<(), TransportError> {
        self.is_current()
            .then_some(())
            .ok_or(TransportError::Cancelled)
    }

    /// Wake on the first revocation or expiry, even during a stalled read.
    pub async fn invalidated(&self) {
        let signals = self
            .revoked
            .iter()
            .map(CancellationToken::cancelled)
            .collect();
        let expiry = async {
            loop {
                let deadline = self.deadline();
                if self.clock.now() >= deadline {
                    break;
                }
                self.clock.sleep_until(deadline).await;
            }
        };
        select_biased! {
            _ = select_biased_all(signals) => (),
            _ = expiry => (),
        }
    }

    /// Cancellation wins ties, including invalidation *inside* the last
    /// poll of `work`. Do not deliver a stale success or a presence error.
    pub async fn guard<T>(
        &self,
        work: impl Future<Output = Result<T, TransportError>>,
    ) -> Result<T, TransportError> {
        let result = select_biased! {
            _ = self.invalidated() => return Err(TransportError::Cancelled),
            result = work => result,
        };
        self.check()?;
        result
    }

    /// Keep watching after the stream-open future has completed. Dropping
    /// the inner stream on error also stops a producer waiting for space.
    #[must_use]
    pub fn guard_stream(self, stream: BoxChunkStream) -> BoxChunkStream {
        let watch = self.clone();
        BoxChunkStream::new(GuardedStream {
            validity: self,
            invalidated: Box::pin(async move { watch.invalidated().await }),
            stream,
        })
    }
}

struct GuardedStream {
    validity: SessionValidity,
    invalidated: BoxFuture<'static, ()>,
    stream: BoxChunkStream,
}

impl ChunkStream for GuardedStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        if self.invalidated.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err(TransportError::Cancelled)));
        }
        let item = self.stream.poll_next(cx);
        if matches!(item, Poll::Ready(Some(Ok(_)))) {
            self.validity.activity()?;
        } else {
            self.validity.check()?;
        }
        item
    }
}
