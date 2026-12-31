//! Explicit timeout, byte-cap, idempotency, and cancellation options for peer
//! requests and chunked byte streams (ADR 0006).

use collective_runtime::{CancellationToken, DurationNs};

/// Default request timeout (`30s`).
pub const DEFAULT_CALL_TIMEOUT: DurationNs = DurationNs::from_secs(30);

/// Default hard cap on bounded inbound request payloads (`64 KiB`).
///
/// Transport-edge inbound servers (deterministic simulator, shared HTTP/1.1
/// `serve_connection`, Tor onion-service listener, and
/// [`crate::LoopbackPeerTransport`]) must enforce an explicit receiver-side
/// request payload limit before dispatching to [`crate::PeerHandler`],
/// rejecting oversized payloads with [`crate::TransportError::Rejected`].
pub const DEFAULT_MAX_REQUEST_BYTES: usize = 64 * 1024;

/// Default hard cap on bounded request-response payloads (`4 MiB`).
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// Default timeout for opening a chunked stream (`30s`).
pub const DEFAULT_STREAM_OPEN_TIMEOUT: DurationNs = DurationNs::from_secs(30);

/// Default per-chunk stall timeout defending against slow tarpits (`15s`).
pub const DEFAULT_STREAM_IDLE_CHUNK_TIMEOUT: DurationNs = DurationNs::from_secs(15);

/// Default hard cap per streamed chunk (`256 KiB`).
pub const DEFAULT_MAX_CHUNK_BYTES: usize = 256 * 1024;

/// Explicit bounds and policy for a bounded [`crate::PeerTransport::request`]
/// exchange (ADR 0006).
#[derive(Clone, Debug)]
pub struct CallOptions {
    /// End-to-end deadline enforced via the injected monotonic clock.
    pub timeout: DurationNs,
    /// Hard byte cap on the response body, enforced incrementally while reading
    /// to prevent memory exhaustion. Responses exceeding this cap fail with
    /// [`crate::TransportError::MalformedResponse`].
    pub max_response_bytes: usize,
    /// Whether repeating the operation after a transient transport failure is
    /// safe. Defaults to `false`.
    pub idempotent: bool,
    /// Cancellation token allowing caller abort or host shutdown to cancel the
    /// in-flight request.
    pub cancel: CancellationToken,
}

impl Default for CallOptions {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_CALL_TIMEOUT,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            idempotent: false,
            cancel: CancellationToken::new(),
        }
    }
}

impl CallOptions {
    /// Construct [`CallOptions`] with explicit `timeout` and
    /// `max_response_bytes`, defaulting `idempotent` to `false` and creating a
    /// fresh [`CancellationToken`].
    #[must_use]
    pub fn new(timeout: DurationNs, max_response_bytes: usize) -> Self {
        Self {
            timeout,
            max_response_bytes,
            idempotent: false,
            cancel: CancellationToken::new(),
        }
    }

    /// Set the request timeout.
    #[must_use]
    pub const fn with_timeout(mut self, timeout: DurationNs) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set the hard response byte cap.
    #[must_use]
    pub const fn with_max_response_bytes(mut self, max_response_bytes: usize) -> Self {
        self.max_response_bytes = max_response_bytes;
        self
    }

    /// Mark whether this request is safe to repeat on retryable failures or
    /// failover across peer endpoints.
    #[must_use]
    pub const fn with_idempotent(mut self, idempotent: bool) -> Self {
        self.idempotent = idempotent;
        self
    }

    /// Attach a [`CancellationToken`] to cancel the in-flight request.
    #[must_use]
    pub fn with_cancel(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }
}

/// Explicit bounds and tarpit defenses for opening and reading a
/// [`crate::BoxChunkStream`] via [`crate::PeerTransport::open_stream`]
/// (ADR 0006).
#[derive(Clone, Debug)]
pub struct StreamOptions {
    /// Maximum latency permitted to establish the stream and receive its
    /// initial response headers/acceptance.
    pub open_timeout: DurationNs,
    /// Maximum stall duration allowed while waiting for the next chunk
    /// (defends against slow tarpit peers).
    pub idle_chunk_timeout: DurationNs,
    /// Hard byte cap for any single chunk yielded by the stream. Exceeding this
    /// cap aborts the stream with [`crate::TransportError::MalformedResponse`].
    pub max_chunk_bytes: usize,
    /// Optional hard cumulative byte cap across the entire stream. Exceeding
    /// this cap aborts the stream with
    /// [`crate::TransportError::MalformedResponse`].
    pub max_total_bytes: Option<u64>,
    /// Cancellation token allowing caller abort or host shutdown to cancel both
    /// stream setup and ongoing chunk delivery.
    pub cancel: CancellationToken,
}

impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            idle_chunk_timeout: DEFAULT_STREAM_IDLE_CHUNK_TIMEOUT,
            max_chunk_bytes: DEFAULT_MAX_CHUNK_BYTES,
            max_total_bytes: None,
            cancel: CancellationToken::new(),
        }
    }
}

impl StreamOptions {
    /// Construct [`StreamOptions`] with explicit open timeout, idle-chunk
    /// timeout, and per-chunk byte cap.
    #[must_use]
    pub fn new(
        open_timeout: DurationNs,
        idle_chunk_timeout: DurationNs,
        max_chunk_bytes: usize,
    ) -> Self {
        Self {
            open_timeout,
            idle_chunk_timeout,
            max_chunk_bytes,
            max_total_bytes: None,
            cancel: CancellationToken::new(),
        }
    }

    /// Set the stream open timeout.
    #[must_use]
    pub const fn with_open_timeout(mut self, open_timeout: DurationNs) -> Self {
        self.open_timeout = open_timeout;
        self
    }

    /// Set the per-chunk idle stall timeout.
    #[must_use]
    pub const fn with_idle_chunk_timeout(mut self, idle_chunk_timeout: DurationNs) -> Self {
        self.idle_chunk_timeout = idle_chunk_timeout;
        self
    }

    /// Set the hard per-chunk byte cap.
    #[must_use]
    pub const fn with_max_chunk_bytes(mut self, max_chunk_bytes: usize) -> Self {
        self.max_chunk_bytes = max_chunk_bytes;
        self
    }

    /// Set an optional hard cumulative byte cap across all chunks.
    #[must_use]
    pub const fn with_max_total_bytes(mut self, max_total_bytes: Option<u64>) -> Self {
        self.max_total_bytes = max_total_bytes;
        self
    }

    /// Attach a [`CancellationToken`] to cancel stream setup and reads.
    #[must_use]
    pub fn with_cancel(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }
}
