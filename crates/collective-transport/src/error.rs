//! Unified seven-variant [`TransportError`] taxonomy shared identically across
//! the deterministic simulator, direct HTTP/1.1, and HTTP-over-Tor (ADR 0006).

use std::fmt;

use collective_runtime::TimeoutError;

/// Unified peer transport failure taxonomy (ADR 0006).
///
/// Every transport implementation maps its transport-specific failures into
/// these exact seven variants so core host retry, failover, and peer-scoring
/// logic behaves identically across simulated networks, direct TCP/HTTP, and
/// Tor.
///
/// Crucially, mid-stream connection or circuit collapse (TCP reset, Tor circuit
/// drop, peer departure, or simulated link cut) **must** map to
/// [`Self::Unreachable`], never [`Self::MalformedResponse`], so honest peers on
/// flaky links trigger clean failover/resume instead of Byzantine penalties.
///
/// Content-address integrity failures (valid wire bytes whose hash does not
/// match the requested CID) are **not** transport errors; core host code raises
/// `IntegrityMismatch` above [`crate::PeerTransport`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TransportError {
    /// Peer validly reported that it does not hold the requested object or
    /// resource (still never proof that the object is missing from the
    /// collection per ADR 0001).
    NotFound,
    /// Could not establish a path, or an active connection or circuit collapsed
    /// mid-transfer before completion (refused, NAT-blocked inbound dial,
    /// partition, onion unreachable, TCP reset, Tor circuit drop, host gone).
    ///
    /// Never penalize a peer as malicious solely for `Unreachable`.
    Unreachable,
    /// Dial, request, stream open, or per-chunk idle deadline expired
    /// (including slow tarpits).
    TimedOut,
    /// Caller cancelled the operation (via cancellation token or future/stream
    /// drop) or the local host task group shut down.
    Cancelled,
    /// Peer or local transport refused work due to rate limits, concurrency
    /// caps, or backpressure (for example, HTTP `429`/`503` or semaphore
    /// saturation).
    Overloaded,
    /// Peer refused the request as invalid, unauthorized, unsupported, or
    /// oversized (for example, HTTP `400`/`401`/`403`/`405`/`413`/`415`).
    Rejected,
    /// Peer violated framing or wire rules on an open connection: invalid HTTP
    /// syntax, unexpected `5xx`, `Content-Length` mismatch, response or chunk
    /// exceeding caller byte caps, clean EOF before protocol end-of-stream, or
    /// undecodable wire envelope.
    ///
    /// Callers should penalize the peer and switch to another peer.
    MalformedResponse,
}

impl TransportError {
    /// All seven variants in canonical declaration order.
    pub const ALL: [Self; 7] = [
        Self::NotFound,
        Self::Unreachable,
        Self::TimedOut,
        Self::Cancelled,
        Self::Overloaded,
        Self::Rejected,
        Self::MalformedResponse,
    ];

    /// Return `true` if this error class is transient and eligible for bounded
    /// backoff retries against the same peer **when the operation is
    /// idempotent** (ADR 0006).
    ///
    /// Returns `true` for [`Self::Unreachable`], [`Self::TimedOut`], and
    /// [`Self::Overloaded`]. Returns `false` for [`Self::NotFound`],
    /// [`Self::Cancelled`], [`Self::Rejected`], and [`Self::MalformedResponse`].
    #[must_use]
    pub const fn is_retryable_same_peer(self) -> bool {
        matches!(self, Self::Unreachable | Self::TimedOut | Self::Overloaded)
    }

    /// Return `true` if a caller may retry the same peer after bounded backoff
    /// given the operation's `idempotent` flag (ADR 0006).
    ///
    /// Non-idempotent operations must never be retried automatically.
    #[must_use]
    pub const fn should_retry_same_peer(self, idempotent: bool) -> bool {
        idempotent && self.is_retryable_same_peer()
    }

    /// Return `true` if a caller fetching content or querying peers should try
    /// or resume from a different peer (ADR 0006).
    ///
    /// Returns `true` for [`Self::NotFound`], [`Self::Unreachable`],
    /// [`Self::TimedOut`], [`Self::Overloaded`], and
    /// [`Self::MalformedResponse`]. Returns `false` for [`Self::Cancelled`]
    /// (caller aborted or host shutting down) and [`Self::Rejected`] (request
    /// was invalid, unauthorized, unsupported, or oversized).
    #[must_use]
    pub const fn should_try_another_peer(self) -> bool {
        matches!(
            self,
            Self::NotFound
                | Self::Unreachable
                | Self::TimedOut
                | Self::Overloaded
                | Self::MalformedResponse
        )
    }

    /// Return `true` if this error represents a peer framing or protocol
    /// violation warranting peer-reputation penalties (ADR 0006).
    ///
    /// Returns `true` **only** for [`Self::MalformedResponse`]. Network drops
    /// and mid-stream circuit collapses map to [`Self::Unreachable`] and return
    /// `false`.
    #[must_use]
    pub const fn should_penalize_peer(self) -> bool {
        matches!(self, Self::MalformedResponse)
    }

    /// Return `true` if the operation was cancelled locally.
    #[must_use]
    pub const fn is_cancelled(self) -> bool {
        matches!(self, Self::Cancelled)
    }
}

impl From<TimeoutError> for TransportError {
    fn from(_: TimeoutError) -> Self {
        Self::TimedOut
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => f.write_str("peer does not hold the requested resource"),
            Self::Unreachable => {
                f.write_str("peer is unreachable or connection collapsed mid-transfer")
            }
            Self::TimedOut => f.write_str("peer transport operation timed out"),
            Self::Cancelled => f.write_str("peer transport operation was cancelled"),
            Self::Overloaded => f.write_str("peer or local transport is overloaded"),
            Self::Rejected => f.write_str("peer rejected the request"),
            Self::MalformedResponse => f.write_str("peer sent a malformed or oversized response"),
        }
    }
}

impl std::error::Error for TransportError {}
