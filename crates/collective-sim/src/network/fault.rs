//! Pluggable fault and adversary hooks at the simulated `PeerTransport` seam
//! (ADRs 0005 and 0006).
//!
//! Supports deterministic one-shot rules, specificity-ordered persistent rules,
//! and custom [`NetworkFaultHook`] implementations injecting bit-flips/corrupt
//! bytes, malformed or oversized responses, tarpit slow-chunk trickles, silent
//! drops, mid-stream collapses, and explicit [`TransportError`] failures.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;

use collective_runtime::DurationNs;
use collective_transport::{Bytes, CallKind, OperationId, PeerId, TransportError, TransportKind};

use crate::host::HostId;

/// Adversarial or network fault injected at the simulated `PeerTransport` seam.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SimFaultAction {
    /// Fail the call with `err` without invoking the target [`collective_transport::PeerHandler`].
    Fail(TransportError),
    /// Drop the outbound call silently after transmitting onto the caller's
    /// uplink so the caller stalls until `timeout` / `open_timeout` expires
    /// (`TransportError::TimedOut`) or is cancelled.
    SilentDrop,
    /// Invoke the target handler normally and XOR-corrupt one byte of the
    /// returned response (or stream chunk `chunk_index`) before delivering
    /// `Ok(corrupted_bytes)` to the caller so core CID verification catches
    /// `IntegrityMismatch`.
    CorruptBytes {
        /// Byte index within the non-empty buffer to flip (wrapped modulo
        /// buffer length).
        byte_offset: usize,
        /// Non-zero XOR mask applied to the selected byte (`0` defaults to
        /// `0x01`).
        xor_mask: u8,
        /// Zero-based stream chunk index to corrupt (ignored for `request`).
        chunk_index: usize,
    },
    /// Return raw replacement bytes directly without invoking the target
    /// handler (still paced through the wire and subject to caller byte caps).
    ReturnBytes(Bytes),
    /// Deliver a wire-framing violation after traversing the network, mapping
    /// to [`TransportError::MalformedResponse`].
    MalformedResponse,
    /// Synthesize a response (or first stream chunk) exceeding the caller's
    /// configured `max_response_bytes` / `max_chunk_bytes` cap by at least
    /// `extra_bytes.max(1)` bytes, triggering incremental cap abort with
    /// [`TransportError::MalformedResponse`].
    OversizedResponse {
        /// Bytes beyond the caller's configured cap (clamped to at least `1`).
        extra_bytes: usize,
    },
    /// On a stream, deliver the first `after_chunks` chunks normally from the
    /// real handler and then collapse the connection/circuit with
    /// [`TransportError::Unreachable`] (never `MalformedResponse`). On a
    /// `request`, collapse the return leg with [`TransportError::Unreachable`].
    MidStreamDrop {
        /// Number of chunks delivered cleanly before mid-stream collapse.
        after_chunks: usize,
    },
    /// Slow-trickle tarpit pinning caller/target concurrency slots until
    /// `idle_chunk_timeout` or `timeout` triggers [`TransportError::TimedOut`].
    ///
    /// On `open_stream`: waits `initial_delay` to accept the stream, then
    /// waits `per_chunk_delay` before emitting each `chunk_bytes`-byte chunk
    /// (up to `total_chunks`, or indefinitely when `total_chunks == 0`).
    /// On `request`: delays response completion by `initial_delay +
    /// per_chunk_delay` before returning `chunk_bytes` bytes.
    Tarpit {
        /// Delay before accepting the stream open (or starting the response).
        initial_delay: DurationNs,
        /// Delay before emitting each trickled chunk.
        per_chunk_delay: DurationNs,
        /// Size in bytes of each trickled chunk (at least `1`).
        chunk_bytes: usize,
        /// Maximum chunks to trickle (`0` = trickle indefinitely until timeout
        /// or cancellation).
        total_chunks: usize,
    },
}

impl SimFaultAction {
    /// Construct a [`Self::CorruptBytes`] bit-flip fault for responses or the
    /// first stream chunk.
    #[must_use]
    pub const fn bit_flip(byte_offset: usize, xor_mask: u8) -> Self {
        Self::CorruptBytes {
            byte_offset,
            xor_mask,
            chunk_index: 0,
        }
    }

    /// Construct a [`Self::CorruptBytes`] bit-flip fault targeting a specific
    /// zero-based stream chunk index.
    #[must_use]
    pub const fn bit_flip_chunk(chunk_index: usize, byte_offset: usize, xor_mask: u8) -> Self {
        Self::CorruptBytes {
            byte_offset,
            xor_mask,
            chunk_index,
        }
    }

    /// Construct an [`Self::OversizedResponse`] fault exceeding caller byte
    /// caps by `extra_bytes.max(1)`.
    #[must_use]
    pub const fn oversized(extra_bytes: usize) -> Self {
        Self::OversizedResponse { extra_bytes }
    }

    /// Construct a [`Self::MidStreamDrop`] fault collapsing after
    /// `after_chunks` chunks.
    #[must_use]
    pub const fn mid_stream_drop(after_chunks: usize) -> Self {
        Self::MidStreamDrop { after_chunks }
    }

    /// Construct an indefinite 1-byte-per-interval [`Self::Tarpit`] fault.
    #[must_use]
    pub const fn tarpit(initial_delay: DurationNs, per_chunk_delay: DurationNs) -> Self {
        Self::Tarpit {
            initial_delay,
            per_chunk_delay,
            chunk_bytes: 1,
            total_chunks: 0,
        }
    }

    /// Short canonical tag string for deterministic trace logging.
    #[must_use]
    pub const fn tag(&self) -> &'static str {
        match self {
            Self::Fail(_) => "fail",
            Self::SilentDrop => "silent_drop",
            Self::CorruptBytes { .. } => "corrupt_bytes",
            Self::ReturnBytes(_) => "return_bytes",
            Self::MalformedResponse => "malformed_response",
            Self::OversizedResponse { .. } => "oversized_response",
            Self::MidStreamDrop { .. } => "mid_stream_drop",
            Self::Tarpit { .. } => "tarpit",
        }
    }
}

/// Apply a deterministic single-byte XOR bit-flip to `bytes`.
///
/// If `bytes` is empty, returns `bytes` unchanged.
#[must_use]
pub(crate) fn apply_bit_flip(bytes: Bytes, byte_offset: usize, xor_mask: u8) -> Bytes {
    if bytes.is_empty() {
        return bytes;
    }
    let mask = if xor_mask == 0 { 0x01 } else { xor_mask };
    let idx = byte_offset % bytes.len();
    let mut mutated = bytes.to_vec();
    mutated[idx] ^= mask;
    Bytes::from(mutated)
}

/// Metadata supplied to a pluggable [`NetworkFaultHook`] when evaluating an
/// outbound simulated peer call.
#[derive(Clone, Debug)]
pub struct FaultCallContext {
    /// Monotonic simulator network call identifier.
    pub call_id: u64,
    /// Exact monotonic simulation timestamp in nanoseconds.
    pub sim_time_ns: u64,
    /// Initiating host identifier.
    pub from_host: HostId,
    /// Target host identifier.
    pub to_host: HostId,
    /// Initiating slot or proposed temporary client name, never proof.
    pub from_peer: PeerId,
    /// Target logical peer identifier.
    pub to_peer: PeerId,
    /// Peer protocol operation identifier.
    pub op: OperationId,
    /// Whether this is a bounded `Request` or `OpenStream` call.
    pub kind: CallKind,
    /// Selected transport path. Direct calls use `Sim` for address-only
    /// routing and `DirectTcp` for a signed direct endpoint. Both are simulated.
    pub transport: TransportKind,
    /// Outbound wire request payload bytes.
    pub payload: Bytes,
}

/// Outcome returned by [`NetworkFaultHook::on_call`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FaultDecision {
    /// Do not inject a fault; continue evaluating later hooks/rules or normal
    /// delivery.
    PassThrough,
    /// Intercept this call with the supplied [`SimFaultAction`].
    Inject(SimFaultAction),
}

/// Pluggable fault/adversary hook evaluated deterministically at the simulated
/// `PeerTransport` seam (ADR 0005).
pub trait NetworkFaultHook: Send + Sync {
    /// Inspect an outbound call and optionally return a [`SimFaultAction`].
    fn on_call(&self, ctx: &FaultCallContext) -> FaultDecision;
}

type PersistentFaultKey = (Option<HostId>, Option<HostId>, Option<OperationId>);

struct QueuedFaultRule {
    from: Option<HostId>,
    to: Option<HostId>,
    op: Option<OperationId>,
    action: SimFaultAction,
}

/// Deterministic registry storing custom hooks, FIFO one-shot faults, and
/// specificity-ordered persistent faults (zero `HashMap`).
#[derive(Default)]
pub(crate) struct FaultRegistry {
    next_hook_id: u64,
    hooks: BTreeMap<u64, Arc<dyn NetworkFaultHook>>,
    queued: VecDeque<QueuedFaultRule>,
    persistent: BTreeMap<PersistentFaultKey, SimFaultAction>,
}

impl fmt::Debug for FaultRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaultRegistry")
            .field("hooks", &self.hooks.len())
            .field("queued", &self.queued.len())
            .field("persistent", &self.persistent.len())
            .finish()
    }
}

impl FaultRegistry {
    pub(crate) fn add_hook(&mut self, hook: Arc<dyn NetworkFaultHook>) -> u64 {
        let id = self.next_hook_id;
        self.next_hook_id = self
            .next_hook_id
            .checked_add(1)
            .expect("fault hook id counter exhausted");
        self.hooks.insert(id, hook);
        id
    }

    pub(crate) fn remove_hook(&mut self, hook_id: u64) -> bool {
        self.hooks.remove(&hook_id).is_some()
    }

    pub(crate) fn inject_next(
        &mut self,
        from: Option<HostId>,
        to: Option<HostId>,
        op: Option<OperationId>,
        action: SimFaultAction,
    ) {
        self.queued.push_back(QueuedFaultRule {
            from,
            to,
            op,
            action,
        });
    }

    pub(crate) fn set_persistent(
        &mut self,
        from: Option<HostId>,
        to: Option<HostId>,
        op: Option<OperationId>,
        action: SimFaultAction,
    ) {
        self.persistent.insert((from, to, op), action);
    }

    pub(crate) fn clear_persistent(
        &mut self,
        from: Option<HostId>,
        to: Option<HostId>,
        op: Option<OperationId>,
    ) -> bool {
        self.persistent.remove(&(from, to, op)).is_some()
    }

    pub(crate) fn clear_all(&mut self) {
        self.hooks.clear();
        self.queued.clear();
        self.persistent.clear();
    }

    /// Snapshot registered hooks in deterministic ascending `hook_id` order so
    /// hooks can execute outside the network mutex.
    pub(crate) fn snapshot_hooks(&self) -> Vec<Arc<dyn NetworkFaultHook>> {
        self.hooks.values().cloned().collect()
    }

    /// Evaluate queued one-shot faults (FIFO) followed by persistent faults
    /// (most-specific-wins).
    pub(crate) fn take_rule_fault(
        &mut self,
        from: HostId,
        to: HostId,
        op: &OperationId,
    ) -> Option<SimFaultAction> {
        if let Some(pos) = self.queued.iter().position(|rule| {
            rule.from.is_none_or(|h| h == from)
                && rule.to.is_none_or(|h| h == to)
                && rule.op.as_ref().is_none_or(|o| o == op)
        }) {
            return self.queued.remove(pos).map(|r| r.action);
        }

        let lookup_order: [PersistentFaultKey; 8] = [
            (Some(from), Some(to), Some(op.clone())),
            (Some(from), Some(to), None),
            (Some(from), None, Some(op.clone())),
            (None, Some(to), Some(op.clone())),
            (Some(from), None, None),
            (None, Some(to), None),
            (None, None, Some(op.clone())),
            (None, None, None),
        ];

        for key in lookup_order {
            if let Some(action) = self.persistent.get(&key) {
                return Some(action.clone());
            }
        }
        None
    }
}
