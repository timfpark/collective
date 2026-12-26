//! Ordered structured simulation trace log and canonical deterministic
//! SHA-256 fingerprinting (ADR 0005).
//!
//! Every recorded event carries `(sim_time_ns, host_id, event_kind, detail)`
//! and is fed into a length-prefixed, little-endian canonical byte encoding
//! hashed with SHA-256 so separate processes running the same seed produce
//! bit-identical [`TraceFingerprint`] values across platforms.

use std::fmt;

use sha2::{Digest, Sha256};

use crate::host::HostId;

const TRACE_HASH_DOMAIN: &[u8] = b"collective-sim:trace:v1";

/// Retention mode for the simulator's ordered trace log.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TraceMode {
    /// Retain every [`TraceEvent`] in memory while also maintaining the
    /// streaming canonical SHA-256 [`TraceFingerprint`].
    #[default]
    Full,
    /// Maintain only the streaming canonical SHA-256 [`TraceFingerprint`] and
    /// event count without retaining individual [`TraceEvent`] entries in RAM
    /// (for high-scale multi-day simulations).
    FingerprintOnly,
}

/// Structured classification of a simulation trace entry.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TraceEventKind {
    /// Simulation initialized with a master seed and tie-breaking policy.
    SimStarted,
    /// New simulated host registered.
    HostAdded,
    /// Simulated host transitioned to `Running` for its initial boot.
    HostStarted,
    /// Simulated host stopped gracefully after flushing durable storage.
    HostGracefulStop,
    /// Simulated host completed an atomic graceful restart.
    HostGracefulRestart,
    /// Simulated host crashed abruptly, cancelling tasks and discarding
    /// unflushed volatile storage.
    HostAbruptCrash,
    /// Previously stopped/crashed host restarted on its recovered durable
    /// storage.
    HostRestarted,
    /// Simulated host entered laptop sleep (tasks and timers frozen,
    /// reachability dropped, memory and storage preserved).
    HostSlept,
    /// Simulated host woke from laptop sleep (frozen tasks and timers
    /// resumed, reachability restored).
    HostWoke,
    /// Simulated host permanently departed and all local storage was destroyed.
    HostDeparted,
    /// Future spawned onto the deterministic executor.
    TaskSpawned,
    /// Spawned task completed normally (`Poll::Ready(())`).
    TaskCompleted,
    /// Spawned task cancelled/aborted synchronously.
    TaskCancelled,
    /// Timer registered on the discrete-event queue.
    TimerScheduled,
    /// Timer deadline reached and waker notified.
    TimerFired,
    /// Pending timer cancelled before firing.
    TimerCancelled,
    /// Immutable object written into a host's `SimLocalStore`.
    StorePutObject,
    /// Immutable object deleted from a host's `SimLocalStore`.
    StoreDeleteObject,
    /// Mutable local metadata written into a host's `SimLocalStore`.
    StorePutMetadata,
    /// Mutable local metadata deleted from a host's `SimLocalStore`.
    StoreDeleteMetadata,
    /// Object CID pinned in a host's `SimLocalStore`.
    StorePinObject,
    /// Object CID unpinned in a host's `SimLocalStore`.
    StoreUnpinObject,
    /// Volatile storage mutations committed to crash-durable snapshot.
    StoreFlush,
    /// Inbound `PeerHandler` registered for a host's active boot generation.
    NetHandlerRegistered,
    /// Inbound `PeerHandler` cleared for a host.
    NetHandlerCleared,
    /// Outbound `PeerTransport::request` initiated onto the simulated network.
    NetRequestSent,
    /// Outbound `PeerTransport::request` finished (succeeded or failed).
    NetRequestCompleted,
    /// Outbound `PeerTransport::open_stream` initiated onto the simulated network.
    NetStreamOpened,
    /// Single chunk delivered to the consumer on an open simulated stream.
    NetStreamChunkDelivered,
    /// Simulated chunk stream terminated (clean EOF, error, or early drop).
    NetStreamCompleted,
    /// Fresh 6-hop simulated Tor circuit established for a host pair.
    NetTorCircuitOpened,
    /// Existing simulated Tor circuit reused for an outbound call or stream.
    NetTorCircuitReused,
    /// Simulated Tor circuit closed (idle expiry, rotation, collapse, or offline).
    NetTorCircuitClosed,
    /// Symmetric or one-way simulated network partition installed.
    NetPartitionInstalled,
    /// Simulated network partition healed.
    NetPartitionHealed,
    /// Pluggable fault or adversary action triggered at the transport seam.
    NetFaultInjected,
    /// Custom scenario, transport, or test-defined structured event kind.
    Custom(String),
}

impl TraceEventKind {
    /// Return the canonical ASCII tag string for this event kind.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::SimStarted => "sim_started",
            Self::HostAdded => "host_added",
            Self::HostStarted => "host_started",
            Self::HostGracefulStop => "host_graceful_stop",
            Self::HostGracefulRestart => "host_graceful_restart",
            Self::HostAbruptCrash => "host_abrupt_crash",
            Self::HostRestarted => "host_restarted",
            Self::HostSlept => "host_slept",
            Self::HostWoke => "host_woke",
            Self::HostDeparted => "host_departed",
            Self::TaskSpawned => "task_spawned",
            Self::TaskCompleted => "task_completed",
            Self::TaskCancelled => "task_cancelled",
            Self::TimerScheduled => "timer_scheduled",
            Self::TimerFired => "timer_fired",
            Self::TimerCancelled => "timer_cancelled",
            Self::StorePutObject => "store_put_object",
            Self::StoreDeleteObject => "store_delete_object",
            Self::StorePutMetadata => "store_put_metadata",
            Self::StoreDeleteMetadata => "store_delete_metadata",
            Self::StorePinObject => "store_pin_object",
            Self::StoreUnpinObject => "store_unpin_object",
            Self::StoreFlush => "store_flush",
            Self::NetHandlerRegistered => "net_handler_registered",
            Self::NetHandlerCleared => "net_handler_cleared",
            Self::NetRequestSent => "net_request_sent",
            Self::NetRequestCompleted => "net_request_completed",
            Self::NetStreamOpened => "net_stream_opened",
            Self::NetStreamChunkDelivered => "net_stream_chunk_delivered",
            Self::NetStreamCompleted => "net_stream_completed",
            Self::NetTorCircuitOpened => "net_tor_circuit_opened",
            Self::NetTorCircuitReused => "net_tor_circuit_reused",
            Self::NetTorCircuitClosed => "net_tor_circuit_closed",
            Self::NetPartitionInstalled => "net_partition_installed",
            Self::NetPartitionHealed => "net_partition_healed",
            Self::NetFaultInjected => "net_fault_injected",
            Self::Custom(name) => name.as_str(),
        }
    }

    fn discriminant(&self) -> u8 {
        match self {
            Self::Custom(_) => 1,
            _ => 0,
        }
    }
}

impl fmt::Display for TraceEventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One ordered entry in the simulator's structured trace log (ADR 0005).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceEvent {
    /// Exact monotonic simulation timestamp in integer nanoseconds.
    pub sim_time_ns: u64,
    /// Host associated with this event, or `None` for global/scenario events.
    pub host_id: Option<HostId>,
    /// Structured event category.
    pub event_kind: TraceEventKind,
    /// Canonical human-readable event detail string.
    pub detail: String,
}

impl TraceEvent {
    /// Construct a new structured [`TraceEvent`].
    #[must_use]
    pub fn new(
        sim_time_ns: u64,
        host_id: Option<HostId>,
        event_kind: TraceEventKind,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            sim_time_ns,
            host_id,
            event_kind,
            detail: detail.into(),
        }
    }
}

/// 32-byte canonical SHA-256 fingerprint over an ordered simulation trace.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TraceFingerprint([u8; 32]);

impl TraceFingerprint {
    /// Construct a [`TraceFingerprint`] from raw 32-byte SHA-256 digest bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Borrow the raw 32-byte SHA-256 digest.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Render the digest as a 64-character lowercase hexadecimal string.
    #[must_use]
    pub fn to_hex(&self) -> String {
        let mut out = String::with_capacity(64);
        for byte in &self.0 {
            use fmt::Write as _;
            let _ = write!(out, "{byte:02x}");
        }
        out
    }

    /// Compute the canonical [`TraceFingerprint`] over an ordered slice of
    /// [`TraceEvent`] entries.
    ///
    /// Guaranteed to match [`TraceLog::fingerprint`] bit-for-bit.
    #[must_use]
    pub fn from_events(events: &[TraceEvent]) -> Self {
        let mut hasher = new_trace_hasher();
        for event in events {
            feed_event_to_hasher(&mut hasher, event);
        }
        finalize_trace_hasher(hasher, events.len() as u64)
    }
}

impl fmt::Display for TraceFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in &self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for TraceFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TraceFingerprint({self})")
    }
}

/// Ordered trace recorder with canonical streaming SHA-256 fingerprinting.
pub struct TraceLog {
    mode: TraceMode,
    events: Vec<TraceEvent>,
    event_count: u64,
    hasher: Sha256,
}

impl fmt::Debug for TraceLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TraceLog")
            .field("mode", &self.mode)
            .field("event_count", &self.event_count)
            .field("retained_events", &self.events.len())
            .field("fingerprint", &self.fingerprint())
            .finish()
    }
}

impl TraceLog {
    /// Create a new empty [`TraceLog`] operating in `mode`.
    #[must_use]
    pub fn new(mode: TraceMode) -> Self {
        Self {
            mode,
            events: Vec::new(),
            event_count: 0,
            hasher: new_trace_hasher(),
        }
    }

    /// Return the configured [`TraceMode`].
    #[must_use]
    pub const fn mode(&self) -> TraceMode {
        self.mode
    }

    /// Record a new ordered event and update the canonical streaming hash.
    pub fn record(
        &mut self,
        sim_time_ns: u64,
        host_id: Option<HostId>,
        event_kind: TraceEventKind,
        detail: impl Into<String>,
    ) {
        let event = TraceEvent::new(sim_time_ns, host_id, event_kind, detail);
        feed_event_to_hasher(&mut self.hasher, &event);
        self.event_count = self
            .event_count
            .checked_add(1)
            .expect("trace event counter exhausted");
        if self.mode == TraceMode::Full {
            self.events.push(event);
        }
    }

    /// Return the total number of events recorded so far (including in
    /// [`TraceMode::FingerprintOnly`]).
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.event_count
    }

    /// Return `true` if no events have been recorded yet.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.event_count == 0
    }

    /// Borrow all retained [`TraceEvent`] entries (empty when operating in
    /// [`TraceMode::FingerprintOnly`]).
    #[must_use]
    pub fn events(&self) -> &[TraceEvent] {
        &self.events
    }

    /// Compute the canonical [`TraceFingerprint`] of all events recorded so
    /// far without mutating or resetting the trace stream.
    #[must_use]
    pub fn fingerprint(&self) -> TraceFingerprint {
        finalize_trace_hasher(self.hasher.clone(), self.event_count)
    }

    /// Append the canonical injective binary serialization of `event` into `buf`.
    ///
    /// Uses fixed-width little-endian `u64` timestamps, host IDs, and explicit
    /// byte lengths so field boundaries are unambiguous across all platforms.
    pub fn encode_event_canonical(event: &TraceEvent, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&event.sim_time_ns.to_le_bytes());
        match event.host_id {
            None => buf.push(0u8),
            Some(id) => {
                buf.push(1u8);
                buf.extend_from_slice(&id.as_u64().to_le_bytes());
            }
        }
        buf.push(event.event_kind.discriminant());
        let tag = event.event_kind.as_str().as_bytes();
        buf.extend_from_slice(&(tag.len() as u64).to_le_bytes());
        buf.extend_from_slice(tag);
        let detail = event.detail.as_bytes();
        buf.extend_from_slice(&(detail.len() as u64).to_le_bytes());
        buf.extend_from_slice(detail);
    }
}

fn new_trace_hasher() -> Sha256 {
    let mut hasher = Sha256::new();
    hasher.update((TRACE_HASH_DOMAIN.len() as u64).to_le_bytes());
    hasher.update(TRACE_HASH_DOMAIN);
    hasher
}

fn feed_event_to_hasher(hasher: &mut Sha256, event: &TraceEvent) {
    hasher.update(event.sim_time_ns.to_le_bytes());
    match event.host_id {
        None => hasher.update([0u8]),
        Some(id) => {
            hasher.update([1u8]);
            hasher.update(id.as_u64().to_le_bytes());
        }
    }
    hasher.update([event.event_kind.discriminant()]);
    let tag = event.event_kind.as_str().as_bytes();
    hasher.update((tag.len() as u64).to_le_bytes());
    hasher.update(tag);
    let detail = event.detail.as_bytes();
    hasher.update((detail.len() as u64).to_le_bytes());
    hasher.update(detail);
}

fn finalize_trace_hasher(mut hasher: Sha256, event_count: u64) -> TraceFingerprint {
    hasher.update(event_count.to_le_bytes());
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    TraceFingerprint(out)
}
