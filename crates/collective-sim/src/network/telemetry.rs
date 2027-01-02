//! Exact integer per-host wire telemetry feeding ADR 0008's scorecard metrics
//! (Opening speed bandwidth amplification, Hosting cost traffic, Fairness
//! uplink utilization, Attack survival error counts, and Tor circuit reuse).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use collective_transport::{OperationId, TransportError};

use crate::host::HostId;

use super::{ScopedEventKind, SimNetwork};

/// Exact integer wire bytes transmitted and received for one [`OperationId`]
/// across both caller and responder roles on a simulated host (ADR 0008).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OperationWireTelemetry {
    /// Exact wire bytes transmitted onto this host's uplink for this operation
    /// (outbound request/stream-open payloads when acting as caller, plus
    /// inbound response and stream-chunk payloads when acting as responder).
    pub tx_bytes: u64,
    /// Exact wire bytes received from this host's downlink for this operation
    /// (inbound request/stream-open payloads when acting as responder, plus
    /// outbound response and stream-chunk payloads when acting as caller).
    pub rx_bytes: u64,
}

impl OperationWireTelemetry {
    /// Return exact combined wire traffic (`tx_bytes + rx_bytes`) for this
    /// operation.
    #[must_use]
    pub const fn total_wire_bytes(&self) -> u64 {
        self.tx_bytes.saturating_add(self.rx_bytes)
    }

    pub(crate) fn add_tx(&mut self, bytes: u64) {
        self.tx_bytes = self.tx_bytes.saturating_add(bytes);
    }

    pub(crate) fn add_rx(&mut self, bytes: u64) {
        self.rx_bytes = self.rx_bytes.saturating_add(bytes);
    }

    /// Return element-wise saturating sum of `self` and `other`.
    #[must_use]
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            tx_bytes: self.tx_bytes.saturating_add(other.tx_bytes),
            rx_bytes: self.rx_bytes.saturating_add(other.rx_bytes),
        }
    }

    /// Return element-wise saturating difference `self - earlier`.
    #[must_use]
    pub const fn saturating_sub(self, earlier: Self) -> Self {
        Self {
            tx_bytes: self.tx_bytes.saturating_sub(earlier.tx_bytes),
            rx_bytes: self.rx_bytes.saturating_sub(earlier.rx_bytes),
        }
    }
}

/// Exact integer wire-byte counter attached to one or more simulated outbound
/// [`collective_transport::PeerTransport`] calls (`request` or `open_stream`)
/// (ADRs 0005 and 0008).
///
/// Records exact bytes serialized onto the caller's uplink (`tx_bytes`) and
/// exact bytes received on the caller's downlink (`rx_bytes`) for the attached
/// outbound calls only — excluding inbound requests served by the same host
/// and excluding concurrent unrelated outbound calls on the same host.
///
/// Bytes are committed as each wire frame finishes or is cancelled, timed out,
/// dropped, or disconnected, matching [`HostNetworkTelemetry`] byte-for-byte
/// (including oversized responses delivering `max_response_bytes + 1` bytes,
/// pre-transmission failures committing `0` bytes, and partial transfers
/// committing exact elapsed serialized/received bytes).
#[derive(Clone, Debug, Default)]
pub struct OutboundWireCounter {
    inner: Arc<OutboundWireCounterInner>,
}

#[derive(Debug, Default)]
struct OutboundWireCounterInner {
    tx_bytes: AtomicU64,
    rx_bytes: AtomicU64,
    observation: Option<WireObservation>,
    aggregate: Option<OutboundWireCounter>,
}

#[derive(Debug)]
struct WireObservation {
    network: Weak<SimNetwork>,
    session: u64,
    call: u64,
    host: HostId,
}

impl WireObservation {
    fn record(&self, tx_bytes: u64, rx_bytes: u64) {
        if let Some(network) = self.network.upgrade() {
            network.observe(
                self.session,
                ScopedEventKind::Wire {
                    call: self.call,
                    host: self.host,
                    tx_bytes,
                    rx_bytes,
                },
            );
        }
    }
}

impl OutboundWireCounter {
    pub(super) fn observed(
        network: &Arc<SimNetwork>,
        session: u64,
        call: u64,
        host: HostId,
    ) -> Self {
        Self {
            inner: Arc::new(OutboundWireCounterInner {
                observation: Some(WireObservation {
                    network: Arc::downgrade(network),
                    session,
                    call,
                    host,
                }),
                ..Default::default()
            }),
        }
    }

    /// Construct a zeroed [`OutboundWireCounter`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Return exact outbound wire bytes serialized onto the caller's uplink by
    /// calls attached to this counter.
    #[must_use]
    pub fn tx_bytes(&self) -> u64 {
        self.inner.tx_bytes.load(Ordering::Relaxed)
    }

    /// Return exact outbound response/chunk wire bytes received on the caller's
    /// downlink by calls attached to this counter.
    #[must_use]
    pub fn rx_bytes(&self) -> u64 {
        self.inner.rx_bytes.load(Ordering::Relaxed)
    }

    /// Return exact combined outbound wire bytes (`tx_bytes + rx_bytes`) for
    /// calls attached to this counter.
    #[must_use]
    pub fn total_wire_bytes(&self) -> u64 {
        self.tx_bytes().saturating_add(self.rx_bytes())
    }

    pub(super) fn same_counter(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn add_tx(&self, bytes: u64) {
        if bytes > 0 {
            self.inner.tx_bytes.fetch_add(bytes, Ordering::Relaxed);
            if let Some(aggregate) = &self.inner.aggregate {
                aggregate.add_tx(bytes);
            }
            if let Some(observation) = &self.inner.observation {
                observation.record(bytes, 0);
            }
        }
    }

    pub(crate) fn add_rx(&self, bytes: u64) {
        if bytes > 0 {
            self.inner.rx_bytes.fetch_add(bytes, Ordering::Relaxed);
            if let Some(aggregate) = &self.inner.aggregate {
                aggregate.add_rx(bytes);
            }
            if let Some(observation) = &self.inner.observation {
                observation.record(0, bytes);
            }
        }
    }
}

#[derive(Default)]
pub(super) struct CallAccounting {
    pub(super) counter: Option<OutboundWireCounter>,
    pub(super) meter: Option<RequestWireMeter>,
}

/// Read-only handle to one [`super::SimPeerTransport::measured_request`].
/// Does not retain the simulator, peer identities or the request/response.
#[derive(Clone, Default)]
pub struct RequestWireMeter(Arc<OnceLock<MeasuredRequest>>);

struct MeasuredRequest {
    network: Weak<SimNetwork>,
    call_id: u64,
    caller: HostId,
    responder: HostId,
    outbound: OutboundWireCounter,
    inbound: OutboundWireCounter,
}

/// Cumulative charges on the two physical interfaces of a single request.
/// TX and RX are independent: an uplink may finish before a drop or timeout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestWireSnapshot {
    pub call_id: u64,
    pub caller: HostId,
    pub responder: HostId,
    pub caller_wire: OperationWireTelemetry,
    pub responder_wire: OperationWireTelemetry,
}

impl RequestWireMeter {
    pub(super) fn bind(
        self,
        network: &Arc<SimNetwork>,
        call_id: u64,
        caller: HostId,
        responder: HostId,
        aggregate: Option<OutboundWireCounter>,
    ) -> (OutboundWireCounter, OutboundWireCounter) {
        let outbound = OutboundWireCounter {
            inner: Arc::new(OutboundWireCounterInner {
                aggregate,
                ..Default::default()
            }),
        };
        let inbound = OutboundWireCounter::new();
        let request = MeasuredRequest {
            network: Arc::downgrade(network),
            call_id,
            caller,
            responder,
            outbound: outbound.clone(),
            inbound: inbound.clone(),
        };
        assert!(self.0.set(request).is_ok(), "request meter reused");
        (outbound, inbound)
    }

    /// Include live progress at this simulation instant without committing it.
    /// `None` means no call ID was allocated (not polled or failed before
    /// transmission). No such request can incur a wire charge.
    #[must_use]
    pub fn snapshot(&self) -> Option<RequestWireSnapshot> {
        let call = self.0.get()?;
        let network = call.network.upgrade();
        let state = network
            .as_ref()
            .map(|net| net.state.lock().expect("sim network lock poisoned"));
        let wire = |host, counter: &OutboundWireCounter| {
            let mut bytes = OperationWireTelemetry {
                tx_bytes: counter.tx_bytes(),
                rx_bytes: counter.rx_bytes(),
            };
            if let (Some(net), Some(state)) = (&network, &state) {
                let entry = &state.hosts[&host];
                let now = net.scheduler.now();
                bytes.add_tx(entry.queues.uplink.active_bytes_for(counter, now));
                for rx in entry.active_rx.values() {
                    if rx.counter.as_ref().is_some_and(|c| c.same_counter(counter)) {
                        bytes.add_rx(rx.progress.bytes_at(now));
                    }
                }
            }
            bytes
        };
        Some(RequestWireSnapshot {
            call_id: call.call_id,
            caller: call.caller,
            responder: call.responder,
            caller_wire: wire(call.caller, &call.outbound),
            responder_wire: wire(call.responder, &call.inbound),
        })
    }
}

/// Exact integer network telemetry counters recorded for one simulated host
/// (ADR 0008).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostNetworkTelemetry {
    /// Sum of frame-nanoseconds waiting for this host's uplink FIFO, including
    /// cancelled and current waiters. Excludes serialization, propagation,
    /// receiver, circuit and concurrency-permit delays.
    pub uplink_queue_wait_ns: u128,
    /// Exact wire bytes transmitted onto this host's uplink (outbound request
    /// payloads plus inbound responses and stream chunks served to peers).
    pub tx_bytes: u64,
    /// Exact wire bytes received from this host's downlink (inbound request
    /// payloads plus outbound responses and stream chunks received from peers).
    pub rx_bytes: u64,
    /// Exact per-[`OperationId`] `tx_bytes` and `rx_bytes` breakdown covering
    /// both caller-side and responder-side wire transfers (summing identically
    /// to `tx_bytes` and `rx_bytes` at every virtual nanosecond).
    pub per_operation: BTreeMap<OperationId, OperationWireTelemetry>,
    /// Total outbound `PeerTransport::request` calls initiated by this host.
    pub requests_sent: u64,
    /// Outbound `PeerTransport::request` calls completed with `Ok`.
    pub requests_succeeded: u64,
    /// Outbound `PeerTransport::request` calls ending with `Err` or cancelled
    /// via future drop.
    pub requests_failed: u64,
    /// Inbound `PeerHandler::handle_request` dispatches delivered to this host.
    pub requests_received: u64,
    /// Outbound `PeerTransport::open_stream` calls that opened successfully.
    pub streams_opened: u64,
    /// Outbound `PeerTransport::open_stream` calls that failed before opening.
    pub streams_open_failed: u64,
    /// Inbound `PeerHandler::handle_stream` dispatches delivered to this host.
    pub streams_received: u64,
    /// Stream chunks transmitted onto this host's uplink (as responder).
    pub stream_chunks_sent: u64,
    /// Stream chunks delivered to this host (as caller).
    pub stream_chunks_received: u64,
    /// Fresh 6-hop simulated Tor circuits established by this host.
    pub tor_circuits_opened: u64,
    /// Outbound requests or streams that reused an existing Tor circuit.
    pub tor_circuits_reused: u64,
    /// Tor circuits initiated by this host that were closed (idle expiry,
    /// max-lifetime rotation, collapse, partition, or host offline).
    pub tor_circuits_closed: u64,
    /// Outbound calls or streams hit by a seeded network drop or mid-stream
    /// collapse.
    pub network_drops: u64,
    /// Outbound errors mapped to [`TransportError::NotFound`].
    pub errors_not_found: u64,
    /// Outbound errors mapped to [`TransportError::Unreachable`].
    pub errors_unreachable: u64,
    /// Outbound errors mapped to [`TransportError::TimedOut`].
    pub errors_timed_out: u64,
    /// Outbound errors mapped to [`TransportError::Cancelled`].
    pub errors_cancelled: u64,
    /// Outbound errors mapped to [`TransportError::Overloaded`].
    pub errors_overloaded: u64,
    /// Outbound errors mapped to [`TransportError::Rejected`].
    pub errors_rejected: u64,
    /// Outbound errors mapped to [`TransportError::MalformedResponse`].
    pub errors_malformed_response: u64,
}

impl HostNetworkTelemetry {
    /// Return exact combined wire traffic (`tx_bytes + rx_bytes`) for this
    /// host.
    #[must_use]
    pub const fn total_wire_bytes(&self) -> u64 {
        self.tx_bytes.saturating_add(self.rx_bytes)
    }

    /// Return exact [`OperationWireTelemetry`] recorded for `op` (zeroed when
    /// no bytes crossed the wire for `op`).
    #[must_use]
    pub fn operation_telemetry(&self, op: &OperationId) -> OperationWireTelemetry {
        self.per_operation.get(op).copied().unwrap_or_default()
    }

    /// Sum exact `tx_bytes` and `rx_bytes` across all [`OperationId`]s
    /// satisfying `predicate` (for example, partitioning control-plane vs.
    /// object-payload traffic per ADR 0008).
    #[must_use]
    pub fn wire_bytes_matching(
        &self,
        mut predicate: impl FnMut(&OperationId) -> bool,
    ) -> OperationWireTelemetry {
        let mut total = OperationWireTelemetry::default();
        for (op, bytes) in &self.per_operation {
            if predicate(op) {
                total = total.saturating_add(*bytes);
            }
        }
        total
    }

    /// Return the exact outbound error count for `err`.
    #[must_use]
    pub const fn error_count(&self, err: TransportError) -> u64 {
        match err {
            TransportError::NotFound => self.errors_not_found,
            TransportError::Unreachable => self.errors_unreachable,
            TransportError::TimedOut => self.errors_timed_out,
            TransportError::Cancelled => self.errors_cancelled,
            TransportError::Overloaded => self.errors_overloaded,
            TransportError::Rejected => self.errors_rejected,
            TransportError::MalformedResponse => self.errors_malformed_response,
        }
    }

    pub(crate) fn record_error(&mut self, err: TransportError) {
        let slot = match err {
            TransportError::NotFound => &mut self.errors_not_found,
            TransportError::Unreachable => &mut self.errors_unreachable,
            TransportError::TimedOut => &mut self.errors_timed_out,
            TransportError::Cancelled => &mut self.errors_cancelled,
            TransportError::Overloaded => &mut self.errors_overloaded,
            TransportError::Rejected => &mut self.errors_rejected,
            TransportError::MalformedResponse => &mut self.errors_malformed_response,
        };
        *slot = slot.saturating_add(1);
    }
}

/// Snapshot of exact per-host and aggregate simulated network telemetry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NetworkTelemetrySnapshot {
    /// Per-host telemetry keyed in deterministic ascending [`HostId`] order.
    pub per_host: BTreeMap<HostId, HostNetworkTelemetry>,
}

impl NetworkTelemetrySnapshot {
    /// Borrow telemetry for `host_id`, if present.
    #[must_use]
    pub fn host(&self, host_id: HostId) -> Option<&HostNetworkTelemetry> {
        self.per_host.get(&host_id)
    }

    /// Sum exact `tx_bytes` across all recorded hosts.
    #[must_use]
    pub fn total_tx_bytes(&self) -> u64 {
        self.per_host
            .values()
            .fold(0u64, |acc, t| acc.saturating_add(t.tx_bytes))
    }

    /// Sum exact `rx_bytes` across all recorded hosts.
    #[must_use]
    pub fn total_rx_bytes(&self) -> u64 {
        self.per_host
            .values()
            .fold(0u64, |acc, t| acc.saturating_add(t.rx_bytes))
    }

    /// Sum exact `tx_bytes + rx_bytes` across all recorded hosts.
    #[must_use]
    pub fn total_wire_bytes(&self) -> u64 {
        self.per_host
            .values()
            .fold(0u64, |acc, t| acc.saturating_add(t.total_wire_bytes()))
    }

    /// Aggregate exact per-[`OperationId`] `tx_bytes` and `rx_bytes` across
    /// all recorded hosts in canonical [`OperationId`] order.
    #[must_use]
    pub fn per_operation_totals(&self) -> BTreeMap<OperationId, OperationWireTelemetry> {
        let mut totals: BTreeMap<OperationId, OperationWireTelemetry> = BTreeMap::new();
        for host_tel in self.per_host.values() {
            for (op, bytes) in &host_tel.per_operation {
                let entry = totals.entry(op.clone()).or_default();
                *entry = entry.saturating_add(*bytes);
            }
        }
        totals
    }
}
